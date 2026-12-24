// SPDX-License-Identifier: Apache-2.0

use std::collections::hash_map::Entry;
use std::collections::{HashMap, HashSet, VecDeque};
use std::fmt;
use std::sync::{Arc, Mutex, PoisonError};

use datafusion::arrow::array::{RecordBatch, Scalar, UInt32Array};
use datafusion::arrow::compute::kernels::cmp::not_distinct;
use datafusion::arrow::compute::take_record_batch;
use datafusion::arrow::datatypes::{DataType, Field, FieldRef, Schema, SchemaRef};
use datafusion::arrow::row::{OwnedRow, RowConverter, SortField};
use datafusion::common::runtime::SpawnedTask;
use datafusion::execution::memory_pool::{MemoryLimit, MemoryPool, MemoryReservation};
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_expr::expressions::Column;
use datafusion::physical_expr_common::sort_expr::{LexOrdering, PhysicalSortExpr};
use datafusion::physical_plan::metrics::Count;
use datafusion::physical_plan::sorts::sort::SortExec;
use datafusion::physical_plan::stream::RecordBatchReceiverStream;
use datafusion::physical_plan::streaming::{PartitionStream, StreamingTableExec};
use datafusion::physical_plan::{EmptyRecordBatchStream, ExecutionPlan};
use datafusion_common::cast::as_uint32_array;
use datafusion_common::{
    DataFusionError, Result, exec_datafusion_err, exec_err, internal_datafusion_err, internal_err,
    plan_err,
};
use futures::StreamExt;
use object_store::path::Path;
use sail_common_datafusion::data_type::coalesce_batch_size;
use tokio::sync::mpsc::{Receiver, Sender, channel};

use crate::formats::parquet::writer::resources::MIN_DYNAMIC_ROW_GROUP_BYTES;
use crate::formats::parquet::writer::task::{
    ClosingFile, DirectoryWriter, FileFactory, try_reserve,
};
use crate::listing::partition_write::{
    append_partition_directory, check_partition_column as check_listing_partition_column,
    partition_directory_values_for_field,
};

/// The values of the partition columns as they are written in the directory names.
type PartitionKey = Vec<String>;

/// The rows of a batch that have the same values of the partition columns.
pub(super) struct KeyRows {
    key: PartitionKey,
    /// The encoded values of the partition columns when separate runs with the
    /// same directory name are kept apart.
    raw_key: Option<OwnedRow>,
    /// The indices of the rows, or nothing when these are all rows of the batch.
    rows: Option<UInt32Array>,
}

impl KeyRows {
    fn take(&self, batch: &RecordBatch) -> Result<RecordBatch> {
        match &self.rows {
            Some(rows) => Ok(take_record_batch(batch, rows)?),
            None => Ok(batch.clone()),
        }
    }
}

/// Splits batches by the values of the partition columns.
pub(super) struct PartitionRouter {
    /// The partition columns in the schema of the input.
    columns: Vec<FieldRef>,
    /// The indices of the partition columns in the input schema.
    column_indices: Vec<usize>,
    /// The indices of the columns that are written to the files.
    file_indices: Vec<usize>,
    file_schema: SchemaRef,
    session_timezone: Option<Arc<str>>,
    ansi_mode: bool,
    converter: Option<RowConverter>,
}

impl PartitionRouter {
    pub(super) fn try_new(input_schema: &SchemaRef, partition_columns: &[String]) -> Result<Self> {
        let column_indices = partition_columns
            .iter()
            .map(|name| {
                input_schema.index_of(name).or_else(|_| {
                    plan_err!("partition column {name} does not exist in schema {input_schema}")
                })
            })
            .collect::<Result<Vec<_>>>()?;
        let columns = column_indices
            .iter()
            .map(|index| {
                let field = Arc::clone(&input_schema.fields()[*index]);
                check_partition_column(&field)?;
                Ok(field)
            })
            .collect::<Result<Vec<_>>>()?;
        let file_indices = input_schema
            .fields()
            .iter()
            .enumerate()
            .filter(|(_, field)| !partition_columns.contains(field.name()))
            .map(|(i, _)| i)
            .collect::<Vec<_>>();
        let file_schema = Arc::new(input_schema.project(&file_indices)?);
        Ok(Self {
            columns,
            column_indices,
            file_indices,
            file_schema,
            session_timezone: None,
            ansi_mode: true,
            converter: None,
        })
    }

    pub(super) fn with_partition_format(
        mut self,
        session_timezone: Option<&str>,
        ansi_mode: bool,
    ) -> Self {
        self.session_timezone = session_timezone.map(Arc::from);
        self.ansi_mode = ansi_mode;
        self
    }

    /// The schema of the files, which is the input schema without the partition columns.
    pub(super) fn file_schema(&self) -> &SchemaRef {
        &self.file_schema
    }

    fn converter(&mut self, keys: &RecordBatch) -> Result<&RowConverter> {
        match &mut self.converter {
            Some(converter) => Ok(converter),
            converter @ None => {
                let fields = keys
                    .columns()
                    .iter()
                    .map(|column| SortField::new(column.data_type().clone()))
                    .collect();
                Ok(converter.insert(RowConverter::new(fields)?))
            }
        }
    }

    /// Returns the rows of a non-empty batch for each distinct value of the partition columns.
    ///
    /// When `merge_same_keys` is true, distinct raw values that format to the same
    /// directory name are merged in input row order so rows written to the same
    /// directory keep the sort order of the input. When `merge_same_keys` is false,
    /// separate contiguous runs are returned separately with their raw key so each
    /// run is written to its own file.
    pub(super) fn split(
        &mut self,
        batch: &RecordBatch,
        merge_same_keys: bool,
    ) -> Result<Vec<KeyRows>> {
        let keys = batch.project(&self.column_indices)?;
        if has_one_key(&keys) {
            let one = keys.slice(0, 1);
            let raw_key = if merge_same_keys {
                None
            } else {
                Some(
                    self.converter(&one)?
                        .convert_columns(one.columns())?
                        .row(0)
                        .owned(),
                )
            };
            let key = self
                .keys(&one)?
                .pop()
                .ok_or_else(|| internal_datafusion_err!("missing partition key"))?;
            return Ok(vec![KeyRows {
                key,
                raw_key,
                rows: None,
            }]);
        }
        let rows = self.converter(&keys)?.convert_columns(keys.columns())?;
        let first = rows.row(0);
        if rows.iter().all(|row| row == first) {
            let raw_key = (!merge_same_keys).then(|| first.owned());
            let key = self
                .keys(&keys.slice(0, 1))?
                .pop()
                .ok_or_else(|| internal_datafusion_err!("missing partition key"))?;
            return Ok(vec![KeyRows {
                key,
                raw_key,
                rows: None,
            }]);
        }
        let mut indices: Vec<Vec<u32>> = vec![];
        let mut groups = HashMap::new();
        for (i, row) in rows.iter().enumerate() {
            let group = *groups.entry(row).or_insert_with(|| {
                indices.push(vec![]);
                indices.len() - 1
            });
            if let Some(indices) = indices.get_mut(group) {
                indices.push(i as u32);
            }
        }
        // The values are formatted once for each group, from its first row.
        let first_rows: UInt32Array = indices
            .iter()
            .map(|indices| indices.first().copied())
            .collect();
        let formatted = self.keys(&take_record_batch(&keys, &first_rows)?)?;
        if merge_same_keys && has_duplicate_keys(&formatted) {
            let mut positions: HashMap<PartitionKey, usize> =
                HashMap::with_capacity(formatted.len());
            let mut merged: Vec<(PartitionKey, Vec<u32>, bool)> =
                Vec::with_capacity(formatted.len());
            for (key, group_indices) in formatted.into_iter().zip(indices) {
                if let Some(&pos) = positions.get(&key) {
                    if let Some((_, existing, collided)) = merged.get_mut(pos) {
                        existing.extend(group_indices);
                        *collided = true;
                    }
                } else {
                    positions.insert(key.clone(), merged.len());
                    merged.push((key, group_indices, false));
                }
            }
            if merged.len() == 1
                && let Some((key, _, _)) = merged.pop()
            {
                return Ok(vec![KeyRows {
                    key,
                    raw_key: None,
                    rows: None,
                }]);
            }
            return Ok(merged
                .into_iter()
                .map(|(key, mut group_indices, collided)| {
                    if collided {
                        group_indices.sort_unstable();
                    }
                    KeyRows {
                        key,
                        raw_key: None,
                        rows: Some(UInt32Array::from(group_indices)),
                    }
                })
                .collect());
        }
        Ok(formatted
            .into_iter()
            .zip(indices)
            .map(|(key, group_indices)| {
                let raw_key = if merge_same_keys {
                    None
                } else {
                    group_indices.first().map(|&i| rows.row(i as usize).owned())
                };
                KeyRows {
                    key,
                    raw_key,
                    rows: Some(UInt32Array::from(group_indices)),
                }
            })
            .collect())
    }

    /// Returns the columns of the batch that are written to the files.
    fn file_columns(&self, batch: &RecordBatch) -> Result<RecordBatch> {
        Ok(batch.project(&self.file_indices)?)
    }

    /// Returns the partition key of each row of the partition columns.
    fn keys(&self, keys: &RecordBatch) -> Result<Vec<PartitionKey>> {
        let names = self
            .columns
            .iter()
            .zip(keys.columns())
            .map(|(field, values)| {
                partition_directory_values_for_field(
                    field,
                    values,
                    self.session_timezone.as_deref(),
                    self.ansi_mode,
                )
            })
            .collect::<Result<Vec<_>>>()?;
        Ok((0..keys.num_rows())
            .map(|row| names.iter().map(|x| x.value(row).to_string()).collect())
            .collect())
    }

    /// Returns whether the rows with the same values of the partition columns
    /// are next to each other in an input that has the ordering.
    /// This is the case when the ordering starts with the partition columns.
    fn is_clustered_by(&self, ordering: &LexOrdering) -> bool {
        let leading: Vec<_> = ordering
            .iter()
            .take(self.column_indices.len())
            .filter_map(|x| x.expr.downcast_ref::<Column>().map(|x| x.index()))
            .collect();
        self.column_indices.iter().all(|x| leading.contains(x))
    }

    /// Returns the directory of the files for the partition key.
    fn directory(&self, table_path: &Path, key: &PartitionKey) -> Result<Path> {
        self.columns
            .iter()
            .zip(key)
            .try_fold(table_path.clone(), |path, (field, value)| {
                append_partition_directory(path, field.name(), value)
            })
    }
}

/// Checks that the values of the partition column can be written
/// in the names of the partition directories.
pub(super) fn check_partition_column(column: &Field) -> Result<()> {
    check_listing_partition_column(column, "Parquet")
}

/// Returns whether all rows of a non-empty batch are known to have the values
/// of the partition columns that the first row has.
///
/// This is the case for every batch of a task that writes one partition
/// directory, and it is found with a comparison of each column, which costs
/// less than the conversion of the rows that tells the keys of a batch apart.
/// A missing value is equal to a missing value only. The answer is no for
/// a column type that the comparison does not support.
fn has_one_key(keys: &RecordBatch) -> bool {
    keys.columns().iter().all(|column| {
        let first = Scalar::new(column.slice(0, 1));
        not_distinct(column, &first).is_ok_and(|same| same.true_count() == column.len())
    })
}

/// Returns whether two or more groups formatted to the same directory key.
fn has_duplicate_keys(keys: &[PartitionKey]) -> bool {
    if keys.len() <= 8 {
        return keys
            .iter()
            .enumerate()
            .any(|(i, key)| keys[..i].contains(key));
    }
    let mut seen = HashSet::with_capacity(keys.len());
    keys.iter().any(|key| !seen.insert(key.as_slice()))
}

/// The capacity of the channels through which the rows of the overflow
/// are sent to the sort and received from it. The sort and the writer
/// take the batches as they come, so a channel only has to hold the batch
/// that is handed over.
const OVERFLOW_CHANNEL_CAPACITY: usize = 1;

/// The name of the column that identifies the partition key of a row
/// while the row is sorted. The column is added after the columns of the input
/// and is referred to by its index, so the name does not have to be unique.
const OVERFLOW_KEY_COLUMN: &str = "partition_key";

/// The input of the sort of the overflow, which is read once.
struct OverflowInput {
    schema: SchemaRef,
    stream: Mutex<Option<SendableRecordBatchStream>>,
}

impl fmt::Debug for OverflowInput {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("OverflowInput").finish_non_exhaustive()
    }
}

impl PartitionStream for OverflowInput {
    fn schema(&self) -> &SchemaRef {
        &self.schema
    }

    fn execute(&self, _ctx: Arc<TaskContext>) -> SendableRecordBatchStream {
        let stream = self
            .stream
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take();
        match stream {
            Some(stream) => stream,
            None => Box::pin(EmptyRecordBatchStream::new(Arc::clone(&self.schema))),
        }
    }
}

/// The rows of the partition keys that have no open file because the task has
/// its number of open files. The rows are sorted by their partition key while
/// the task reads its input, and they are written when the input has ended.
///
/// The sort uses the memory pool and the temporary files of the session,
/// so it writes its rows to temporary files when the memory pool is limited.
struct Overflow {
    /// The schema of the input with the column of the partition key.
    schema: SchemaRef,
    /// The input of the sort, until the sorted rows are read.
    sender: Option<Sender<Result<RecordBatch>>>,
    sorted: Receiver<Result<RecordBatch>>,
    /// The task that sorts the rows, until it has ended.
    /// The task is canceled when this is dropped.
    sort: Option<SpawnedTask<()>>,
    /// The number of each partition key in the order of their first rows.
    ids: HashMap<PartitionKey, u32>,
    keys: Vec<PartitionKey>,
    /// The number of rows that have been added and have not been read.
    rows: usize,
}

impl Overflow {
    fn try_new(
        input_schema: &SchemaRef,
        ordering: Option<&LexOrdering>,
        context: &Arc<TaskContext>,
    ) -> Result<Self> {
        let mut fields = input_schema.fields().to_vec();
        fields.push(Arc::new(Field::new(
            OVERFLOW_KEY_COLUMN,
            DataType::UInt32,
            false,
        )));
        let key_index = fields.len() - 1;
        let schema = Arc::new(Schema::new_with_metadata(
            fields,
            input_schema.metadata().clone(),
        ));
        let builder =
            RecordBatchReceiverStream::builder(Arc::clone(&schema), OVERFLOW_CHANNEL_CAPACITY);
        let sender = builder.tx();
        let input = OverflowInput {
            schema: Arc::clone(&schema),
            stream: Mutex::new(Some(builder.build())),
        };
        let input = StreamingTableExec::try_new(
            Arc::clone(&schema),
            vec![Arc::new(input)],
            None,
            [],
            false,
            None,
        )?;
        // The rows of a partition key keep the order that the input is required to have.
        let key: Arc<dyn PhysicalExpr> = Arc::new(Column::new(OVERFLOW_KEY_COLUMN, key_index));
        let order = std::iter::once(PhysicalSortExpr::new_default(key))
            .chain(ordering.into_iter().flat_map(|x| x.iter().cloned()));
        let order = LexOrdering::new(order)
            .ok_or_else(|| internal_datafusion_err!("empty ordering for partition keys"))?;
        let configured_batch_size = context.session_config().batch_size();
        let has_narrow_index = coalesce_batch_size(&schema, usize::MAX) != Some(usize::MAX);
        let sort_batch_size = coalesce_batch_size(&schema, configured_batch_size).unwrap_or(1);
        let sort_context = if has_narrow_index {
            let mut config = context
                .session_config()
                .clone()
                .with_batch_size(sort_batch_size);
            config.options_mut().execution.sort_in_place_threshold_bytes = 0;
            Arc::new(TaskContext::new(
                context.task_id(),
                context.session_id(),
                config,
                context.scalar_functions().clone(),
                context.higher_order_functions().clone(),
                context.aggregate_functions().clone(),
                context.window_functions().clone(),
                context.runtime_env(),
            ))
        } else {
            Arc::clone(context)
        };
        let mut stream = SortExec::new(order, Arc::new(input)).execute(0, sort_context)?;
        let (output, sorted) = channel(OVERFLOW_CHANNEL_CAPACITY);
        let sort = SpawnedTask::spawn(async move {
            while let Some(batch) = stream.next().await {
                if output.send(batch).await.is_err() {
                    break;
                }
            }
        });
        Ok(Self {
            schema,
            sender: Some(sender),
            sorted,
            sort: Some(sort),
            ids: HashMap::new(),
            keys: vec![],
            rows: 0,
        })
    }

    /// Adds rows of the input, which all have the partition key.
    async fn add(&mut self, key: PartitionKey, rows: RecordBatch) -> Result<()> {
        let id = match self.ids.get(&key) {
            Some(id) => *id,
            None => {
                let id = u32::try_from(self.keys.len())
                    .map_err(|_| exec_datafusion_err!("too many partition keys"))?;
                self.ids.insert(key.clone(), id);
                self.keys.push(key);
                id
            }
        };
        let mut columns = rows.columns().to_vec();
        columns.push(Arc::new(UInt32Array::from(vec![id; rows.num_rows()])));
        let batch = RecordBatch::try_new(Arc::clone(&self.schema), columns)?;
        let Some(sender) = &self.sender else {
            return internal_err!("rows are added to the sort after its rows have been read");
        };
        if sender.send(Ok(batch)).await.is_ok() {
            self.rows += rows.num_rows();
            return Ok(());
        }
        // The sort has ended, which it does before the end of its input only when it fails.
        while self.next().await?.is_some() {}
        exec_err!("the sort of the partitioned rows ended before the end of its input")
    }

    /// Returns the next sorted rows with the number of their partition key in
    /// the last column, or nothing when all rows that were added have been returned.
    /// No rows can be added once this has been called.
    async fn next(&mut self) -> Result<Option<RecordBatch>> {
        // The sort returns its rows when its input has ended.
        self.sender = None;
        if let Some(batch) = self.sorted.recv().await {
            let batch = batch?;
            self.rows = self.rows.checked_sub(batch.num_rows()).ok_or_else(|| {
                internal_datafusion_err!("the sort of the partitioned rows returned other rows")
            })?;
            return Ok(Some(batch));
        }
        // The rows end without an error also when the task of the sort
        // has panicked or has been canceled, so the task is asked how it ended.
        if let Some(sort) = self.sort.take() {
            sort.join()
                .await
                .map_err(|e| DataFusionError::ExecutionJoin(Box::new(e)))?;
        }
        match self.rows {
            0 => Ok(None),
            rows => internal_err!("the sort of the partitioned rows did not return {rows} rows"),
        }
    }

    /// Returns the partition key that has the number.
    fn key(&self, id: u32) -> Result<&PartitionKey> {
        self.keys
            .get(id as usize)
            .ok_or_else(|| internal_datafusion_err!("unknown partition key in the sorted rows"))
    }
}

/// Writes the files of a writer task into one directory per partition key.
///
/// The task writes one file at a time to each directory, and it writes to
/// a limited number of directories at the same time. The rows of the other
/// directories are sorted by their partition key, and they are written one
/// directory after the other when the input has ended. No file is completed
/// to make room for another one, so the number of files does not depend
/// on the order of the rows.
///
/// When the rows of each directory are next to each other in the input,
/// the task writes to one directory at a time and nothing is sorted.
pub(super) struct PartitionedWriter {
    router: PartitionRouter,
    table_path: Path,
    max_open_files: usize,
    /// Whether the rows of each partition key are next to each other in the input.
    clustered: bool,
    /// The ordering that the input is required to have.
    ordering: Option<LexOrdering>,
    context: Arc<TaskContext>,
    rows_sorted: Count,
    open: HashMap<PartitionKey, DirectoryWriter>,
    /// The encoded partition values of the open directory when `clustered` is set.
    clustered_key: Option<OwnedRow>,
    /// The number of files that the task has written for an input in which the rows
    /// of each partition key are next to each other. The files of such an input are
    /// numbered across the directories, so that the files of a directory have
    /// different names also when the directory has rows in several places of the
    /// input, as the directory `NaN` has for the values of both signs that are not a number.
    clustered_files: u32,
    /// The files that are being completed, in the order in which they received
    /// their last rows. The number of these files and of the directories that
    /// receive rows together is at most the number of directories that can be open.
    closing: VecDeque<ClosingFile>,
    overflow: Option<Overflow>,
}

impl PartitionedWriter {
    pub(super) fn new(
        router: PartitionRouter,
        table_path: Path,
        max_open_files: usize,
        ordering: Option<LexOrdering>,
        context: Arc<TaskContext>,
        rows_sorted: Count,
    ) -> Self {
        let clustered = ordering
            .as_ref()
            .is_some_and(|ordering| router.is_clustered_by(ordering));
        Self {
            router,
            table_path,
            max_open_files,
            clustered,
            ordering,
            context,
            rows_sorted,
            open: HashMap::new(),
            clustered_key: None,
            clustered_files: 0,
            closing: VecDeque::new(),
            overflow: None,
        }
    }

    pub(super) fn is_clustered(&self) -> bool {
        self.clustered
    }

    pub(super) async fn write(&mut self, factory: &FileFactory, batch: &RecordBatch) -> Result<()> {
        let (parts, data) = {
            let _timer = factory.elapsed_compute().timer();
            (
                self.router.split(batch, !self.clustered)?,
                self.router.file_columns(batch)?,
            )
        };
        for mut part in parts {
            if self.clustered {
                if self.clustered_key.as_ref() != part.raw_key.as_ref() {
                    // The rows of the open run have ended,
                    // and the directory of the next run is opened next.
                    self.close_open(factory, 1).await?;
                    self.clustered_key = part.raw_key.take();
                }
            } else if !self.open.contains_key(&part.key) && self.open.len() >= self.max_open_files {
                let rows = part.take(batch)?;
                self.rows_sorted.add(rows.num_rows());
                let overflow = match &mut self.overflow {
                    Some(overflow) => overflow,
                    overflow @ None => overflow.insert(Overflow::try_new(
                        &batch.schema(),
                        self.ordering.as_ref(),
                        &self.context,
                    )?),
                };
                overflow.add(part.key, rows).await?;
                continue;
            }
            let rows = part.take(&data)?;
            self.directory(part.key)?.write(factory, &rows).await?;
        }
        Ok(())
    }

    /// Returns the open directory of the partition key, which is opened if it is not open.
    fn directory(&mut self, key: PartitionKey) -> Result<&mut DirectoryWriter> {
        match self.open.entry(key) {
            Entry::Occupied(entry) => Ok(entry.into_mut()),
            Entry::Vacant(entry) => {
                let directory = self.router.directory(&self.table_path, entry.key())?;
                Ok(entry.insert(DirectoryWriter::starting_at(
                    directory,
                    self.clustered_files,
                )))
            }
        }
    }

    /// Starts to complete the files of the open directories, before the given
    /// number of other directories receive rows.
    async fn close_open(&mut self, factory: &FileFactory, others: usize) -> Result<()> {
        let open = std::mem::take(&mut self.open);
        for mut writer in open.into_values() {
            if self.clustered {
                self.clustered_files = writer.next_counter();
            }
            self.start_close(&mut writer, factory, others).await?;
        }
        Ok(())
    }

    /// Starts to complete the files of a directory that is not among the open directories.
    ///
    /// The files are completed while the task writes to other directories, so that
    /// the task does not wait for each file. The task waits for the files that
    /// have been completing the longest when it has its number of open files,
    /// which are these files, the open directories, and the given number of
    /// other directories that receive rows.
    async fn start_close(
        &mut self,
        writer: &mut DirectoryWriter,
        factory: &FileFactory,
        others: usize,
    ) -> Result<()> {
        self.closing.extend(writer.start_close(factory));
        let limit = self.max_open_files.saturating_sub(self.open.len() + others);
        self.wait_for_closing(limit).await
    }

    /// Waits for the files that are being completed until at most the given number remains.
    async fn wait_for_closing(&mut self, limit: usize) -> Result<()> {
        while self.closing.len() > limit {
            if let Some(file) = self.closing.pop_front() {
                file.wait().await?;
            }
        }
        Ok(())
    }

    /// Waits for the jobs of the files of the open directories and for
    /// the files that are being completed, which ends no row group early.
    pub(super) async fn wait_for_jobs(&mut self) -> Result<()> {
        for writer in self.open.values_mut() {
            writer.wait_for_jobs().await?;
        }
        self.wait_for_closing(0).await
    }

    /// Adds the rows of the files of the open directories to the files as row
    /// groups, and waits for the files that are being completed, so that
    /// no file keeps rows or row groups in memory.
    pub(super) async fn flush(&mut self) -> Result<()> {
        for writer in self.open.values_mut() {
            writer.flush().await?;
        }
        self.wait_for_closing(0).await
    }

    /// The flushable row-group memory of the files in the open directories.
    pub(super) fn flushable_size(&self) -> usize {
        self.open
            .values()
            .map(|writer| writer.flushable_size())
            .sum()
    }

    /// The memory of the files in the open directories and of the files
    /// that are being completed.
    pub(super) fn memory_size(&self) -> usize {
        let open: usize = self.open.values().map(|writer| writer.memory_size()).sum();
        let closing: usize = self.closing.iter().map(|file| file.memory_size()).sum();
        open + closing
    }

    /// Completes the files of the open directories, and writes the rows that were
    /// sorted. The reservation follows the memory of the files while these rows are written.
    pub(super) async fn close(
        &mut self,
        factory: &FileFactory,
        reservation: &MemoryReservation,
        pool: &Arc<dyn MemoryPool>,
    ) -> Result<()> {
        // The sorted rows are written to one directory at a time.
        let others = usize::from(self.overflow.is_some());
        self.close_open(factory, others).await?;
        let Some(mut overflow) = self.overflow.take() else {
            return self.wait_for_closing(0).await;
        };
        if matches!(pool.memory_limit(), MemoryLimit::Finite(_)) {
            self.wait_for_closing(0).await?;
            let size = self.memory_size();
            factory.resources().record_memory(size);
            reservation.resize(size);
        }
        // The rows of a partition key are next to each other, so one directory is open at a time.
        let mut current: Option<(u32, DirectoryWriter)> = None;
        while let Some(batch) = overflow.next().await? {
            let ids = match batch.columns().last() {
                Some(ids) => as_uint32_array(ids)?.clone(),
                None => return internal_err!("missing partition keys in the sorted rows"),
            };
            let data = self.router.file_columns(&batch)?;
            let mut start = 0;
            while start < ids.len() {
                let id = ids.value(start);
                let length = ids
                    .values()
                    .iter()
                    .skip(start)
                    .take_while(|x| **x == id)
                    .count();
                let writer = match &mut current {
                    Some((current, writer)) if *current == id => writer,
                    current => {
                        if let Some((_, mut writer)) = current.take() {
                            // The directory of the next rows is open as well.
                            self.start_close(&mut writer, factory, 1).await?;
                        }
                        let directory =
                            self.router.directory(&self.table_path, overflow.key(id)?)?;
                        &mut current.insert((id, DirectoryWriter::new(directory))).1
                    }
                };
                writer.write(factory, &data.slice(start, length)).await?;
                start += length;
            }
            let size = |writer: &Option<(u32, DirectoryWriter)>, files: &Self| {
                files.memory_size() + writer.as_ref().map_or(0, |(_, x)| x.memory_size())
            };
            let current_size = size(&current, self);
            factory.resources().record_memory(current_size);
            if try_reserve(reservation, pool, current_size)?
                && !factory.resources().is_over_ceiling()
            {
                continue;
            }
            // As for the rows that are not sorted: the jobs first, then the row groups.
            self.wait_for_closing(0).await?;
            if let Some((_, writer)) = &mut current {
                writer.wait_for_jobs().await?;
            }
            let current_size = size(&current, self);
            factory.resources().record_memory(current_size);
            let flushable = current.as_ref().map_or(0, |(_, x)| x.flushable_size());
            if reservation.try_resize(current_size).is_ok()
                && (!factory.resources().is_over_ceiling()
                    || flushable <= MIN_DYNAMIC_ROW_GROUP_BYTES)
            {
                continue;
            }
            if let Some((_, writer)) = &mut current {
                writer.flush().await?;
            }
            let current_size = size(&current, self);
            factory.resources().record_memory(current_size);
            reservation.resize(current_size);
        }
        if let Some((_, mut writer)) = current {
            self.start_close(&mut writer, factory, 0).await?;
        }
        self.wait_for_closing(0).await
    }
}
