// SPDX-License-Identifier: Apache-2.0

use std::borrow::Cow;
use std::collections::{BTreeMap, HashMap, HashSet};
use std::fmt::Formatter;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, LazyLock, Mutex, PoisonError};

use datafusion::arrow::array::{
    Array, ArrayRef, BooleanArray, FixedSizeBinaryArray, FixedSizeBinaryBuilder, ListBuilder,
    RecordBatch, StringBuilder, UInt64Array, new_null_array,
};
use datafusion::arrow::datatypes::{DataType, Field, FieldRef, Schema, SchemaRef};
use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::execution::object_store::ObjectStoreUrl;
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::physical_expr::{Distribution, EquivalenceProperties, PhysicalExpr};
use datafusion::physical_plan::execution_plan::{
    Boundedness, EmissionType, EvaluationType, SchedulingType,
};
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{
    DisplayAs, DisplayFormatType, ExecutionPlan, Partitioning, PlanProperties,
};
use datafusion_common::cast::{as_boolean_array, as_list_array, as_string_array, as_uint64_array};
use datafusion_common::{
    DataFusionError, Result, ScalarValue, exec_datafusion_err, exec_err, internal_datafusion_err,
    internal_err,
};
use futures::future::BoxFuture;
use futures::{FutureExt, StreamExt, TryStreamExt, stream};
use object_store::path::Path;
use object_store::{ObjectStore, ObjectStoreExt, PutPayload};
use sail_cache::scope::ListingCacheInvalidation;
use sail_common::runtime::{HandleExt, RuntimeHandle};
use sail_common_datafusion::datasource::CatalogFileCommit;
use sail_common_datafusion::error::{CommitStateUnknownError, NonRetryableError};
use sail_common_datafusion::extension::{
    EagerShuffleRead, SessionExtensionAccessor, task_context_with_extension,
};
use tokio::sync::oneshot;
use tokio::task::JoinHandle;
use uuid::Uuid;

use crate::listing::catalog_commit::{
    PreparedCatalogCommit, PublishMoveOutcome, catalog_commit_cache_invalidation,
    combine_rollback_errors, delete_objects_by_store, execute_catalog_table_replace,
    finalize_catalog_partitions, has_io_error_kind, is_commit_state_unknown, is_staged_object,
    prepare_catalog_commit, probe_uncertain_destinations, publish_object_to_store,
    resolve_effective_store, restore_moved_aside_by_store, same_physical_store,
    stage_aside_blockers_by_store,
};
use crate::listing::staged_commit::{AbortedStagedWriteCleanup, StagedFileWriteCommitExec};
use crate::listing::staging::{
    PUBLISH_CONCURRENCY, Publish, Publisher, StagedFile, is_staged_name_of_write, staged_file_path,
};

/// The name of the empty file that marks a completed write.
const SUCCESS_FILE_NAME: &str = "_SUCCESS";

/// Maximum number of rows in a single `RecordBatch` emitted by a writer task.
pub(crate) const WRITER_OUTPUT_BATCH_ROWS: usize = 8_192;

/// Maximum variable-length byte payload (`location` + `upload_id` + `parts`) in a single
/// `RecordBatch` emitted by a writer task.
pub(crate) const WRITER_OUTPUT_BATCH_BYTES: usize = 4 * 1024 * 1024;

fn relative_location<'a>(table_path: &Path, location: &'a Path) -> Result<&'a str> {
    let raw = location.as_ref();
    let relative = if table_path.as_ref().is_empty() {
        Some(raw)
    } else {
        raw.strip_prefix(table_path.as_ref())
            .and_then(|s| s.strip_prefix('/'))
    };
    match relative.filter(|s| !s.is_empty()) {
        Some(relative) => Ok(relative),
        None => internal_err!(
            "invalid output of a writer task: file {location} is outside table directory {table_path}"
        ),
    }
}

fn invalid_writer_output(e: impl std::fmt::Display) -> DataFusionError {
    internal_datafusion_err!("invalid output of a writer task: {e}")
}

fn resolve_location(table_path: &Path, relative: &str) -> Result<Path> {
    if relative.is_empty() || relative.starts_with('/') || relative.ends_with('/') {
        return internal_err!(
            "invalid output of a writer task: invalid relative path {relative:?}"
        );
    }
    let full: Cow<'_, str> = if table_path.as_ref().is_empty() {
        Cow::Borrowed(relative)
    } else {
        Cow::Owned(format!("{}/{relative}", table_path.as_ref()))
    };
    Path::parse(full.as_ref()).map_err(invalid_writer_output)
}

/// The output schema of a writer task consumed by [`FileWriteCommitExec`].
pub(crate) fn writer_output_schema() -> SchemaRef {
    static SCHEMA: LazyLock<SchemaRef> = LazyLock::new(|| {
        Arc::new(Schema::new(vec![
            Field::new("partition", DataType::UInt64, false),
            Field::new("tasks", DataType::UInt64, false),
            Field::new("files", DataType::UInt64, false),
            Field::new("retried", DataType::Boolean, false),
            Field::new("location", DataType::Utf8, true),
            Field::new("size", DataType::UInt64, false),
            Field::new("num_rows", DataType::UInt64, false),
            Field::new("rename_id", DataType::FixedSizeBinary(16), true),
            Field::new("upload_id", DataType::Utf8, true),
            Field::new(
                "parts",
                DataType::List(Arc::new(Field::new_list_field(DataType::Utf8, false))),
                true,
            ),
        ]))
    });
    Arc::clone(&SCHEMA)
}

pub(crate) fn file_wire_bytes(file: &StagedFile) -> usize {
    let publish_bytes = match &file.publish {
        Publish::Rename(_) => 16,
        Publish::Multipart { upload_id, parts } => {
            upload_id.len() + parts.iter().map(|p| p.len() + 4).sum::<usize>()
        }
    };
    file.location.as_ref().len() + publish_bytes
}

/// Builds the single-row output batch of a writer partition that staged zero files.
pub(crate) fn writer_empty_batch(
    partition: usize,
    tasks: usize,
    retried: bool,
) -> Result<RecordBatch> {
    let schema = writer_output_schema();
    let columns: Vec<ArrayRef> = vec![
        Arc::new(UInt64Array::from_value(partition as u64, 1)),
        Arc::new(UInt64Array::from_value(tasks as u64, 1)),
        Arc::new(UInt64Array::from_value(0, 1)),
        Arc::new(BooleanArray::from(vec![retried])),
        new_null_array(schema.field(4).data_type(), 1),
        Arc::new(UInt64Array::from_value(0, 1)),
        Arc::new(UInt64Array::from_value(0, 1)),
        new_null_array(schema.field(7).data_type(), 1),
        new_null_array(schema.field(8).data_type(), 1),
        new_null_array(schema.field(9).data_type(), 1),
    ];
    Ok(RecordBatch::try_new(schema, columns)?)
}

/// Builds an output batch for a non-empty slice of staged files of one writer partition.
pub(crate) fn writer_files_batch(
    table_path: &Path,
    partition: usize,
    tasks: usize,
    total_files: usize,
    retried: bool,
    chunk: &[Option<StagedFile>],
) -> Result<RecordBatch> {
    let rows = chunk.len();
    let mut locations = StringBuilder::with_capacity(rows, rows * 48);
    let mut sizes = Vec::with_capacity(rows);
    let mut num_rows = Vec::with_capacity(rows);
    let mut rename_ids = FixedSizeBinaryBuilder::with_capacity(rows, 16);
    let mut upload_ids = StringBuilder::with_capacity(rows, 0);
    let mut parts = ListBuilder::with_capacity(StringBuilder::new(), rows)
        .with_field(Arc::new(Field::new_list_field(DataType::Utf8, false)));

    for slot in chunk {
        let file = slot
            .as_ref()
            .ok_or_else(|| internal_datafusion_err!("missing staged file in writer task"))?;
        locations.append_value(relative_location(table_path, &file.location)?);
        sizes.push(file.size);
        num_rows.push(file.num_rows);
        match &file.publish {
            Publish::Rename(id) => {
                rename_ids.append_value(id.as_bytes())?;
                upload_ids.append_null();
                parts.append_null();
            }
            Publish::Multipart {
                upload_id,
                parts: part_ids,
            } => {
                rename_ids.append_null();
                upload_ids.append_value(upload_id);
                for part_id in part_ids {
                    parts.values().append_value(part_id);
                }
                parts.append(true);
            }
        }
    }

    let columns: Vec<ArrayRef> = vec![
        Arc::new(UInt64Array::from_value(partition as u64, rows)),
        Arc::new(UInt64Array::from_value(tasks as u64, rows)),
        Arc::new(UInt64Array::from_value(total_files as u64, rows)),
        Arc::new(BooleanArray::from(vec![retried; rows])),
        Arc::new(locations.finish()),
        Arc::new(UInt64Array::from(sizes)),
        Arc::new(UInt64Array::from(num_rows)),
        Arc::new(rename_ids.finish()),
        Arc::new(upload_ids.finish()),
        Arc::new(parts.finish()),
    ];
    Ok(RecordBatch::try_new(writer_output_schema(), columns)?)
}

#[derive(Debug, Clone, Copy)]
struct ReportedTask {
    files: u64,
    rows_seen: u64,
    retried: bool,
}

#[derive(Debug, Default)]
pub(crate) struct WriterOutputs {
    expected_tasks: Option<u64>,
    reported: HashMap<u64, ReportedTask>,
    locations: HashSet<Path>,
    total_rows: u64,
    any_retried: bool,
}

impl WriterOutputs {
    /// Decodes `batch`, appending every valid [`StagedFile`] to `staged` even if a later
    /// row or invariant check fails so the caller's guard can abort all staged files.
    pub(crate) fn add_batch(
        &mut self,
        table_path: &Path,
        batch: &RecordBatch,
        staged: &mut Vec<StagedFile>,
    ) -> Result<()> {
        let [
            partition,
            tasks,
            files,
            retried,
            location,
            size,
            num_rows,
            rename_id,
            upload_id,
            parts,
        ] = batch.columns()
        else {
            return internal_err!("invalid output of a writer task: expected 10 columns");
        };
        let partition = as_uint64_array(partition).map_err(invalid_writer_output)?;
        let tasks = as_uint64_array(tasks).map_err(invalid_writer_output)?;
        let files = as_uint64_array(files).map_err(invalid_writer_output)?;
        let retried = as_boolean_array(retried).map_err(invalid_writer_output)?;
        let location = as_string_array(location).map_err(invalid_writer_output)?;
        let size = as_uint64_array(size).map_err(invalid_writer_output)?;
        let num_rows = as_uint64_array(num_rows).map_err(invalid_writer_output)?;
        let rename_id = rename_id
            .as_any()
            .downcast_ref::<FixedSizeBinaryArray>()
            .ok_or_else(|| {
                internal_datafusion_err!(
                    "invalid output of a writer task: expected FixedSizeBinaryArray"
                )
            })?;
        let upload_id = as_string_array(upload_id).map_err(invalid_writer_output)?;
        let parts = as_list_array(parts).map_err(invalid_writer_output)?;

        if rename_id.value_length() != 16
            || partition.null_count() != 0
            || tasks.null_count() != 0
            || files.null_count() != 0
            || retried.null_count() != 0
            || size.null_count() != 0
            || num_rows.null_count() != 0
            || parts.values().null_count() != 0
        {
            return internal_err!("invalid output of a writer task: unexpected null or width");
        }

        let mut result = Ok(());
        for i in 0..batch.num_rows() {
            let decoded_file = if location.is_null(i) {
                if !rename_id.is_null(i)
                    || !upload_id.is_null(i)
                    || !parts.is_null(i)
                    || size.value(i) != 0
                    || num_rows.value(i) != 0
                {
                    Err(internal_datafusion_err!(
                        "invalid output of a writer task: non-empty fields on empty partition row"
                    ))
                } else {
                    Ok(None)
                }
            } else {
                let loc = resolve_location(table_path, location.value(i));
                let publish = if !rename_id.is_null(i) && upload_id.is_null(i) && parts.is_null(i) {
                    Uuid::from_slice(rename_id.value(i))
                        .map(Publish::Rename)
                        .map_err(invalid_writer_output)
                } else if rename_id.is_null(i) && !upload_id.is_null(i) && !parts.is_null(i) {
                    let list = parts.value(i);
                    as_string_array(list.as_ref())
                        .map_err(invalid_writer_output)
                        .map(|arr| Publish::Multipart {
                            upload_id: upload_id.value(i).to_string(),
                            parts: (0..arr.len()).map(|j| arr.value(j).to_string()).collect(),
                        })
                } else {
                    internal_err!("invalid output of a writer task: invalid publish columns")
                };
                match (loc, publish) {
                    (Ok(location), Ok(publish)) => Ok(Some(StagedFile {
                        location,
                        size: size.value(i),
                        num_rows: num_rows.value(i),
                        publish,
                    })),
                    (Err(e), _) | (_, Err(e)) => Err(e),
                }
            };

            match decoded_file {
                Ok(file) => {
                    let check = self.check_row(
                        partition.value(i),
                        tasks.value(i),
                        files.value(i),
                        retried.value(i),
                        file.as_ref(),
                    );
                    if let Some(file) = file {
                        staged.push(file);
                    }
                    result = result.and(check);
                }
                Err(e) => result = result.and(Err(e)),
            }
        }
        result
    }

    fn check_row(
        &mut self,
        partition: u64,
        tasks: u64,
        files: u64,
        retried: bool,
        file: Option<&StagedFile>,
    ) -> Result<()> {
        if tasks == 0 {
            return internal_err!("invalid output of a writer task: zero writer tasks");
        }
        if *self.expected_tasks.get_or_insert(tasks) != tasks {
            return internal_err!("the writer tasks disagree on their number");
        }
        if partition >= tasks {
            return internal_err!(
                "writer partition {partition} is not one of the {tasks} writer tasks"
            );
        }
        if file.is_some() != (files > 0) {
            return internal_err!("writer partition {partition} has an invalid file count");
        }
        let entry = self.reported.entry(partition).or_insert(ReportedTask {
            files,
            rows_seen: 0,
            retried,
        });
        entry.rows_seen += 1;
        if entry.files != files || entry.retried != retried || entry.rows_seen > files.max(1) {
            return internal_err!(
                "writer partition {partition} emitted inconsistent or duplicate rows"
            );
        }
        if let Some(file) = file
            && !self.locations.insert(file.location.clone())
        {
            return internal_err!("duplicate staged file location {}", file.location);
        }
        self.total_rows += file.map_or(0, |f| f.num_rows);
        self.any_retried |= retried;
        Ok(())
    }

    pub(crate) fn finish(&self) -> Result<(u64, bool)> {
        let received = self
            .reported
            .values()
            .filter(|task| task.rows_seen == task.files.max(1))
            .count() as u64;
        if self.expected_tasks != Some(received) {
            return exec_err!(
                "the write is incomplete: the output of {received} of {} writer tasks has arrived",
                self.expected_tasks
                    .map_or_else(|| "its".to_string(), |tasks| tasks.to_string())
            );
        }
        Ok((self.total_rows, self.any_retried))
    }

    #[cfg(test)]
    pub(crate) fn single_partition_summary(&self) -> Result<(u64, bool)> {
        if self.reported.len() != 1 {
            return internal_err!("unexpected partition summary in single-task test");
        }
        let Some((&partition, task)) = self.reported.iter().next() else {
            return internal_err!("missing partition summary in single-task test");
        };
        if !self.expected_tasks.is_some_and(|tasks| partition < tasks) {
            return internal_err!("unexpected task count in single-task test");
        }
        if task.rows_seen != task.files.max(1) {
            return exec_err!("incomplete single-partition output in test");
        }
        Ok((self.total_rows, self.any_retried))
    }
}

/// Deletes the files. A file that does not exist is not an error, including
/// when a directory component of its path is a regular file.
/// All files are tried, and the first error is returned.
async fn delete_files(store: &Arc<dyn ObjectStore>, files: Vec<Path>) -> Result<()> {
    let mut deleted = store.delete_stream(stream::iter(files.into_iter().map(Ok)).boxed());
    let mut result = Ok(());
    while let Some(file) = deleted.next().await {
        match file {
            Ok(_) | Err(object_store::Error::NotFound { .. }) => {}
            Err(e) if has_io_error_kind(&e, std::io::ErrorKind::NotADirectory) => {}
            Err(e) => result = result.and(Err(e.into())),
        }
    }
    result
}

/// Runs the work that makes a write visible in a task of its own, which is
/// not canceled when the caller is. The state of the write is unknown if
/// the task does not end.
pub(crate) async fn run_to_end(
    runtime: &RuntimeHandle,
    work: impl Future<Output = Result<()>> + Send + 'static,
) -> Result<()> {
    match runtime.primary().spawn_detached(work).await {
        Ok(result) => result,
        Err(e) => Err(commit_state_unknown(
            "the task that publishes the files of the write has not ended",
            DataFusionError::External(Box::new(e)),
        )),
    }
}

async fn remove_leftover_objects(store: &Arc<dyn ObjectStore>, table_path: &Path, write_id: &Uuid) {
    let objects = match store.list_with_delimiter(Some(table_path)).await {
        Ok(list) => list.objects,
        Err(object_store::Error::NotFound { .. }) => return,
        Err(e) => {
            log::warn!(
                "failed to list the staged objects of the write {write_id} to {table_path}: {e}"
            );
            return;
        }
    };
    let leftover: Vec<Path> = objects
        .into_iter()
        .map(|object| object.location)
        .filter(|location| {
            location
                .filename()
                .is_some_and(|name| is_staged_name_of_write(name, write_id))
        })
        .collect();
    if leftover.is_empty() {
        return;
    }
    log::warn!(
        "removing {} staged objects of the write {write_id} to {table_path} that no writer task has reported",
        leftover.len()
    );
    if let Err(e) = delete_files(store, leftover).await {
        log::warn!("failed to remove staged objects of the write {write_id} to {table_path}: {e}");
    }
}

/// How a listing file write replaces existing objects in the table directory.
#[derive(Debug, Clone, Default, Eq, PartialEq, Hash, PartialOrd)]
pub enum FileWriteOverwriteMode {
    /// Append new files without deleting existing files.
    #[default]
    None,
    /// Replace all content under the table directory.
    Full,
    /// Replace only content under `table_path / prefix`.
    Static {
        prefix: Path,
        options: PartitionOverwriteOptions,
    },
    /// Replace all on-disk spellings of the partitions that receive new files.
    Dynamic(PartitionOverwriteOptions),
}

#[derive(Debug, Clone, Default, Eq, PartialEq, Hash, PartialOrd)]
pub struct PartitionOverwriteOptions {
    pub fields: Vec<FieldRef>,
    pub time_zone: Option<String>,
}

/// The touched partition keys, grouped by their common leading values.
#[derive(Default)]
struct PartitionKeys {
    column: String,
    children: HashMap<ScalarValue, PartitionKeys>,
}

impl PartitionOverwriteOptions {
    fn value(&self, depth: usize, raw: &str) -> ScalarValue {
        use sail_common::utils::hive_partition::{DEFAULT_PARTITION_NAME, unescape_path_name};

        if raw == DEFAULT_PARTITION_NAME {
            return ScalarValue::Null;
        }
        self.fields
            .get(depth)
            .and_then(|field| {
                crate::listing::partition::parse_partition_value(
                    raw,
                    field,
                    self.time_zone.as_deref(),
                    true,
                )
                .ok()
            })
            .unwrap_or_else(|| ScalarValue::Utf8(Some(unescape_path_name(raw).into_owned())))
    }
}

impl FileWriteOverwriteMode {
    /// Discover each affected parent once, matching directory aliases using the
    /// same types and time zone as the partition reader.
    pub(super) async fn partition_directories(
        &self,
        store: &dyn ObjectStore,
        table_path: &Path,
        written_dirs: impl Iterator<Item = Path> + Send,
    ) -> Result<Vec<Path>> {
        use sail_common::utils::hive_partition::{partition_value_for_column, unescape_path_name};
        let (options, prefixes) = match self {
            Self::Static { prefix, options } => (options, HashSet::from([prefix.clone()])),
            Self::Dynamic(options) => {
                let mut prefixes = HashSet::new();
                for dir in written_dirs.filter(|dir| dir != table_path) {
                    let parts = dir.prefix_match(table_path).ok_or_else(|| {
                        internal_datafusion_err!("partition {dir} is outside table {table_path}")
                    })?;
                    prefixes.insert(Path::from_iter(parts));
                }
                (options, prefixes)
            }
            _ => return internal_err!("expected a partition overwrite"),
        };
        if prefixes.is_empty() {
            return Ok(vec![]);
        }

        let mut keys = PartitionKeys::default();
        for prefix in prefixes {
            let mut node = &mut keys;
            for (depth, part) in prefix.parts().enumerate() {
                let (name, raw) = part
                    .as_ref()
                    .split_once('=')
                    .ok_or_else(|| internal_datafusion_err!("invalid partition prefix {prefix}"))?;
                let name = unescape_path_name(name);
                if node.children.is_empty() {
                    node.column = name.into_owned();
                } else if name != node.column {
                    return internal_err!("inconsistent partition columns in {prefix}");
                }
                // TODO: Carry the original timestamp into overwrite matching. During a DST
                // overlap the Spark directory name omits the offset, so reconstructing a
                // later instant here can select the earlier offset-bearing legacy directory
                // for deletion and leave the intended legacy directory untouched.
                node = node.children.entry(options.value(depth, raw)).or_default();
            }
        }
        let mut found = Vec::new();
        let mut pending = vec![(table_path.clone(), &keys, 0)];
        while let Some((dir, node, depth)) = pending.pop() {
            if node.children.is_empty() {
                found.push(dir);
                continue;
            }
            let listing = match store.list_with_delimiter(Some(&dir)).await {
                Ok(listing) => listing,
                Err(object_store::Error::NotFound { .. }) => continue,
                Err(e) => return Err(e.into()),
            };
            for child in listing.common_prefixes {
                if let Some(raw) = child
                    .filename()
                    .and_then(|part| partition_value_for_column(part, &node.column, true))
                    && let Some(next) = node.children.get(&options.value(depth, raw))
                {
                    pending.push((child, next, depth + 1));
                }
            }
        }
        Ok(found)
    }

    pub fn is_overwrite(&self) -> bool {
        !matches!(self, Self::None)
    }
}

/// The commit of a write: the work that makes the staged files of the writer
/// tasks visible, or that removes them.
#[derive(Debug, Clone)]
struct WriteCommit {
    publisher: Publisher,
    table_path: Path,
    write_id: Uuid,
    /// How the write replaces existing content in the table directory.
    overwrite: FileWriteOverwriteMode,
    /// Whether the `_SUCCESS` file is written.
    write_success_file: bool,
    /// Whether the store is the root local file system (`file:///`).
    local_fs_root: bool,
    /// Listing cache invalidation scope when a listing cache is configured on the runtime.
    cache_invalidation: Option<ListingCacheInvalidation>,
    runtime: RuntimeHandle,
}

impl WriteCommit {
    /// Removes staged files that are not published. The files are removed
    /// by a separate task, which is not canceled when the commit is.
    async fn remove(&self, files: Vec<StagedFile>) {
        if files.is_empty() {
            return;
        }
        log::warn!(
            "removing {} staged files of the write {} to {}, which are not published",
            files.len(),
            self.write_id,
            self.table_path
        );
        let publisher = self.publisher.clone();
        let table_path = self.table_path.clone();
        let write_id = self.write_id;
        // The files are removed whether or not the task is awaited.
        let _ = self
            .runtime
            .primary()
            .spawn_detached(
                async move { publisher.abort_all(&table_path, &write_id, &files).await },
            )
            .await;
    }

    /// Lists the content of the table directory that an overwrite replaces.
    /// Returns the locations of the objects and whether the directory has
    /// a `_SUCCESS` file, which is not among the locations.
    ///
    /// This is everything in the directory except for the objects that
    /// the writes to the table have staged, since these can belong to a write
    /// that is running, and except for the locations of the files of this
    /// write, which are never deleted as old content.
    async fn list_old_content(&self, files: &[StagedFile]) -> Result<(Vec<Path>, bool)> {
        let own: HashSet<&Path> = files.iter().map(|file| &file.location).collect();
        let success_file = self.table_path.clone().join(SUCCESS_FILE_NAME);
        let mut has_success_file = false;
        let mut locations = vec![];
        match &self.overwrite {
            FileWriteOverwriteMode::None => return Ok((locations, false)),
            FileWriteOverwriteMode::Full => {
                let mut objects = self.publisher.store().list(Some(&self.table_path));
                while let Some(object) = objects.try_next().await? {
                    if object.location == success_file {
                        has_success_file = true;
                    } else if !is_staged_object(&object.location) && !own.contains(&object.location)
                    {
                        locations.push(object.location);
                    }
                }
            }
            FileWriteOverwriteMode::Static { .. } | FileWriteOverwriteMode::Dynamic(_) => {
                let dirs = files.iter().filter_map(|file| file.location.parent());
                for target in self
                    .overwrite
                    .partition_directories(self.publisher.store().as_ref(), &self.table_path, dirs)
                    .await?
                {
                    let mut objects = self.publisher.store().list(Some(&target));
                    while let Some(object) = objects.try_next().await? {
                        if !is_staged_object(&object.location) && !own.contains(&object.location) {
                            locations.push(object.location);
                        }
                    }
                }
            }
        }
        Ok((locations, has_success_file))
    }

    /// Moves aside any existing object in `old_content` whose path is a parent
    /// directory of a file in `files` when publishing by rename.
    ///
    /// On a file system, a regular file at `table/p=1` blocks creating
    /// `table/p=1/part-0.parquet`. Renaming `table/p=1` to a hidden staged path
    /// before `publish_files` lets the new directory be created, replaces the
    /// entry in `old_content` so step 3 deletes the staged-aside file rather
    /// than the new directory, and records `(original, staged_aside)` so
    /// `undo` can restore it if publication fails.
    async fn stage_aside_blockers(
        &self,
        store: &Arc<dyn ObjectStore>,
        files: &[StagedFile],
        old_content: &mut [Path],
    ) -> std::result::Result<Vec<(Path, Path)>, (DataFusionError, Vec<(Path, Path)>)> {
        if !matches!(self.publisher, Publisher::Rename { .. }) || old_content.is_empty() {
            return Ok(vec![]);
        }
        let table_len = self.table_path.as_ref().len();
        let mut ancestors: HashSet<&str> = HashSet::new();
        for file in files {
            let mut path = file.location.as_ref();
            while let Some((parent, _)) = path.rsplit_once('/') {
                if parent.len() <= table_len || !ancestors.insert(parent) {
                    break;
                }
                path = parent;
            }
        }
        if ancestors.is_empty() {
            return Ok(vec![]);
        }
        let mut moved = vec![];
        for old in old_content.iter_mut() {
            if ancestors.contains(old.as_ref()) {
                let aside = staged_file_path(&self.table_path, &self.write_id, &Uuid::new_v4());
                if let Err(e) = store.rename(old, &aside).await {
                    return Err((e.into(), moved));
                }
                let original = std::mem::replace(old, aside.clone());
                moved.push((original, aside));
            }
        }
        Ok(moved)
    }

    async fn remove_empty_local_dirs(&self, files: &[StagedFile], root: &Path) {
        let local = object_store::local::LocalFileSystem::new();
        let prefix = format!("{}/", root.as_ref());
        let mut dirs: Vec<&str> = vec![root.as_ref()];
        for file in files {
            let mut path = file.location.as_ref();
            if !path.starts_with(&prefix) {
                continue;
            }
            while let Some((parent, _)) = path.rsplit_once('/') {
                if parent.len() <= root.as_ref().len() {
                    break;
                }
                dirs.push(parent);
                path = parent;
            }
        }
        dirs.sort_by_key(|d| (std::cmp::Reverse(d.len()), *d));
        dirs.dedup();
        let fs_paths: Vec<_> = dirs
            .into_iter()
            .filter_map(|dir| {
                Path::parse(dir)
                    .ok()
                    .and_then(|obj_path| local.path_to_filesystem(&obj_path).ok())
            })
            .collect();
        if fs_paths.is_empty() {
            return;
        }
        let work = move || {
            for fs_path in fs_paths {
                let _ = std::fs::remove_dir(fs_path);
            }
        };
        let _ = self.runtime.primary().spawn_blocking(work).await;
    }

    /// Restores old files that were moved aside before `publish_files`.
    /// If restoring fails, deletes any remaining staged-aside files so hidden
    /// objects do not leak, and returns the first restoration error.
    async fn restore_moved_aside(
        &self,
        store: &Arc<dyn ObjectStore>,
        files: &[StagedFile],
        moved_aside: Vec<(Path, Path)>,
    ) -> Result<()> {
        if moved_aside.is_empty() {
            return Ok(());
        }
        let mut first_error: Option<DataFusionError> = None;
        let mut unmended_backups: Vec<String> = Vec::new();
        for (original, aside) in moved_aside.into_iter().rev() {
            let mut outcome = store.rename(&aside, &original).await;
            if let Err(e) = &outcome
                && self.local_fs_root
                && has_io_error_kind(e, std::io::ErrorKind::IsADirectory)
            {
                self.remove_empty_local_dirs(files, &original).await;
                outcome = store.rename(&aside, &original).await;
            }
            if let Err(e) = outcome {
                if first_error.is_none() {
                    first_error = Some(e.into());
                }
                unmended_backups.push(format!("{aside} (for {original})"));
            }
        }
        match first_error {
            Some(err) if !unmended_backups.is_empty() => Err(exec_datafusion_err!(
                "{err}. Preserved unrestored backups: {}",
                unmended_backups.join(", ")
            )),
            Some(err) => Err(err),
            None => Ok(()),
        }
    }

    /// Publishes the files. Returns the indices of the files that are not
    /// published, each with its error.
    async fn publish_files(&self, files: &[StagedFile]) -> Vec<(usize, DataFusionError)> {
        stream::iter(0..files.len())
            .map(|i| async move {
                let result = match files.get(i) {
                    Some(file) => {
                        self.publisher
                            .publish(&self.table_path, &self.write_id, file)
                            .await
                    }
                    None => internal_err!("missing staged file"),
                };
                result.err().map(|e| (i, e))
            })
            .buffer_unordered(PUBLISH_CONCURRENCY)
            .filter_map(futures::future::ready)
            .collect()
            .await
    }

    /// Makes the write visible. This must run to its end once it has started.
    ///
    /// The steps are in this order:
    ///
    ///   1. A write that overwrites lists the old content of the table
    ///      directory and deletes its `_SUCCESS` file. A failure up to here
    ///      leaves the table as it was, and the staged files are removed.
    ///   2. The files are published. If some of them are not, the files
    ///      that were published are deleted, the others are removed,
    ///      and the `_SUCCESS` file is written again if it was deleted.
    ///      The table is then as it was, unless a reader has seen some of
    ///      the files in the meantime, or unless the object store keeps
    ///      deleted objects as versions.
    ///   3. A write that overwrites deletes the old content.
    ///   4. The `_SUCCESS` file is written.
    ///
    /// A failure after the files were published, or a failure to undo
    /// a partial publication, leaves the table in a state that is reported
    /// as unknown to the client of the write. The directory then
    /// has no `_SUCCESS` file of this write. A write that appends does not
    /// touch the `_SUCCESS` file of an earlier write before it writes its own,
    /// as in Spark, so that file can be present while the directory has
    /// a part of the files of this write, for example when the process is
    /// stopped while the files are published. It is deleted when a partial
    /// publication cannot be undone, if the object store allows it.
    ///
    /// A write that overwrites deletes the old content only after the new
    /// files are published. This is an intentional deviation from Spark, which
    /// deletes the old content before the write starts. A Spark overwrite that
    /// fails has lost the old content, and its readers see an empty or partial
    /// table while it runs. Here the old content is kept unless the write
    /// succeeds, and the readers see it until the files are published.
    /// The cost is that a reader that lists the directory between steps 2
    /// and 3 sees the old and the new rows together. This lasts as long as
    /// it takes to publish the files and to delete the old content, which is
    /// one small request for each file, with many requests at the same time.
    async fn publish(self, files: Vec<StagedFile>) -> Result<()> {
        let store = Arc::clone(self.publisher.store());
        let success_file = self.table_path.clone().join(SUCCESS_FILE_NAME);

        let prepared = async {
            if let Some(file) = files.iter().find(|file| !self.publisher.accepts(file)) {
                return internal_err!(
                    "the file {} is staged in another way than the commit publishes files: \
                    the sessions of the writer tasks and of the commit do not have \
                    the same kind of object store",
                    file.location
                );
            }
            if !self.overwrite.is_overwrite() {
                return Ok((vec![], false, vec![]));
            }
            let (mut old_content, has_success_file) = self.list_old_content(&files).await?;
            if has_success_file {
                delete_files(&store, vec![success_file.clone()]).await?;
            }
            match self
                .stage_aside_blockers(&store, &files, &mut old_content)
                .await
            {
                Ok(moved_aside) => Ok((old_content, has_success_file, moved_aside)),
                Err((error, moved_aside)) => {
                    let restored = self.restore_moved_aside(&store, &[], moved_aside).await;
                    let restored = match (restored, has_success_file) {
                        (Ok(()), true) => store
                            .put(&success_file, PutPayload::default())
                            .await
                            .map(|_| ())
                            .map_err(DataFusionError::from),
                        (other, _) => other,
                    };
                    Err(match restored {
                        Ok(()) => error,
                        Err(restore_err) => {
                            let _ = delete_files(&store, vec![success_file.clone()]).await;
                            commit_state_unknown(
                                format!(
                                    "the write could not prepare the table directory ({error}), \
                                    and the previous content could not be restored"
                                ),
                                restore_err,
                            )
                        }
                    })
                }
            }
        };
        let (old_content, had_success_file, moved_aside) = match prepared.await {
            Ok(prepared) => prepared,
            Err(e) => {
                self.remove(files).await;
                return Err(e);
            }
        };

        let failed = self.publish_files(&files).await;
        if !failed.is_empty() {
            return Err(self
                .undo(files, failed, moved_aside, had_success_file)
                .await);
        }

        delete_files(&store, old_content).await.map_err(|e| {
            commit_state_unknown(
                "the files of the write are published, but the old content \
                of the table directory could not be deleted",
                e,
            )
        })?;
        if self.write_success_file {
            store
                .put(&success_file, PutPayload::default())
                .await
                .map_err(|e| {
                    commit_state_unknown(
                        "the files of the write are published, \
                        but the _SUCCESS file could not be written",
                        e.into(),
                    )
                })?;
        }
        Ok(())
    }

    /// Undoes a publication that has failed for some of the files,
    /// and returns the error of the write.
    async fn undo(
        &self,
        files: Vec<StagedFile>,
        failed: Vec<(usize, DataFusionError)>,
        moved_aside: Vec<(Path, Path)>,
        restore_success_file: bool,
    ) -> DataFusionError {
        let store = Arc::clone(self.publisher.store());
        let success_file = self.table_path.clone().join(SUCCESS_FILE_NAME);
        let unpublished: HashSet<usize> = failed.iter().map(|(i, _)| *i).collect();
        let error = match failed.into_iter().next() {
            Some((_, error)) => error,
            None => internal_datafusion_err!("missing error of a file that is not published"),
        };
        log::warn!(
            "{} of {} files of the write {} to {} could not be published, \
            and the write is undone: {error}",
            unpublished.len(),
            files.len(),
            self.write_id,
            self.table_path
        );
        // Only files that were published (including any multipart upload that
        // completed before its abort arrived) are deleted; deleting an
        // unpublished path can fail with a permission error on an inaccessible
        // directory or prefix where no object was ever created.
        let mut published = Vec::with_capacity(files.len() - unpublished.len());
        let mut staged = Vec::with_capacity(unpublished.len());
        for (i, file) in files.iter().enumerate() {
            if unpublished.contains(&i) {
                staged.push(file.clone());
            } else {
                published.push(file.location.clone());
            }
        }
        published.extend(
            self.publisher
                .abort_unpublished(&self.table_path, &self.write_id, &staged)
                .await,
        );
        let deleted = if published.is_empty() {
            Ok(())
        } else {
            delete_files(&store, published).await
        };
        let restored = self.restore_moved_aside(&store, &files, moved_aside).await;
        let undone = deleted
            .map_err(|e| ("the files that were published could not be deleted", e))
            .and_then(|()| restored.map_err(|e| ("the previous content could not be restored", e)));
        let undone = match (undone, restore_success_file) {
            (Ok(()), true) => store
                .put(&success_file, PutPayload::default())
                .await
                .map(|_| ())
                .map_err(|e| ("the previous content could not be restored", e.into())),
            (other, _) => other,
        };
        match undone {
            Ok(()) => error.context(
                "the files of the write could not be published, \
                and the table directory is as it was before the write",
            ),
            Err((what, e)) => {
                // The directory can have some of the files of the write, or lack
                // its previous content, so it must not have a `_SUCCESS` file.
                if let Err(e) = delete_files(&store, vec![success_file]).await {
                    log::warn!(
                        "failed to delete the _SUCCESS file of {}: {e}",
                        self.table_path
                    );
                }
                commit_state_unknown(
                    format!("the files of the write could not be published ({error}), and {what}"),
                    e,
                )
            }
        }
    }

    /// Removes the staged objects of the write that are in the table directory.
    ///
    /// This runs after publication when a distributed write has retried at least
    /// one writer task, cleaning up objects from earlier attempts whose process
    /// was stopped before removing its own files.
    async fn remove_leftover(&self) {
        let Publisher::Rename { store } = &self.publisher else {
            return;
        };
        remove_leftover_objects(store, &self.table_path, &self.write_id).await;
    }

    async fn commit_files(&self, files: Vec<StagedFile>, any_retried: bool) -> Result<()> {
        let commit = self.clone();
        run_to_end(&self.runtime, async move {
            let _invalidate = commit
                .cache_invalidation
                .clone()
                .map(ListingCacheInvalidation::guard);
            let result = commit.clone().publish(files).await;
            if any_retried && !result.as_ref().is_err_and(is_commit_state_unknown) {
                commit.remove_leftover().await;
            }
            result
        })
        .await
        .map_err(NonRetryableError::wrap)
    }

    async fn publish_with_catalog(
        self,
        context: Arc<TaskContext>,
        table_store_url: ObjectStoreUrl,
        files: Vec<StagedFile>,
        mut prepared: PreparedCatalogCommit,
        needs_leftover_sweep: Arc<AtomicBool>,
    ) -> Result<()> {
        let table_store = Arc::clone(self.publisher.store());
        let use_atomic_rename = matches!(self.publisher, Publisher::Rename { .. });
        let success_file = self.table_path.clone().join(SUCCESS_FILE_NAME);

        if let Some(file) = files.iter().find(|file| !self.publisher.accepts(file)) {
            let loc = file.location.clone();
            self.remove(files).await;
            return internal_err!(
                "the file {} is staged in another way than the commit publishes files: \
                the sessions of the writer tasks and of the commit do not have \
                the same kind of object store",
                loc
            );
        }

        if prepared.has_success_file
            && let Err(e) = delete_files(&table_store, vec![success_file.clone()]).await
        {
            self.remove(files).await;
            return Err(e);
        }

        let moved_aside = match stage_aside_blockers_by_store(
            &prepared.stores,
            &context,
            &table_store_url,
            &self.table_path,
            &self.write_id,
            use_atomic_rename,
            &prepared.destinations,
            &mut prepared.old_files,
        )
        .await
        {
            Ok(moved) => moved,
            Err((error, moved)) => {
                self.remove(files).await;
                let restored_aside =
                    restore_moved_aside_by_store(&prepared.stores, &context, &[], moved).await;
                let restored = match (restored_aside, prepared.has_success_file) {
                    (Ok(()), true) => table_store
                        .put(&success_file, PutPayload::default())
                        .await
                        .map(|_| ())
                        .map_err(DataFusionError::from),
                    (other, _) => other,
                };
                return Err(match restored {
                    Ok(()) => error,
                    Err(restore_err) => {
                        let _ = delete_files(&table_store, vec![success_file]).await;
                        commit_state_unknown(
                            format!(
                                "the write could not prepare the table directory ({error}), \
                                and the previous content could not be restored"
                            ),
                            restore_err,
                        )
                    }
                });
            }
        };

        let publish_items: Vec<(StagedFile, ObjectStoreUrl, Path)> = files
            .into_iter()
            .zip(prepared.destinations.iter().cloned())
            .map(|(file, (dest_store_url, dest_path))| (file, dest_store_url, dest_path))
            .collect();

        let outcomes: Vec<CatalogPublishOutcome> = stream::iter(publish_items)
            .map(|(file, dest_store_url, dest_path)| {
                self.publish_single_catalog_file(
                    &context,
                    &table_store,
                    &table_store_url,
                    &prepared.stores,
                    &needs_leftover_sweep,
                    use_atomic_rename,
                    file,
                    dest_store_url,
                    dest_path,
                )
            })
            .buffer_unordered(PUBLISH_CONCURRENCY)
            .collect()
            .await;

        let mut published: BTreeMap<ObjectStoreUrl, Vec<Path>> = BTreeMap::new();
        let mut remaining: Vec<StagedFile> = Vec::new();
        let mut publish_error: Option<DataFusionError> = None;
        let mut uncertain_dests: Vec<(Arc<dyn ObjectStore>, ObjectStoreUrl, Path)> = Vec::new();

        for outcome in outcomes {
            match outcome {
                CatalogPublishOutcome::Published(store_url, path) => {
                    published.entry(store_url).or_default().push(path);
                }
                CatalogPublishOutcome::Failed {
                    error,
                    published: extra,
                    remaining: rem,
                    uncertain,
                } => {
                    if publish_error.is_none() {
                        publish_error = Some(error);
                    }
                    for (store_url, path) in extra {
                        published.entry(store_url).or_default().push(path);
                    }
                    if let Some(rem) = rem {
                        remaining.push(rem);
                    }
                    if let Some(u) = uncertain {
                        uncertain_dests.push(u);
                    }
                }
            }
        }

        if let Some(error) = publish_error {
            let extra_published = self
                .publisher
                .abort_unpublished(&self.table_path, &self.write_id, &remaining)
                .await;
            if !extra_published.is_empty() {
                published
                    .entry(table_store_url.clone())
                    .or_default()
                    .extend(extra_published);
            }
            let probe_error = probe_uncertain_destinations(uncertain_dests, &mut published).await;
            return Err(rollback_catalog_publish(
                &table_store,
                &prepared.stores,
                &context,
                &prepared.destinations,
                &published,
                moved_aside,
                &success_file,
                prepared.has_success_file,
                probe_error,
                error,
                "the files of the write could not be published",
                "the partial publication could not be undone",
            )
            .await);
        }

        if let Err(error) = execute_catalog_table_replace(&context, &prepared).await {
            if is_commit_state_unknown(&error) {
                return Err(error);
            }
            return Err(rollback_catalog_publish(
                &table_store,
                &prepared.stores,
                &context,
                &prepared.destinations,
                &published,
                moved_aside,
                &success_file,
                prepared.has_success_file,
                None,
                error,
                "the table replacement failed",
                "the newly published files could not be removed",
            )
            .await);
        }

        // Synchronize catalog partitions before deleting old files or writing `_SUCCESS`
        // so readers never lose access to old partitions if catalog registration fails.
        finalize_catalog_partitions(&context, &prepared)
            .await
            .map_err(|e| {
                commit_state_unknown(
                    "the files of the write are published, but catalog partition metadata \
                    could not be synchronized",
                    e,
                )
            })?;

        delete_objects_by_store(&prepared.stores, &context, &prepared.old_files)
            .await
            .map_err(|e| {
                commit_state_unknown(
                    "the files of the write are published, but the old content \
                    could not be deleted",
                    e,
                )
            })?;

        if self.write_success_file {
            table_store
                .put(&success_file, PutPayload::default())
                .await
                .map_err(|e| {
                    commit_state_unknown(
                        "the files of the write are published, \
                        but the _SUCCESS file could not be written",
                        e.into(),
                    )
                })?;
        }
        Ok(())
    }

    #[expect(clippy::too_many_arguments)]
    async fn publish_single_catalog_file(
        &self,
        context: &TaskContext,
        table_store: &Arc<dyn ObjectStore>,
        table_store_url: &ObjectStoreUrl,
        stores: &BTreeMap<ObjectStoreUrl, Arc<dyn ObjectStore>>,
        needs_leftover_sweep: &AtomicBool,
        use_atomic_rename: bool,
        file: StagedFile,
        dest_store_url: ObjectStoreUrl,
        dest_path: Path,
    ) -> CatalogPublishOutcome {
        let is_same_store = same_physical_store(&dest_store_url, table_store_url);
        if is_same_store && dest_path == file.location {
            return match self
                .publisher
                .publish(&self.table_path, &self.write_id, &file)
                .await
            {
                Ok(()) => CatalogPublishOutcome::Published(table_store_url.clone(), file.location),
                Err(e) => {
                    let target = file.location.clone();
                    CatalogPublishOutcome::Failed {
                        error: e,
                        published: vec![],
                        remaining: Some(file),
                        uncertain: Some((Arc::clone(table_store), table_store_url.clone(), target)),
                    }
                }
            };
        }
        if is_same_store && matches!(file.publish, Publish::Rename(_)) {
            let mut relocated = file;
            relocated.location = dest_path.clone();
            return match self
                .publisher
                .publish(&self.table_path, &self.write_id, &relocated)
                .await
            {
                Ok(()) => CatalogPublishOutcome::Published(table_store_url.clone(), dest_path),
                Err(e) => CatalogPublishOutcome::Failed {
                    error: e,
                    published: vec![],
                    remaining: Some(relocated),
                    uncertain: Some((Arc::clone(table_store), table_store_url.clone(), dest_path)),
                },
            };
        }
        let (effective_store, effective_store_url) = match resolve_effective_store(
            table_store,
            table_store_url,
            stores,
            context,
            dest_store_url,
        ) {
            Ok(resolved) => resolved,
            Err(e) => {
                return CatalogPublishOutcome::Failed {
                    error: e,
                    published: vec![],
                    remaining: Some(file),
                    uncertain: None,
                };
            }
        };
        match &file.publish {
            Publish::Rename(id) => {
                let staged_src = staged_file_path(&self.table_path, &self.write_id, id);
                match publish_object_to_store(
                    table_store,
                    table_store_url,
                    &staged_src,
                    &effective_store,
                    &effective_store_url,
                    &dest_path,
                    use_atomic_rename,
                )
                .await
                {
                    Ok(outcome) => {
                        if outcome == PublishMoveOutcome::Copied
                            && let Err(e) = table_store.delete(&staged_src).await
                        {
                            needs_leftover_sweep.store(true, Ordering::Release);
                            log::warn!(
                                "failed to remove staged file {} after copy to {}: {e}",
                                staged_src,
                                dest_path
                            );
                        }
                        CatalogPublishOutcome::Published(effective_store_url, dest_path)
                    }
                    Err(e) => CatalogPublishOutcome::Failed {
                        error: e,
                        published: vec![],
                        remaining: Some(file),
                        uncertain: Some((effective_store, effective_store_url, dest_path)),
                    },
                }
            }
            Publish::Multipart { .. } => {
                if let Err(e) = self
                    .publisher
                    .publish(&self.table_path, &self.write_id, &file)
                    .await
                {
                    let target = file.location.clone();
                    return CatalogPublishOutcome::Failed {
                        error: e,
                        published: vec![],
                        remaining: Some(file),
                        uncertain: Some((Arc::clone(table_store), table_store_url.clone(), target)),
                    };
                }
                match publish_object_to_store(
                    table_store,
                    table_store_url,
                    &file.location,
                    &effective_store,
                    &effective_store_url,
                    &dest_path,
                    false,
                )
                .await
                {
                    Ok(PublishMoveOutcome::Renamed) => {
                        CatalogPublishOutcome::Published(effective_store_url, dest_path)
                    }
                    Ok(PublishMoveOutcome::Copied) => {
                        if let Err(e) = table_store.delete(&file.location).await {
                            CatalogPublishOutcome::Failed {
                                error: e.into(),
                                published: vec![
                                    (effective_store_url, dest_path),
                                    (table_store_url.clone(), file.location),
                                ],
                                remaining: None,
                                uncertain: None,
                            }
                        } else {
                            CatalogPublishOutcome::Published(effective_store_url, dest_path)
                        }
                    }
                    Err(e) => CatalogPublishOutcome::Failed {
                        error: e,
                        published: vec![(table_store_url.clone(), file.location)],
                        remaining: None,
                        uncertain: Some((effective_store, effective_store_url, dest_path)),
                    },
                }
            }
        }
    }

    async fn commit_files_with_catalog(
        &self,
        context: Arc<TaskContext>,
        table_store_url: ObjectStoreUrl,
        files: Vec<StagedFile>,
        any_retried: bool,
        prepared: PreparedCatalogCommit,
    ) -> Result<()> {
        let commit = self.clone();
        let cache_invalidation = catalog_commit_cache_invalidation(
            &context,
            &table_store_url,
            &commit.table_path,
            &prepared,
        );
        run_to_end(&self.runtime, async move {
            let _invalidate = cache_invalidation.map(ListingCacheInvalidation::guard);
            let needs_leftover_sweep = Arc::new(AtomicBool::new(any_retried));
            let result = commit
                .clone()
                .publish_with_catalog(
                    context,
                    table_store_url,
                    files,
                    prepared,
                    Arc::clone(&needs_leftover_sweep),
                )
                .await;
            if needs_leftover_sweep.load(Ordering::Acquire)
                && !result.as_ref().is_err_and(is_commit_state_unknown)
            {
                commit.remove_leftover().await;
            }
            result
        })
        .await
        .map_err(NonRetryableError::wrap)
    }
}

enum CatalogPublishOutcome {
    Published(ObjectStoreUrl, Path),
    Failed {
        error: DataFusionError,
        published: Vec<(ObjectStoreUrl, Path)>,
        remaining: Option<StagedFile>,
        uncertain: Option<(Arc<dyn ObjectStore>, ObjectStoreUrl, Path)>,
    },
}

#[expect(clippy::too_many_arguments)]
async fn rollback_catalog_publish(
    table_store: &Arc<dyn ObjectStore>,
    stores: &BTreeMap<ObjectStoreUrl, Arc<dyn ObjectStore>>,
    context: &TaskContext,
    destinations: &[(ObjectStoreUrl, Path)],
    published: &BTreeMap<ObjectStoreUrl, Vec<Path>>,
    moved_aside: BTreeMap<ObjectStoreUrl, Vec<(Path, Path)>>,
    success_file: &Path,
    had_success_file: bool,
    probe_error: Option<DataFusionError>,
    error: DataFusionError,
    failure_context: &str,
    rollback_context: &str,
) -> DataFusionError {
    let deleted = delete_objects_by_store(stores, context, published).await;
    let restored_aside =
        restore_moved_aside_by_store(stores, context, destinations, moved_aside).await;
    let combined = combine_rollback_errors(deleted, restored_aside, probe_error);
    let restored = match (combined, had_success_file) {
        (Ok(()), true) => table_store
            .put(success_file, PutPayload::default())
            .await
            .map(|_| ())
            .map_err(DataFusionError::from),
        (other, _) => other,
    };
    match restored {
        Ok(()) => error,
        Err(restore_err) => {
            let _ = delete_files(table_store, vec![success_file.clone()]).await;
            commit_state_unknown(
                format!("{failure_context} ({error}), and {rollback_context}"),
                restore_err,
            )
        }
    }
}

/// Returns the error of a commit that has changed the table directory and
/// that has not completed. The client of the write receives the error, and nothing
/// attempts the write again.
pub(crate) fn commit_state_unknown(
    message: impl Into<String>,
    source: DataFusionError,
) -> DataFusionError {
    DataFusionError::External(Box::new(CommitStateUnknownError::with_source(
        message.into(),
        source,
    )))
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum CommitGatePhase {
    Staging,
    Publishing,
    Aborted,
}

#[derive(Debug, Default)]
struct RenameSweepState {
    /// Whether the initial post-`CloseJob` sweep has been started.
    initial_started: bool,
    /// Whether a single-flight directory sweep task is currently running.
    running: bool,
    /// Whether another full directory sweep must run after the current pass finishes.
    pending: bool,
    /// Callers awaiting completion of the currently running sweep pass.
    current_waiters: Vec<oneshot::Sender<()>>,
    /// Callers awaiting completion of the next coalesced sweep pass.
    pending_waiters: Vec<oneshot::Sender<()>>,
}

#[derive(Debug)]
struct WriteCommitGateState {
    phase: CommitGatePhase,
    /// Staged multipart uploads `(location, upload_id)` received by failed or
    /// canceled commit attempts on a persisted input, aborted only if the job
    /// itself fails or is canceled before publication starts.
    deferred_multipart: HashSet<(Path, String)>,
    /// Single-flight directory sweep state for aborted rename-store writes.
    rename_sweep: RenameSweepState,
}

#[derive(Debug)]
pub(crate) struct WriteCommitGate {
    write_id: Uuid,
    /// Whether this commit reads from a blocking upstream stage in a separate
    /// retry region whose staged files must survive a commit-stage attempt retry.
    persisted_input: bool,
    state: Mutex<WriteCommitGateState>,
}

impl WriteCommitGate {
    fn new(write_id: Uuid, persisted_input: bool) -> Self {
        Self {
            write_id,
            persisted_input,
            state: Mutex::new(WriteCommitGateState {
                phase: CommitGatePhase::Staging,
                deferred_multipart: HashSet::new(),
                rename_sweep: RenameSweepState::default(),
            }),
        }
    }

    fn state(&self) -> std::sync::MutexGuard<'_, WriteCommitGateState> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    pub(crate) fn persisted_input(&self) -> bool {
        self.persisted_input
    }

    pub(crate) fn is_publishing(&self) -> bool {
        matches!(self.state().phase, CommitGatePhase::Publishing)
    }

    pub(crate) fn begin_publish(&self) -> Result<()> {
        let mut state = self.state();
        match state.phase {
            CommitGatePhase::Staging => {
                state.phase = CommitGatePhase::Publishing;
                state.deferred_multipart.clear();
                Ok(())
            }
            CommitGatePhase::Aborted => Err(NonRetryableError::wrap(exec_datafusion_err!(
                "the write is canceled"
            ))),
            CommitGatePhase::Publishing => Err(NonRetryableError::wrap(internal_datafusion_err!(
                "write {} has already started publishing",
                self.write_id
            ))),
        }
    }

    /// Handles staged files from an abandoned commit attempt on a persisted input.
    /// Returns files to remove immediately only when the job has already aborted.
    fn record_abandoned(&self, files: Vec<StagedFile>) -> Vec<StagedFile> {
        let mut state = self.state();
        match state.phase {
            CommitGatePhase::Staging => {
                for file in files {
                    if let Publish::Multipart { upload_id, .. } = file.publish {
                        state.deferred_multipart.insert((file.location, upload_id));
                    }
                }
                Vec::new()
            }
            CommitGatePhase::Publishing => Vec::new(),
            CommitGatePhase::Aborted => files,
        }
    }
}

#[derive(Debug)]
pub(crate) struct WriteCommitGates(HashMap<Uuid, Arc<WriteCommitGate>>);

impl WriteCommitGates {
    pub(crate) fn for_write(
        context: &TaskContext,
        write_id: &Uuid,
    ) -> Option<Arc<WriteCommitGate>> {
        context
            .session_config()
            .get_extension::<Self>()
            .and_then(|gates| gates.0.get(write_id).cloned())
    }
}

#[derive(Debug, Default)]
struct InProcessStagedState {
    closed: bool,
    files: Vec<StagedFile>,
}

/// Shared state for a single write's in-process staged files (`local` mode).
#[derive(Debug, Clone, Default)]
pub(crate) struct InProcessWriteFiles(Arc<Mutex<InProcessStagedState>>);

impl InProcessWriteFiles {
    fn state(&self) -> std::sync::MutexGuard<'_, InProcessStagedState> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Moves the staged files of an outgoing writer batch into this shared registry
    /// before the writer task disarms its own guard, or returns an error without taking
    /// any slot if [`CommitAbandonGuard`] has already closed the write.
    pub(crate) fn take_from_slots(&self, slots: &mut [Option<StagedFile>]) -> Result<()> {
        let mut state = self.state();
        if state.closed {
            return exec_err!("the write is canceled");
        }
        for slot in slots {
            if let Some(file) = slot.take() {
                state.files.push(file);
            }
        }
        Ok(())
    }

    fn close_and_clear(&self) {
        let mut state = self.state();
        state.closed = true;
        state.files = Vec::new();
    }

    fn close_and_take(&self) -> Vec<StagedFile> {
        let mut state = self.state();
        state.closed = true;
        std::mem::take(&mut state.files)
    }
}

/// Shared registry of staged files emitted by in-process writer tasks (`local` mode)
/// so [`CommitAbandonGuard`] retains ownership across intermediate channel buffers
/// (such as `CoalescePartitionsExec`) on both error and stream cancellation.
#[derive(Debug)]
pub(crate) struct InProcessStagedFiles(HashMap<Uuid, InProcessWriteFiles>);

impl InProcessStagedFiles {
    pub(crate) fn for_write(context: &TaskContext, write_id: &Uuid) -> Option<InProcessWriteFiles> {
        context
            .session_config()
            .get_extension::<Self>()
            .and_then(|ext| ext.0.get(write_id).cloned())
    }

    pub(crate) fn attach(
        context: &TaskContext,
        write_id: Uuid,
    ) -> (Arc<TaskContext>, InProcessWriteFiles) {
        let shared = InProcessWriteFiles::default();
        let mut map = context
            .session_config()
            .get_extension::<Self>()
            .map(|ext| ext.0.clone())
            .unwrap_or_default();
        map.insert(write_id, shared.clone());
        (
            task_context_with_extension(context, Arc::new(Self(map))),
            shared,
        )
    }
}

struct RenameSweepGuard {
    gate: Arc<WriteCommitGate>,
    finished: bool,
}

impl RenameSweepGuard {
    fn new(gate: Arc<WriteCommitGate>) -> Self {
        Self {
            gate,
            finished: false,
        }
    }
}

impl Drop for RenameSweepGuard {
    fn drop(&mut self) {
        if self.finished {
            return;
        }
        let (current, pending) = {
            let mut state = self.gate.state();
            state.rename_sweep.running = false;
            state.rename_sweep.pending = false;
            (
                std::mem::take(&mut state.rename_sweep.current_waiters),
                std::mem::take(&mut state.rename_sweep.pending_waiters),
            )
        };
        drop(current);
        drop(pending);
    }
}

enum CleanupWork {
    None,
    Wait(oneshot::Receiver<()>),
    RenameSweep {
        store: Arc<dyn ObjectStore>,
        guard: RenameSweepGuard,
        rx: Option<oneshot::Receiver<()>>,
    },
    StagedSweep {
        staged: AbortedStagedWriteCleanup,
        guard: RenameSweepGuard,
        rx: Option<oneshot::Receiver<()>>,
    },
    MultipartAbort {
        publisher: Publisher,
        files: Vec<StagedFile>,
    },
}

async fn drive_rename_sweep(
    store: Arc<dyn ObjectStore>,
    table_path: Path,
    write_id: Uuid,
    mut guard: RenameSweepGuard,
) {
    loop {
        remove_leftover_objects(&store, &table_path, &write_id).await;
        let (done_waiters, keep_running) = {
            let mut state = guard.gate.state();
            let done = std::mem::take(&mut state.rename_sweep.current_waiters);
            if state.rename_sweep.pending {
                state.rename_sweep.pending = false;
                state.rename_sweep.current_waiters =
                    std::mem::take(&mut state.rename_sweep.pending_waiters);
                (done, true)
            } else {
                state.rename_sweep.running = false;
                guard.finished = true;
                (done, false)
            }
        };
        for tx in done_waiters {
            let _ = tx.send(());
        }
        if !keep_running {
            break;
        }
    }
}

async fn drive_staged_sweep(staged: AbortedStagedWriteCleanup, mut guard: RenameSweepGuard) {
    loop {
        staged.cleanup().await;
        let (done_waiters, keep_running) = {
            let mut state = guard.gate.state();
            let done = std::mem::take(&mut state.rename_sweep.current_waiters);
            if state.rename_sweep.pending {
                state.rename_sweep.pending = false;
                state.rename_sweep.current_waiters =
                    std::mem::take(&mut state.rename_sweep.pending_waiters);
                (done, true)
            } else {
                state.rename_sweep.running = false;
                guard.finished = true;
                (done, false)
            }
        };
        for tx in done_waiters {
            let _ = tx.send(());
        }
        if !keep_running {
            break;
        }
    }
}

/// Removes leftover `_staged-<write_id>-*` objects on rename-based stores and
/// deferred multipart uploads on persisted-input writes when a distributed write
/// job fails or is canceled before [`FileWriteCommitExec`] publishes.
#[derive(Debug, Clone)]
pub struct AbortedWriteCleanup {
    publisher: Publisher,
    table_path: Path,
    write_id: Uuid,
    gate: Arc<WriteCommitGate>,
    staged: Option<AbortedStagedWriteCleanup>,
    runtime: RuntimeHandle,
}

impl AbortedWriteCleanup {
    /// Registers aborted-write cleanup targets and shared publish gates for the
    /// given `(commit, persisted_input)` pairs.
    pub fn from_writes<'a>(
        writes: impl IntoIterator<Item = (&'a FileWriteCommitExec, bool)>,
        context: &Arc<TaskContext>,
    ) -> Result<(Arc<TaskContext>, Vec<Self>)> {
        Self::from_writes_and_staged(writes, std::iter::empty(), context)
    }

    /// Registers aborted-write cleanup targets and shared publish gates for both
    /// Parquet [`FileWriteCommitExec`] and staged [`StagedFileWriteCommitExec`] commits.
    pub fn from_writes_and_staged<'a>(
        writes: impl IntoIterator<Item = (&'a FileWriteCommitExec, bool)>,
        staged_writes: impl IntoIterator<Item = (&'a StagedFileWriteCommitExec, bool)>,
        context: &Arc<TaskContext>,
    ) -> Result<(Arc<TaskContext>, Vec<Self>)> {
        let mut cleanups = Vec::new();
        let mut gates = HashMap::new();
        let runtime = context.runtime_handle();
        for (write, persisted_input) in writes {
            let publisher = Publisher::try_new(context, &write.object_store_url)?;
            let gate = gates
                .entry(write.write_id)
                .or_insert_with(|| Arc::new(WriteCommitGate::new(write.write_id, persisted_input)))
                .clone();
            cleanups.push(Self {
                publisher,
                table_path: write.table_path.clone(),
                write_id: write.write_id,
                gate,
                staged: None,
                runtime: runtime.clone(),
            });
        }
        for (write, persisted_input) in staged_writes {
            let publisher = Publisher::try_new(context, write.object_store_url())?;
            let staged_cleanup = AbortedStagedWriteCleanup::from_exec(write, context)?;
            let write_id = *write.write_id();
            let gate = gates
                .entry(write_id)
                .or_insert_with(|| Arc::new(WriteCommitGate::new(write_id, persisted_input)))
                .clone();
            cleanups.push(Self {
                publisher,
                table_path: write.table_path().clone(),
                write_id,
                gate,
                staged: Some(staged_cleanup),
                runtime: runtime.clone(),
            });
        }
        let context = if cleanups.is_empty() {
            Arc::clone(context)
        } else {
            task_context_with_extension(context, Arc::new(WriteCommitGates(gates)))
        };
        Ok((context, cleanups))
    }

    pub fn write_id(&self) -> &Uuid {
        &self.write_id
    }

    /// Atomically marks the write as aborted unless publication has already started.
    /// Returns `true` when post-close cleanup work is needed (always for rename stores
    /// or staged directory writes, and for multipart stores when earlier commit attempts
    /// recorded deferred aborts).
    pub fn mark_aborted(&self) -> bool {
        let mut state = self.gate.state();
        match state.phase {
            CommitGatePhase::Staging => {
                state.phase = CommitGatePhase::Aborted;
            }
            CommitGatePhase::Aborted => {}
            CommitGatePhase::Publishing => return false,
        }
        self.staged.is_some()
            || matches!(self.publisher, Publisher::Rename { .. })
            || !state.deferred_multipart.is_empty()
    }

    /// Returns whether a late terminal worker status should trigger another
    /// directory sweep after the initial post-`CloseJob` sweep started.
    pub fn needs_late_sweep(&self) -> bool {
        if self.staged.is_none() && !matches!(self.publisher, Publisher::Rename { .. }) {
            return false;
        }
        let state = self.gate.state();
        state.phase == CommitGatePhase::Aborted && state.rename_sweep.initial_started
    }

    fn begin_cleanup(&self, wait: bool) -> CleanupWork {
        let mut state = self.gate.state();
        match state.phase {
            CommitGatePhase::Staging => {
                state.phase = CommitGatePhase::Aborted;
            }
            CommitGatePhase::Aborted => {}
            CommitGatePhase::Publishing => return CleanupWork::None,
        }
        if let Some(staged) = self.staged.clone() {
            state.rename_sweep.initial_started = true;
            if state.rename_sweep.running {
                state.rename_sweep.pending = true;
                if wait {
                    let (tx, rx) = oneshot::channel();
                    state.rename_sweep.pending_waiters.push(tx);
                    return CleanupWork::Wait(rx);
                } else {
                    return CleanupWork::None;
                }
            }
            state.rename_sweep.running = true;
            state.rename_sweep.pending = false;
            let rx = wait.then(|| {
                let (tx, rx) = oneshot::channel();
                state.rename_sweep.current_waiters.push(tx);
                rx
            });
            return CleanupWork::StagedSweep {
                staged,
                guard: RenameSweepGuard::new(Arc::clone(&self.gate)),
                rx,
            };
        }
        match &self.publisher {
            Publisher::Rename { store } => {
                state.rename_sweep.initial_started = true;
                if state.rename_sweep.running {
                    state.rename_sweep.pending = true;
                    if wait {
                        let (tx, rx) = oneshot::channel();
                        state.rename_sweep.pending_waiters.push(tx);
                        CleanupWork::Wait(rx)
                    } else {
                        CleanupWork::None
                    }
                } else {
                    state.rename_sweep.running = true;
                    state.rename_sweep.pending = false;
                    let rx = wait.then(|| {
                        let (tx, rx) = oneshot::channel();
                        state.rename_sweep.current_waiters.push(tx);
                        rx
                    });
                    CleanupWork::RenameSweep {
                        store: Arc::clone(store),
                        guard: RenameSweepGuard::new(Arc::clone(&self.gate)),
                        rx,
                    }
                }
            }
            Publisher::Multipart { .. } => {
                let deferred = std::mem::take(&mut state.deferred_multipart);
                if deferred.is_empty() {
                    return CleanupWork::None;
                }
                let files = deferred
                    .into_iter()
                    .map(|(location, upload_id)| StagedFile {
                        location,
                        size: 0,
                        num_rows: 0,
                        publish: Publish::Multipart {
                            upload_id,
                            parts: Vec::new(),
                        },
                    })
                    .collect();
                CleanupWork::MultipartAbort {
                    publisher: self.publisher.clone(),
                    files,
                }
            }
        }
    }

    fn dispatch_cleanup(&self, wait: bool) -> CleanupWait {
        let table_path = self.table_path.clone();
        let write_id = self.write_id;
        match self.begin_cleanup(wait) {
            CleanupWork::None => CleanupWait::None,
            CleanupWork::Wait(rx) => CleanupWait::Signal(rx),
            CleanupWork::RenameSweep { store, guard, rx } => {
                self.runtime
                    .primary()
                    .spawn_detached(drive_rename_sweep(store, table_path, write_id, guard));
                match rx {
                    Some(rx) => CleanupWait::Signal(rx),
                    None => CleanupWait::None,
                }
            }
            CleanupWork::StagedSweep { staged, guard, rx } => {
                self.runtime
                    .primary()
                    .spawn_detached(drive_staged_sweep(staged, guard));
                match rx {
                    Some(rx) => CleanupWait::Signal(rx),
                    None => CleanupWait::None,
                }
            }
            CleanupWork::MultipartAbort { publisher, files } => {
                let handle = self.runtime.primary().spawn_detached(async move {
                    log::warn!(
                        "removing {} staged files of the write {write_id} to {table_path}, which are not published",
                        files.len()
                    );
                    publisher.abort_all(&table_path, &write_id, &files).await;
                });
                CleanupWait::Task(handle)
            }
        }
    }

    /// Schedules a detached cleanup task on the primary runtime without awaiting
    /// completion. Overlapping calls for the same rename-store write coalesce into
    /// at most one running sweep plus one pending rerun.
    pub fn schedule(&self) {
        let _ = self.dispatch_cleanup(false);
    }

    /// Runs cleanup of leftover staged objects or deferred multipart uploads
    /// unless publication has already started, coalescing overlapping rename
    /// sweeps into a single-flight loop and awaiting completion of a pass
    /// started at or after this call.
    pub fn run(&self) -> BoxFuture<'static, ()> {
        let cleanup = self.clone();
        async move {
            cleanup.dispatch_cleanup(true).wait().await;
        }
        .boxed()
    }
}

enum CleanupWait {
    None,
    Signal(oneshot::Receiver<()>),
    Task(JoinHandle<()>),
}

impl CleanupWait {
    async fn wait(self) {
        match self {
            Self::None => {}
            Self::Signal(rx) => {
                let _ = rx.await;
            }
            Self::Task(handle) => {
                let _ = handle.await;
            }
        }
    }
}

struct CommitAbandonGuard {
    commit: WriteCommit,
    files: Vec<StagedFile>,
    in_process: InProcessWriteFiles,
    gate: Option<Arc<WriteCommitGate>>,
    armed: bool,
}

impl CommitAbandonGuard {
    fn new(
        commit: WriteCommit,
        in_process: InProcessWriteFiles,
        gate: Option<Arc<WriteCommitGate>>,
    ) -> Self {
        Self {
            commit,
            files: Vec::new(),
            in_process,
            gate,
            armed: true,
        }
    }

    fn disarm(&mut self) -> Vec<StagedFile> {
        self.armed = false;
        self.in_process.close_and_clear();
        std::mem::take(&mut self.files)
    }

    fn take_abandoned(&mut self) -> Vec<StagedFile> {
        self.armed = false;
        let mut files = std::mem::take(&mut self.files);
        let shared = self.in_process.close_and_take();
        if !shared.is_empty() {
            let mut seen: HashSet<StagedFile> = files.iter().cloned().collect();
            for file in shared {
                if seen.insert(file.clone()) {
                    files.push(file);
                }
            }
        }
        match &self.gate {
            Some(gate) if gate.persisted_input => gate.record_abandoned(files),
            _ => files,
        }
    }
}

impl Drop for CommitAbandonGuard {
    fn drop(&mut self) {
        if !self.armed {
            return;
        }
        let files = self.take_abandoned();
        if files.is_empty() {
            return;
        }
        let commit = self.commit.clone();
        self.commit.runtime.primary().spawn_detached(async move {
            commit.remove(files).await;
        });
    }
}

/// Completes a listing table write after all writer partitions have finished.
///
/// Each writer partition stages its files and emits batches of [`StagedFile`]
/// metadata (or an empty-partition row) to this operator. Nothing of the write
/// is visible to readers until all writer partitions complete. This operator
/// then publishes the staged files, deletes old content when overwriting, and
/// writes the `_SUCCESS` marker when configured, returning a single row with
/// the total number of rows written.
///
/// If the input stream fails, ends with missing writer partitions, or is
/// canceled before publication starts, all received staged files are removed
/// and the table directory is left as it was. Once publication starts, it runs
/// to completion in a detached task even if the caller cancels the stream.
#[derive(Debug, Clone)]
pub struct FileWriteCommitExec {
    input: Arc<dyn ExecutionPlan>,
    object_store_url: ObjectStoreUrl,
    table_path: Path,
    write_id: Uuid,
    /// How the write replaces existing content in the table directory.
    overwrite: FileWriteOverwriteMode,
    /// Whether the `_SUCCESS` file is written.
    write_success_file: bool,
    /// Optional external catalog table and partition commit configuration.
    catalog_commit: Option<CatalogFileCommit>,
    properties: Arc<PlanProperties>,
}

impl FileWriteCommitExec {
    fn build_properties() -> Arc<PlanProperties> {
        Arc::new(
            PlanProperties::new(
                EquivalenceProperties::new(count_schema()),
                Partitioning::UnknownPartitioning(1),
                EmissionType::Final,
                Boundedness::Bounded,
            )
            .with_evaluation_type(EvaluationType::Eager)
            .with_scheduling_type(SchedulingType::Cooperative),
        )
    }

    pub fn new(
        input: Arc<dyn ExecutionPlan>,
        object_store_url: ObjectStoreUrl,
        table_path: Path,
        write_id: Uuid,
    ) -> Self {
        let properties = Self::build_properties();
        Self {
            input,
            object_store_url,
            table_path,
            write_id,
            overwrite: FileWriteOverwriteMode::None,
            write_success_file: true,
            catalog_commit: None,
            properties,
        }
    }

    /// Sets whether the write replaces the content of the table directory.
    pub fn with_overwrite(mut self, overwrite: bool) -> Self {
        self.overwrite = if overwrite {
            FileWriteOverwriteMode::Full
        } else {
            FileWriteOverwriteMode::None
        };
        self
    }

    /// Sets the overwrite mode for replacing existing files.
    pub fn with_overwrite_mode(mut self, overwrite: FileWriteOverwriteMode) -> Self {
        self.overwrite = overwrite;
        self
    }

    pub fn overwrite(&self) -> bool {
        matches!(self.overwrite, FileWriteOverwriteMode::Full)
    }

    pub fn overwrite_mode(&self) -> &FileWriteOverwriteMode {
        &self.overwrite
    }

    /// Sets whether the `_SUCCESS` file is written when the write is completed.
    pub fn with_success_file(mut self, write_success_file: bool) -> Self {
        self.write_success_file = write_success_file;
        self
    }

    pub fn write_success_file(&self) -> bool {
        self.write_success_file
    }

    /// Sets external catalog table and partition commit configuration.
    pub fn with_catalog_commit(mut self, catalog_commit: Option<CatalogFileCommit>) -> Self {
        self.catalog_commit = catalog_commit;
        self
    }

    pub fn catalog_commit(&self) -> Option<&CatalogFileCommit> {
        self.catalog_commit.as_ref()
    }

    pub fn input(&self) -> &Arc<dyn ExecutionPlan> {
        &self.input
    }

    pub fn object_store_url(&self) -> &ObjectStoreUrl {
        &self.object_store_url
    }

    pub fn table_path(&self) -> &Path {
        &self.table_path
    }

    pub fn write_id(&self) -> &Uuid {
        &self.write_id
    }

    fn write_commit(&self, context: &TaskContext) -> Result<WriteCommit> {
        let publisher = Publisher::try_new(context, &self.object_store_url)?;
        let cache_invalidation = ListingCacheInvalidation::new(
            context,
            self.object_store_url.clone(),
            self.table_path.clone(),
        );
        Ok(WriteCommit {
            publisher,
            table_path: self.table_path.clone(),
            write_id: self.write_id,
            overwrite: self.overwrite.clone(),
            write_success_file: self.write_success_file,
            local_fs_root: self.object_store_url.as_str() == "file:///",
            cache_invalidation,
            runtime: context.runtime_handle(),
        })
    }
}

/// The output of the commit of a write, which is the same as the output
/// schema of the DataFusion data sink.
pub fn count_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![Field::new(
        "count",
        DataType::UInt64,
        false,
    )]))
}

/// The output of the commit of a write.
fn count_batch(count: u64) -> Result<RecordBatch> {
    let count: ArrayRef = Arc::new(UInt64Array::from(vec![count]));
    Ok(RecordBatch::try_new(count_schema(), vec![count])?)
}

impl DisplayAs for FileWriteCommitExec {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut Formatter) -> std::fmt::Result {
        write!(f, "{}: path={}", self.name(), self.table_path)?;
        match &self.overwrite {
            FileWriteOverwriteMode::None => {}
            FileWriteOverwriteMode::Full => write!(f, ", overwrite")?,
            FileWriteOverwriteMode::Static { prefix, .. } => {
                write!(f, ", overwrite_static={prefix}")?;
            }
            FileWriteOverwriteMode::Dynamic(_) => write!(f, ", overwrite_dynamic")?,
        }
        Ok(())
    }
}

impl ExecutionPlan for FileWriteCommitExec {
    fn name(&self) -> &'static str {
        Self::static_name()
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.properties
    }

    fn required_input_distribution(&self) -> Vec<Distribution> {
        vec![Distribution::SinglePartition]
    }

    fn benefits_from_input_partitioning(&self) -> Vec<bool> {
        vec![false]
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![&self.input]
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
        let [input] = children.as_slice() else {
            return internal_err!("{} must have exactly one child", self.name());
        };
        Ok(Arc::new(
            Self::new(
                Arc::clone(input),
                self.object_store_url.clone(),
                self.table_path.clone(),
                self.write_id,
            )
            .with_overwrite_mode(self.overwrite.clone())
            .with_success_file(self.write_success_file)
            .with_catalog_commit(self.catalog_commit.clone()),
        ))
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        if partition != 0 {
            return exec_err!(
                "{} expects only partition 0 but got {}",
                self.name(),
                partition
            );
        }
        let commit = self.write_commit(&context)?;
        let table_store_url = self.object_store_url.clone();
        let catalog_commit = self.catalog_commit.clone();
        let gate = WriteCommitGates::for_write(&context, &commit.write_id);
        let (input_context, in_process) = InProcessStagedFiles::attach(&context, commit.write_id);
        let input_context = task_context_with_extension(&input_context, Arc::new(EagerShuffleRead));
        let input = self.input.execute(0, input_context)?;
        let schema = self.schema();
        let output = stream::once(async move {
            // Declare `guard` before `input` so `input` drops first on cancellation
            // or error, stopping any in-process writer tasks before `guard` aborts
            // already-received staged files.
            let mut guard = CommitAbandonGuard::new(commit.clone(), in_process, gate.clone());
            let mut input = input;
            let mut outputs = WriterOutputs::default();
            let mut read_error = None;
            while let Some(item) = input.next().await {
                match item {
                    Ok(batch) => {
                        if let Err(e) =
                            outputs.add_batch(&commit.table_path, &batch, &mut guard.files)
                        {
                            read_error = Some(e);
                            break;
                        }
                    }
                    Err(e) => {
                        read_error = Some(e);
                        break;
                    }
                }
            }
            drop(input);
            let (count, any_retried) = match read_error.map_or_else(|| outputs.finish(), Err) {
                Ok(res) => res,
                Err(e) => {
                    commit.remove(guard.take_abandoned()).await;
                    return Err(e);
                }
            };
            // Prepare catalog commit while `guard` is still armed and before entering the
            // publish gate so cancellation or transient errors preserve retry and cleanup safety.
            let prepared = if let Some(config) = catalog_commit {
                let rel_files = match guard
                    .files
                    .iter()
                    .map(|file| {
                        relative_location(&commit.table_path, &file.location).map(str::to_string)
                    })
                    .collect::<Result<Vec<_>>>()
                {
                    Ok(rel_files) => rel_files,
                    Err(e) => {
                        commit.remove(guard.take_abandoned()).await;
                        return Err(e);
                    }
                };
                match prepare_catalog_commit(
                    &context,
                    &config,
                    &table_store_url,
                    &commit.table_path,
                    &commit.overwrite,
                    &rel_files,
                    Some(SUCCESS_FILE_NAME),
                    matches!(commit.publisher, Publisher::Multipart { .. }),
                )
                .await
                {
                    Ok(prepared) => Some(prepared),
                    Err(e) => {
                        commit.remove(guard.take_abandoned()).await;
                        return Err(e);
                    }
                }
            } else {
                None
            };
            if let Some(gate) = &gate
                && let Err(e) = gate.begin_publish()
            {
                commit.remove(guard.take_abandoned()).await;
                return Err(e);
            }
            let files = guard.disarm();
            if let Some(prepared) = prepared {
                commit
                    .commit_files_with_catalog(
                        context,
                        table_store_url,
                        files,
                        any_retried,
                        prepared,
                    )
                    .await?;
            } else {
                commit.commit_files(files, any_retried).await?;
            }
            count_batch(count)
        });
        Ok(Box::pin(RecordBatchStreamAdapter::new(schema, output)))
    }
}

#[cfg(test)]
mod tests {
    use bytes::Bytes;
    use datafusion::arrow::array::StringArray;
    use datafusion::datasource::listing::ListingTableUrl;
    use datafusion::execution::cache::cache_manager::{
        CacheManagerConfig, CachedFileList, ListFilesCache,
    };
    use datafusion::execution::cache::{Cache, TableScopedPath};
    use datafusion::execution::runtime_env::RuntimeEnvBuilder;
    use datafusion::prelude::SessionConfig;
    use futures::stream::BoxStream;
    use object_store::multipart::MultipartStore;
    use sail_cache::file_listing_cache::MokaFileListingCache;
    use sail_cache::scope::listing_table_ref;
    use sail_common_datafusion::error::{
        CommonErrorCause, PythonErrorCause, PythonErrorCauseExtractor,
    };
    use sail_common_datafusion::session::multipart::MultipartStoreProvider;

    use super::*;
    use crate::listing::staging::Publish;
    use crate::listing::testing::{FaultStore, Mode};

    const WRITE_ID: Uuid = Uuid::from_u128(1);
    const OTHER_WRITE_ID: Uuid = Uuid::from_u128(2);

    struct NoPythonError;

    impl PythonErrorCauseExtractor for NoPythonError {
        fn extract(_: &(dyn std::error::Error + 'static)) -> Option<PythonErrorCause> {
            None
        }
    }

    struct TestWrite {
        store: Arc<FaultStore>,
        mode: Mode,
        publisher: Publisher,
        /// Whether the commit writes the `_SUCCESS` file.
        success_file: bool,
    }

    impl TestWrite {
        fn new(mode: Mode) -> Self {
            let store = FaultStore::new();
            let publisher = store.publisher(mode);
            Self {
                store,
                mode,
                publisher,
                success_file: true,
            }
        }

        /// Stages a file of four bytes and ten rows as a writer task does.
        async fn stage(&self, path: &str) -> Result<StagedFile> {
            self.stage_with(path, "data", &self.publisher, &WRITE_ID)
                .await
        }

        async fn stage_with(
            &self,
            path: &str,
            data: &'static str,
            publisher: &Publisher,
            write_id: &Uuid,
        ) -> Result<StagedFile> {
            let location = Path::from(path);
            // The file has two parts.
            let mut upload =
                publisher.upload(&Path::from("table"), write_id, location.clone(), 2, 4);
            upload.put(Bytes::from_static(data.as_bytes())).await?;
            let publish = upload.finish().await?;
            Ok(StagedFile {
                location,
                size: data.len() as u64,
                num_rows: 10,
                publish,
            })
        }

        /// Creates an object that is in the table directory before the write.
        async fn put(&self, path: &str) -> Result<()> {
            let store = self.store.inner();
            store.put(&Path::from(path), "old".into()).await?;
            Ok(())
        }

        async fn read(&self, path: &str) -> Result<Bytes> {
            let store = self.store.inner();
            Ok(store.get(&Path::from(path)).await?.bytes().await?)
        }

        fn write_commit(&self, overwrite: bool) -> WriteCommit {
            WriteCommit {
                publisher: self.publisher.clone(),
                table_path: Path::from("table"),
                write_id: WRITE_ID,
                overwrite: if overwrite {
                    FileWriteOverwriteMode::Full
                } else {
                    FileWriteOverwriteMode::None
                },
                write_success_file: self.success_file,
                local_fs_root: false,
                cache_invalidation: None,
                runtime: RuntimeHandle::current(),
            }
        }

        fn commit_future(
            &self,
            files: Vec<StagedFile>,
            overwrite: bool,
        ) -> BoxFuture<'static, Result<()>> {
            self.store.clear_requests();
            let commit = self.write_commit(overwrite);
            async move { commit.commit_files(files, false).await }.boxed()
        }

        async fn commit(&self, files: Vec<StagedFile>) -> Result<()> {
            self.commit_future(files, false).await
        }

        async fn overwrite(&self, files: Vec<StagedFile>) -> Result<()> {
            self.commit_future(files, true).await
        }

        async fn remove(&self, files: Vec<StagedFile>) {
            self.store.clear_requests();
            self.write_commit(false).remove(files).await
        }

        /// A task context with the object store of the write, which has
        /// the multipart upload interface of the object store if the files
        /// are published with multipart uploads.
        fn context(&self) -> Result<Arc<TaskContext>> {
            let mut config = SessionConfig::new();
            if self.mode == Mode::Multipart {
                let store = Arc::clone(&self.store);
                config = config.with_extension(Arc::new(MultipartStoreProvider::new(move |_| {
                    Ok(Some(Arc::clone(&store) as Arc<dyn MultipartStore>))
                })));
            }
            let context = TaskContext::default().with_session_config(config);
            context.runtime_env().register_object_store(
                ObjectStoreUrl::parse("memory://")?.as_ref(),
                Arc::clone(&self.store) as Arc<dyn ObjectStore>,
            );
            Ok(Arc::new(context))
        }

        /// The requests of the commit, with the requests that publish files
        /// in the order of their locations. These requests are concurrent.
        fn requests(&self) -> Vec<String> {
            let mut requests = self.store.requests();
            let publish = format!("{} ", self.mode.publish_request());
            let mut published: Vec<_> = requests
                .iter()
                .filter(|x| x.starts_with(&publish))
                .cloned()
                .collect();
            published.sort();
            let mut published = published.into_iter();
            for request in requests.iter_mut() {
                if request.starts_with(&publish)
                    && let Some(next) = published.next()
                {
                    *request = next;
                }
            }
            requests
        }

        /// The request that publishes the file at the path.
        fn publish_request(&self, path: &str) -> String {
            match self.mode {
                Mode::Rename => format!("RENAME table/_staged-* {path}"),
                Mode::Multipart => format!("COMPLETE {path}"),
            }
        }

        /// The request that removes the staged file for the path.
        fn abort_request(&self, path: &str) -> String {
            match self.mode {
                Mode::Rename => "DELETE table/_staged-*".to_string(),
                Mode::Multipart => format!("ABORT {path}"),
            }
        }

        /// The objects that the staged files occupy before they are published.
        fn staged_objects(&self, files: usize) -> Vec<&'static str> {
            match self.mode {
                Mode::Rename => vec!["table/_staged-*"; files],
                Mode::Multipart => vec![],
            }
        }

        /// The number of uploads that the staged files keep open.
        fn staged_uploads(&self, files: usize) -> usize {
            match self.mode {
                Mode::Rename => 0,
                Mode::Multipart => files,
            }
        }
    }

    fn is_state_unknown(error: &DataFusionError) -> bool {
        matches!(error, DataFusionError::External(e) if e.is::<CommitStateUnknownError>())
    }

    #[test]
    fn test_writer_output_batches_round_trip_and_validation() -> Result<()> {
        let table = Path::from("table");
        let files = [
            StagedFile {
                location: Path::from("table/a.parquet"),
                size: 3,
                num_rows: 4,
                publish: Publish::Rename(Uuid::from_u128(9)),
            },
            StagedFile {
                location: Path::from("table/p=1/b c%.parquet"),
                size: 5,
                num_rows: 6,
                publish: Publish::Multipart {
                    upload_id: "upload".to_string(),
                    parts: vec!["x".to_string(), String::new(), "z".to_string()],
                },
            },
            StagedFile {
                location: Path::from("table/c.parquet"),
                size: 0,
                num_rows: 0,
                publish: Publish::Multipart {
                    upload_id: String::new(),
                    parts: vec![],
                },
            },
        ];

        // Interleaved multi-batch output across 3 partitions (including an empty partition
        // and a retried partition split across two batches).
        let slots: Vec<Option<StagedFile>> = files.iter().cloned().map(Some).collect();
        let p0_b0 = writer_files_batch(&table, 0, 3, 2, false, &slots[..1])?;
        let p1_empty = writer_empty_batch(1, 3, false)?;
        let p2_only = writer_files_batch(&table, 2, 3, 1, true, &slots[2..3])?;
        let p0_b1 = writer_files_batch(&table, 0, 3, 2, false, &slots[1..2])?;

        let mut outputs = WriterOutputs::default();
        let mut decoded = Vec::new();
        for batch in [&p0_b0, &p1_empty, &p2_only, &p0_b1] {
            outputs.add_batch(&table, batch, &mut decoded)?;
        }
        assert_eq!(outputs.finish()?, (10, true));
        assert_eq!(
            decoded,
            vec![files[0].clone(), files[2].clone(), files[1].clone()]
        );

        // Root table directory (empty `table_path`) round-trips cleanly.
        let root = Path::default();
        let root_file = StagedFile {
            location: Path::from("p=1/b c%.parquet"),
            size: 7,
            num_rows: 8,
            publish: Publish::Rename(Uuid::from_u128(11)),
        };
        let root_batch = writer_files_batch(&root, 0, 1, 1, false, &[Some(root_file.clone())])?;
        let mut root_outputs = WriterOutputs::default();
        let mut root_decoded = Vec::new();
        root_outputs.add_batch(&root, &root_batch, &mut root_decoded)?;
        assert_eq!(root_outputs.finish()?, (8, false));
        assert_eq!(root_decoded, vec![root_file]);

        // Outside-table path is rejected by `writer_files_batch`.
        let outside = StagedFile {
            location: Path::from("other/a.parquet"),
            size: 1,
            num_rows: 1,
            publish: Publish::Rename(Uuid::from_u128(1)),
        };
        assert!(writer_files_batch(&table, 0, 1, 1, false, &[Some(outside)]).is_err());

        // Wrong column count is rejected.
        let wrong_cols =
            RecordBatch::try_new(count_schema(), vec![Arc::new(UInt64Array::from(vec![1]))])?;
        assert!(
            WriterOutputs::default()
                .add_batch(&table, &wrong_cols, &mut Vec::new())
                .is_err()
        );

        // Valid files in a batch that also contains an invalid row are still appended to `staged`
        // so the caller's `CommitAbandonGuard` can clean them up.
        let mut bad_cols = writer_files_batch(
            &table,
            0,
            1,
            2,
            false,
            &[Some(files[0].clone()), Some(files[1].clone())],
        )?
        .columns()
        .to_vec();
        bad_cols[4] = Arc::new(StringArray::from(vec![
            Some("a.parquet"),
            Some("/bad.parquet"),
        ]));
        let mixed_batch = RecordBatch::try_new(writer_output_schema(), bad_cols)?;
        let mut mixed_staged = Vec::new();
        assert!(
            WriterOutputs::default()
                .add_batch(&table, &mixed_batch, &mut mixed_staged)
                .is_err()
        );
        assert_eq!(mixed_staged, vec![files[0].clone()]);

        // Disagreed task counts and duplicate locations are rejected while retaining decoded files.
        let mut dup_outputs = WriterOutputs::default();
        let mut dup_staged = Vec::new();
        let b_first = writer_files_batch(&table, 0, 2, 1, false, &[Some(files[0].clone())])?;
        let b_dup = writer_files_batch(&table, 1, 2, 1, false, &[Some(files[0].clone())])?;
        dup_outputs.add_batch(&table, &b_first, &mut dup_staged)?;
        assert!(
            dup_outputs
                .add_batch(&table, &b_dup, &mut dup_staged)
                .is_err()
        );
        assert_eq!(dup_staged.len(), 2);

        Ok(())
    }

    #[tokio::test]
    async fn test_commit_publishes_the_staged_files() -> Result<()> {
        for mode in Mode::ALL {
            let write = TestWrite::new(mode);
            write.put("table/_SUCCESS").await?;
            write.put("table/old.parquet").await?;
            let a = write.stage("table/a.parquet").await?;
            let b = write.stage("table/p=1/b.parquet").await?;
            let c = write.stage("table/c.parquet").await?;

            // Nothing of the write is visible before the commit.
            let mut expected = vec!["table/_SUCCESS"];
            expected.extend(write.staged_objects(3));
            expected.push("table/old.parquet");
            assert_eq!(write.store.objects().await?, expected, "{mode:?}");

            write.commit(vec![b, a, c]).await?;
            // Each file takes one request, and the directory is not listed.
            assert_eq!(
                write.requests(),
                vec![
                    write.publish_request("table/a.parquet"),
                    write.publish_request("table/c.parquet"),
                    write.publish_request("table/p=1/b.parquet"),
                    "PUT table/_SUCCESS 0".to_string(),
                ],
                "{mode:?}"
            );
            assert_eq!(
                write.store.objects().await?,
                vec![
                    "table/_SUCCESS",
                    "table/a.parquet",
                    "table/c.parquet",
                    "table/old.parquet",
                    "table/p=1/b.parquet",
                ],
                "{mode:?}"
            );
            assert_eq!(write.store.open_uploads(), Vec::<String>::new());
            assert_eq!(write.read("table/a.parquet").await?.as_ref(), b"data");
            assert_eq!(write.read("table/_SUCCESS").await?.as_ref(), b"");
        }
        Ok(())
    }

    #[tokio::test]
    async fn test_commit_of_write_without_files() -> Result<()> {
        for mode in Mode::ALL {
            let write = TestWrite::new(mode);
            write.commit(vec![]).await?;
            assert_eq!(write.requests(), vec!["PUT table/_SUCCESS 0"]);
            assert_eq!(write.store.objects().await?, vec!["table/_SUCCESS"]);

            let mut write = TestWrite::new(mode);
            write.success_file = false;
            let a = write.stage("table/a.parquet").await?;
            write.commit(vec![a]).await?;
            assert_eq!(
                write.requests(),
                vec![write.publish_request("table/a.parquet")]
            );
            assert_eq!(write.store.objects().await?, vec!["table/a.parquet"]);

            write.commit(vec![]).await?;
            assert_eq!(write.requests(), Vec::<String>::new());
            assert_eq!(write.store.objects().await?, vec!["table/a.parquet"]);
        }
        Ok(())
    }

    #[tokio::test]
    async fn test_remove_and_aborted_write_cleanup() -> Result<()> {
        for mode in Mode::ALL {
            let write = TestWrite::new(mode);
            write.put("table/_SUCCESS").await?;
            write.put("table/old.parquet").await?;
            let a = write.stage("table/a.parquet").await?;
            let b = write.stage("table/b.parquet").await?;
            write.remove(vec![a, b]).await;
            let mut requests = write.requests();
            requests.sort();
            assert_eq!(
                requests,
                vec![
                    write.abort_request("table/a.parquet"),
                    write.abort_request("table/b.parquet"),
                ],
                "{mode:?}"
            );
            assert_eq!(
                write.store.objects().await?,
                vec!["table/_SUCCESS", "table/old.parquet"]
            );
            assert_eq!(write.store.open_uploads(), Vec::<String>::new());

            // Removing already-published files never deletes published locations.
            let write = TestWrite::new(mode);
            let a = write.stage("table/a.parquet").await?;
            let b = write.stage("table/b.parquet").await?;
            write.commit(vec![a.clone(), b.clone()]).await?;
            let committed = vec!["table/_SUCCESS", "table/a.parquet", "table/b.parquet"];
            write.remove(vec![a, b]).await;
            assert_eq!(write.store.objects().await?, committed, "{mode:?}");
            let requests = write.store.requests();
            for path in ["table/a.parquet", "table/b.parquet"] {
                assert!(
                    !requests.contains(&format!("DELETE {path}")),
                    "{requests:?}"
                );
            }
            assert_eq!(write.store.open_uploads(), Vec::<String>::new());
        }

        // `AbortedWriteCleanup` registers gates for both `Rename` and `Multipart` stores,
        // sweeps only own `write_id` `_staged-*` objects on `Rename` stores, and coordinates
        // atomically with `WriteCommitGates`.
        for mode in Mode::ALL {
            let write = TestWrite::new(mode);
            write.put("table/_SUCCESS").await?;
            write.put("table/old.parquet").await?;
            let other = [
                format!("table/_staged-{OTHER_WRITE_ID}-{OTHER_WRITE_ID}"),
                format!("table/._staged-{OTHER_WRITE_ID}-{OTHER_WRITE_ID}.tmp"),
            ];
            for path in &other {
                write.put(path).await?;
            }
            let other_write = write
                .stage_with("table/x.parquet", "data", &write.publisher, &OTHER_WRITE_ID)
                .await?;
            write.stage("table/b.parquet").await?;
            write
                .put(&format!("table/._staged-{WRITE_ID}-{WRITE_ID}.tmp"))
                .await?;

            let input = TestInput::new(vec![], End::Ends);
            let exec = commit_exec(&input, false)?;
            let base_ctx = write.context()?;
            let (gated_ctx, cleanups) =
                AbortedWriteCleanup::from_writes([(&exec, false)], &base_ctx)?;
            assert_eq!(cleanups.len(), 1);
            match mode {
                Mode::Multipart => {
                    // Without deferred multipart uploads, `mark_aborted()` transitions the
                    // gate to `Aborted` (blocking late publish) and reports no sweep work.
                    assert!(!cleanups[0].mark_aborted());
                    assert!(!cleanups[0].needs_late_sweep());
                    cleanups[0].run().await;
                    assert!(!cleanups[0].needs_late_sweep());
                    let gate = WriteCommitGates::for_write(&gated_ctx, &WRITE_ID)
                        .ok_or_else(|| internal_datafusion_err!("missing write commit gate"))?;
                    assert!(matches!(
                        gate.begin_publish(),
                        Err(e) if e.to_string().contains("the write is canceled")
                    ));
                }
                Mode::Rename => {
                    assert!(cleanups[0].mark_aborted());
                    assert!(!cleanups[0].needs_late_sweep());
                    cleanups[0].run().await;
                    assert!(cleanups[0].needs_late_sweep());
                    // Idempotent re-sweep on late task status also succeeds cleanly.
                    cleanups[0].run().await;
                    write
                        .publisher
                        .publish(&Path::from("table"), &OTHER_WRITE_ID, &other_write)
                        .await?;
                    assert_eq!(
                        write.store.objects().await?,
                        vec![
                            "table/._staged-*.tmp",
                            "table/_SUCCESS",
                            "table/_staged-*",
                            "table/old.parquet",
                            "table/x.parquet",
                        ]
                    );
                }
            }
        }

        // Gate check 1: once `begin_publish` wins, `AbortedWriteCleanup::run()` is a no-op
        // on both `Rename` and `Multipart` stores.
        for mode in Mode::ALL {
            let write = TestWrite::new(mode);
            let staged = write.stage("table/a.parquet").await?;
            let input = TestInput::new(vec![vec![staged]], End::Ends);
            let exec = commit_exec(&input, false)?;
            let (gated_ctx, cleanups) =
                AbortedWriteCleanup::from_writes([(&exec, false)], &write.context()?)?;
            let gate = WriteCommitGates::for_write(&gated_ctx, &WRITE_ID)
                .ok_or_else(|| internal_datafusion_err!("missing write commit gate"))?;
            gate.begin_publish()?;
            assert!(!cleanups[0].mark_aborted());
            cleanups[0].run().await;
            assert!(!cleanups[0].needs_late_sweep());
            assert_eq!(write.store.objects().await?, write.staged_objects(1));
            assert_eq!(write.store.open_uploads().len(), write.staged_uploads(1));
        }

        // Gate check 2: once `AbortedWriteCleanup::run()` wins, `begin_publish` rejects publication
        // and `FileWriteCommitExec` removes received staged files without publishing.
        for mode in Mode::ALL {
            let write = TestWrite::new(mode);
            let staged = write.stage("table/a.parquet").await?;
            let input = TestInput::new(vec![vec![staged]], End::Ends);
            let exec = commit_exec(&input, false)?;
            let (gated_ctx, cleanups) =
                AbortedWriteCleanup::from_writes([(&exec, false)], &write.context()?)?;
            cleanups[0].run().await;
            let result = count(exec.execute(0, gated_ctx)?).await;
            assert!(matches!(&result, Err(e) if e.to_string().contains("the write is canceled")));
            write.store.wait_for(&[]).await?;
            assert_eq!(write.store.open_uploads(), Vec::<String>::new());
            assert_eq!(write.store.count(mode.publish_request()), 0);
        }

        Ok(())
    }

    #[tokio::test]
    async fn test_canceled_commit_publishes_all_files_once_it_has_started() -> Result<()> {
        for mode in Mode::ALL {
            let write = TestWrite::new(mode);
            write.put("table/old.parquet").await?;
            let a = write.stage("table/a.parquet").await?;
            let b = write.stage("table/b.parquet").await?;
            let gate = write.store.hold(mode.publish_request());
            let mut commit = Box::pin(write.commit_future(vec![a, b], true));
            tokio::select! {
                _ = &mut commit => return internal_err!("the commit must wait"),
                _ = gate.wait_for(2) => {}
            }
            // The commit is canceled while the files are being published.
            drop(commit);
            gate.open();
            write
                .store
                .wait_for(&["table/_SUCCESS", "table/a.parquet", "table/b.parquet"])
                .await?;
        }
        Ok(())
    }

    /// A request that is sent again after its response was lost fails,
    /// since the file is published already.
    #[tokio::test]
    async fn test_publish_accepts_a_file_that_is_published() -> Result<()> {
        for mode in Mode::ALL {
            let write = TestWrite::new(mode);
            let a = write.stage("table/a.parquet").await?;
            let b = write.stage("table/b.parquet").await?;
            write.store.lose_response(mode.publish_request(), 0);
            write.commit(vec![a.clone(), b]).await?;
            assert_eq!(write.store.count(mode.publish_request()), 2);
            assert_eq!(write.store.count("HEAD"), 1);
            assert_eq!(
                write.store.objects().await?,
                vec!["table/_SUCCESS", "table/a.parquet", "table/b.parquet"]
            );

            // The file is published again.
            let table = Path::from("table");
            write.publisher.publish(&table, &WRITE_ID, &a).await?;
            assert_eq!(write.store.count(mode.publish_request()), 3);
            assert_eq!(write.store.count("HEAD"), 2);
            assert_eq!(write.read("table/a.parquet").await?.as_ref(), b"data");

            // An object of another size at the location is not the file.
            let mut other = a.clone();
            other.size += 1;
            assert!(
                write
                    .publisher
                    .publish(&table, &WRITE_ID, &other)
                    .await
                    .is_err()
            );
        }
        Ok(())
    }

    #[tokio::test]
    async fn test_commit_undoes_a_publication_that_fails() -> Result<()> {
        for mode in Mode::ALL {
            for overwrite in [false, true] {
                let write = TestWrite::new(mode);
                let old = [
                    "table/_SUCCESS",
                    "table/old.parquet",
                    "table/p=1/old.parquet",
                ];
                for path in old {
                    write.put(path).await?;
                }
                let a = write.stage("table/a.parquet").await?;
                let b = write.stage("table/b.parquet").await?;
                let c = write.stage("table/c.parquet").await?;
                write.store.fail_at(mode.publish_request(), "b.parquet");
                let result = write.commit_future(vec![a, b, c], overwrite).await;
                let error = match result {
                    Err(e) => e,
                    Ok(()) => return internal_err!("the commit must fail"),
                };
                assert!(!is_state_unknown(&error), "{error}");
                assert!(!CommonErrorCause::new::<NoPythonError>(&error).is_retryable());
                let message = error.to_string();
                assert!(message.contains("as it was before the write"), "{message}");
                assert!(message.contains("failure"), "{message}");
                // The files that were published are deleted, and the staged
                // file is removed.
                let requests = write.requests();
                assert_eq!(write.store.count(mode.publish_request()), 3);
                for request in [
                    write.abort_request("table/b.parquet"),
                    "DELETE table/a.parquet".to_string(),
                    "DELETE table/c.parquet".to_string(),
                ] {
                    assert!(requests.contains(&request), "{request} {requests:?}");
                }
                assert!(
                    !requests.contains(&"DELETE table/b.parquet".to_string()),
                    "{requests:?}"
                );
                assert_eq!(
                    requests.contains(&"PUT table/_SUCCESS 0".to_string()),
                    overwrite
                );
                assert_eq!(write.store.objects().await?, old, "{mode:?} {overwrite}");
                assert_eq!(write.store.open_uploads(), Vec::<String>::new());
            }
        }
        Ok(())
    }

    #[tokio::test]
    async fn test_commit_undo_does_not_delete_unpublished_locations() -> Result<()> {
        /// Multipart wrapper whose `abort_multipart` returns `Ok(())` even after
        /// `complete_multipart` has already committed the upload (as on Azure Blob
        /// Storage and idempotent S3 `204 No Content`).
        #[derive(Debug)]
        struct OkAbortMultipart(Arc<FaultStore>);

        #[async_trait::async_trait]
        impl MultipartStore for OkAbortMultipart {
            async fn create_multipart(
                &self,
                path: &Path,
            ) -> object_store::Result<object_store::MultipartId> {
                self.0.create_multipart(path).await
            }

            async fn put_part(
                &self,
                path: &Path,
                id: &object_store::MultipartId,
                part_idx: usize,
                data: PutPayload,
            ) -> object_store::Result<object_store::multipart::PartId> {
                self.0.put_part(path, id, part_idx, data).await
            }

            async fn complete_multipart(
                &self,
                path: &Path,
                id: &object_store::MultipartId,
                parts: Vec<object_store::multipart::PartId>,
            ) -> object_store::Result<object_store::PutResult> {
                self.0.complete_multipart(path, id, parts).await
            }

            async fn abort_multipart(
                &self,
                path: &Path,
                id: &object_store::MultipartId,
            ) -> object_store::Result<()> {
                let _ = self.0.abort_multipart(path, id).await;
                Ok(())
            }
        }

        // 1. Zero files published (`p=2` denies publish, `HEAD`, and `DELETE`, plus `ABORT`).
        for mode in Mode::ALL {
            for overwrite in [false, true] {
                for abort_denied in [false, true] {
                    if abort_denied && mode != Mode::Multipart {
                        continue;
                    }
                    let write = TestWrite::new(mode);
                    let old = ["table/_SUCCESS", "table/old.parquet"];
                    for path in old {
                        write.put(path).await?;
                    }
                    let a = write.stage("table/p=2/a.parquet").await?;
                    write.store.fail_at(mode.publish_request(), "p=2/");
                    write.store.fail_at("HEAD", "p=2/");
                    write.store.fail_at("DELETE", "p=2/");
                    if abort_denied {
                        write.store.fail_at("ABORT", "p=2/");
                    }
                    let err = match write.commit_future(vec![a], overwrite).await {
                        Err(e) => e,
                        Ok(()) => return internal_err!("the commit must fail"),
                    };
                    assert!(!is_state_unknown(&err), "{mode:?} {overwrite}: {err}");
                    assert!(err.to_string().contains("as it was before the write"));
                    let requests = write.requests();
                    assert!(
                        !requests.contains(&"DELETE table/p=2/a.parquet".to_string()),
                        "{requests:?}"
                    );
                    assert_eq!(write.store.count("HEAD"), 2, "{mode:?} {requests:?}");
                    if !overwrite && mode == Mode::Multipart {
                        assert_eq!(write.store.count("DELETE"), 0, "{requests:?}");
                    }
                    assert_eq!(write.store.objects().await?, old, "{mode:?} {overwrite}");
                    assert_eq!(
                        write.store.open_uploads().len(),
                        usize::from(abort_denied),
                        "{mode:?} {overwrite} {abort_denied}"
                    );
                }
            }
        }

        // 2. Partial publish (`p=1` published, `p=2` fails publish and denies `DELETE`,
        //    plus a moved-aside blocker `table/p=1` on `(Mode::Rename, overwrite = true)`).
        for mode in Mode::ALL {
            for overwrite in [false, true] {
                let write = TestWrite::new(mode);
                let has_blocker = mode == Mode::Rename && overwrite;
                let expected = if has_blocker {
                    ["table/_SUCCESS", "table/old.parquet", "table/p=1"]
                } else {
                    [
                        "table/_SUCCESS",
                        "table/old.parquet",
                        "table/p=0/old.parquet",
                    ]
                };
                for path in expected {
                    write.put(path).await?;
                }
                let a = write.stage("table/p=1/a.parquet").await?;
                let b = write.stage("table/p=2/b.parquet").await?;
                write.store.fail_at(mode.publish_request(), "p=2/");
                write.store.fail_at("DELETE", "p=2/");
                let err = match write.commit_future(vec![a, b], overwrite).await {
                    Err(e) => e,
                    Ok(()) => return internal_err!("the commit must fail"),
                };
                assert!(!is_state_unknown(&err), "{mode:?} {overwrite}: {err}");
                let requests = write.requests();
                assert!(
                    requests.contains(&"DELETE table/p=1/a.parquet".to_string()),
                    "{requests:?}"
                );
                assert!(
                    !requests.contains(&"DELETE table/p=2/b.parquet".to_string()),
                    "{requests:?}"
                );
                if !overwrite {
                    assert!(!requests.contains(&"DELETE table/_SUCCESS".to_string()));
                    assert!(!requests.contains(&"PUT table/_SUCCESS 0".to_string()));
                }
                assert_eq!(
                    write.store.objects().await?,
                    expected,
                    "{mode:?} {overwrite}"
                );
                assert_eq!(write.store.open_uploads(), Vec::<String>::new());
            }
        }

        // 3. Late-completing publish across `Mode::ALL` (unmodified `FaultStore` where
        //    `InMemory::abort_multipart` returns `Error::Generic`, `ABORT` fault `403`,
        //    and Azure/S3-204 `Ok(())` on `abort_multipart`).
        for mode in Mode::ALL {
            for overwrite in [false, true] {
                for abort_denied in [false, true] {
                    if abort_denied && mode != Mode::Multipart {
                        continue;
                    }
                    let write = TestWrite::new(mode);
                    let old = ["table/_SUCCESS", "table/old.parquet"];
                    for path in old {
                        write.put(path).await?;
                    }
                    let a = write.stage("table/a.parquet").await?;
                    write.store.lose_response(mode.publish_request(), 0);
                    write.store.fail("HEAD", 0);
                    if abort_denied {
                        write.store.fail_at("ABORT", "a.parquet");
                    }
                    let err = match write.commit_future(vec![a], overwrite).await {
                        Err(e) => e,
                        Ok(()) => return internal_err!("the commit must fail"),
                    };
                    assert!(!is_state_unknown(&err), "{mode:?} {overwrite}: {err}");
                    let requests = write.requests();
                    assert_eq!(write.store.count("HEAD"), 2, "{requests:?}");
                    assert!(requests.contains(&write.abort_request("table/a.parquet")));
                    assert!(requests.contains(&"DELETE table/a.parquet".to_string()));
                    assert_eq!(write.store.objects().await?, old, "{mode:?} {overwrite}");
                    assert_eq!(write.store.open_uploads(), Vec::<String>::new());
                }

                // Azure / idempotent S3 `204`: `abort_multipart` returns `Ok(())` even
                // after `complete_multipart` has materialized `table/a.parquet`.
                if mode == Mode::Multipart {
                    let mut write = TestWrite::new(Mode::Multipart);
                    write.publisher = Publisher::Multipart {
                        store: Arc::clone(&write.store) as Arc<dyn ObjectStore>,
                        multipart: Arc::new(OkAbortMultipart(Arc::clone(&write.store))),
                        runtime: RuntimeHandle::try_current().ok(),
                    };
                    let old = ["table/_SUCCESS", "table/old.parquet"];
                    for path in old {
                        write.put(path).await?;
                    }
                    let a = write.stage("table/a.parquet").await?;
                    write.store.lose_response("COMPLETE", 0);
                    write.store.fail("HEAD", 0);
                    let err = match write.commit_future(vec![a], overwrite).await {
                        Err(e) => e,
                        Ok(()) => return internal_err!("the commit must fail"),
                    };
                    assert!(!is_state_unknown(&err), "{overwrite}: {err}");
                    assert!(
                        write
                            .requests()
                            .contains(&"DELETE table/a.parquet".to_string())
                    );
                    assert_eq!(write.store.objects().await?, old, "{overwrite}");
                }

                // When deleting that late-completed object fails, `_SUCCESS` is not
                // restored/kept and `CommitStateUnknownError` is reported.
                let write = TestWrite::new(mode);
                let old = ["table/_SUCCESS", "table/old.parquet"];
                for path in old {
                    write.put(path).await?;
                }
                let a = write.stage("table/a.parquet").await?;
                write.store.lose_response(mode.publish_request(), 0);
                write.store.fail("HEAD", 0);
                write.store.fail_at("DELETE", "a.parquet");
                let err = match write.commit_future(vec![a], overwrite).await {
                    Err(e) => e,
                    Ok(()) => return internal_err!("the commit must fail"),
                };
                assert!(is_state_unknown(&err), "{mode:?} {overwrite}: {err}");
                assert!(
                    !write
                        .requests()
                        .contains(&"PUT table/_SUCCESS 0".to_string())
                );
                assert_eq!(
                    write.store.objects().await?,
                    vec!["table/a.parquet", "table/old.parquet"],
                    "{mode:?} {overwrite}"
                );

                // A staged file that was already aborted (`NotFound` / `UploadNotFound`
                // on abort and `NotFound` on `HEAD`) is not promoted to `delete_files`.
                let write = TestWrite::new(mode);
                for path in old {
                    write.put(path).await?;
                }
                let a = write.stage("table/a.parquet").await?;
                write
                    .publisher
                    .abort(&Path::from("table"), &WRITE_ID, &a)
                    .await;
                write.store.fail_at("DELETE", "a.parquet");
                let err = match write.commit_future(vec![a], overwrite).await {
                    Err(e) => e,
                    Ok(()) => return internal_err!("the commit must fail"),
                };
                assert!(!is_state_unknown(&err), "{mode:?} {overwrite}: {err}");
                assert!(
                    !write
                        .requests()
                        .contains(&"DELETE table/a.parquet".to_string())
                );
                assert_eq!(write.store.objects().await?, old, "{mode:?} {overwrite}");
            }
        }

        // 4. Real `LocalFileSystem` inaccessible partition directory (`chmod 0000` / `0444`).
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;

            struct RestoreMode(std::path::PathBuf);
            impl Drop for RestoreMode {
                fn drop(&mut self) {
                    let _ =
                        std::fs::set_permissions(&self.0, std::fs::Permissions::from_mode(0o755));
                }
            }

            let dir = tempfile::tempdir()?;
            let store: Arc<dyn ObjectStore> = Arc::new(object_store::local::LocalFileSystem::new());
            let publisher = Publisher::Rename {
                store: Arc::clone(&store),
            };
            let table = Path::from_filesystem_path(dir.path())
                .map_err(|e| internal_datafusion_err!("invalid directory path: {e}"))?;
            store
                .put(
                    &resolve_location(&table, "_SUCCESS")?,
                    PutPayload::default(),
                )
                .await?;
            store
                .put(&resolve_location(&table, "p=0/old.parquet")?, "old".into())
                .await?;

            let p2_fs = dir.path().join("p=2");
            std::fs::create_dir_all(&p2_fs)?;
            let _guard = RestoreMode(p2_fs.clone());
            std::fs::set_permissions(&p2_fs, std::fs::Permissions::from_mode(0o000))?;

            let perm_enforced = std::fs::metadata(p2_fs.join("probe"))
                .err()
                .is_some_and(|e| e.kind() == std::io::ErrorKind::PermissionDenied);
            if perm_enforced {
                let stage = |rel: &'static str, data: &'static str| {
                    let publisher = publisher.clone();
                    let table = table.clone();
                    async move {
                        let location = resolve_location(&table, rel)?;
                        let mut upload =
                            publisher.upload(&table, &WRITE_ID, location.clone(), 4, 2);
                        upload.put(Bytes::from_static(data.as_bytes())).await?;
                        let publish = upload.finish().await?;
                        Ok::<_, DataFusionError>(StagedFile {
                            location,
                            size: data.len() as u64,
                            num_rows: 1,
                            publish,
                        })
                    }
                };
                let make_commit = |overwrite: bool| WriteCommit {
                    publisher: publisher.clone(),
                    table_path: table.clone(),
                    write_id: WRITE_ID,
                    overwrite: if overwrite {
                        FileWriteOverwriteMode::Full
                    } else {
                        FileWriteOverwriteMode::None
                    },
                    write_success_file: true,
                    local_fs_root: true,
                    cache_invalidation: None,
                    runtime: RuntimeHandle::current(),
                };
                let assert_intact = || {
                    assert!(dir.path().join("_SUCCESS").is_file());
                    assert!(dir.path().join("p=0/old.parquet").is_file());
                    assert!(!dir.path().join("p=1/a.parquet").exists());
                    let root_names: Vec<String> = match std::fs::read_dir(dir.path()) {
                        Ok(entries) => entries
                            .filter_map(|e| e.ok())
                            .map(|e| e.file_name().to_string_lossy().into_owned())
                            .collect(),
                        Err(_) => vec![],
                    };
                    assert!(
                        root_names
                            .iter()
                            .all(|name| !crate::listing::staging::is_staged_name(name)),
                        "{root_names:?}"
                    );
                };

                // Zero files published on `append` (`chmod 0000`).
                let a = stage("p=2/a.parquet", "new-a").await?;
                let err = match make_commit(false).commit_files(vec![a], false).await {
                    Err(e) => e,
                    Ok(()) => return internal_err!("append into 0000 directory must fail"),
                };
                assert!(!is_state_unknown(&err), "{err}");
                assert_intact();

                // Partial publish on `append` (`p=1` published & undone, `p=2` `chmod 0000`).
                let a = stage("p=1/a.parquet", "new-a").await?;
                let b = stage("p=2/b.parquet", "new-b").await?;
                let err = match make_commit(false).commit_files(vec![a, b], false).await {
                    Err(e) => e,
                    Ok(()) => return internal_err!("partial append into 0000 directory must fail"),
                };
                assert!(!is_state_unknown(&err), "{err}");
                assert_intact();

                // Partial publish on `overwrite` (`chmod 0444` allows `list_old_content` on
                // empty `p=2` while denying `rename` and `remove_file` inside `p=2`).
                std::fs::set_permissions(&p2_fs, std::fs::Permissions::from_mode(0o444))?;
                let a = stage("p=1/a.parquet", "new-a").await?;
                let b = stage("p=2/b.parquet", "new-b").await?;
                let err = match make_commit(true).commit_files(vec![a, b], false).await {
                    Err(e) => e,
                    Ok(()) => {
                        return internal_err!("partial overwrite into 0444 directory must fail");
                    }
                };
                assert!(!is_state_unknown(&err), "{err}");
                assert_intact();
            }
        }
        Ok(())
    }

    /// On a local file system, an existing regular file at a partition
    /// directory path (`k=1`) blocks an append cleanly (undoing published
    /// siblings and preserving `k=1` and `_SUCCESS`), and is replaced cleanly
    /// by an overwrite (or restored if publication fails partway through).
    #[tokio::test]
    async fn test_commit_on_local_filesystem_with_regular_file_at_partition_directory() -> Result<()>
    {
        let dir = tempfile::tempdir()?;
        let store: Arc<dyn ObjectStore> = Arc::new(object_store::local::LocalFileSystem::new());
        let publisher = Publisher::Rename {
            store: Arc::clone(&store),
        };
        let table = Path::from_filesystem_path(dir.path())
            .map_err(|e| internal_datafusion_err!("invalid directory path: {e}"))?;
        let success = resolve_location(&table, "_SUCCESS")?;
        let blocker = resolve_location(&table, "k=1")?;
        let existing = resolve_location(&table, "k=0/old.parquet")?;
        store.put(&success, PutPayload::default()).await?;
        store.put(&blocker, "blocker".into()).await?;
        store.put(&existing, "old".into()).await?;

        let stage = |rel: &'static str, data: &'static str| {
            let publisher = publisher.clone();
            let table = table.clone();
            async move {
                let location = resolve_location(&table, rel)?;
                let mut upload = publisher.upload(&table, &WRITE_ID, location.clone(), 4, 2);
                upload.put(Bytes::from_static(data.as_bytes())).await?;
                let publish = upload.finish().await?;
                Ok::<_, DataFusionError>(StagedFile {
                    location,
                    size: data.len() as u64,
                    num_rows: 1,
                    publish,
                })
            }
        };
        let list_rel = || {
            let store = Arc::clone(&store);
            let table = table.clone();
            async move {
                let mut paths: Vec<String> = store
                    .list(Some(&table))
                    .map_ok(|meta| {
                        meta.location
                            .as_ref()
                            .strip_prefix(table.as_ref())
                            .and_then(|s| s.strip_prefix('/'))
                            .unwrap_or(meta.location.as_ref())
                            .to_string()
                    })
                    .try_collect()
                    .await?;
                paths.sort();
                Ok::<_, DataFusionError>(paths)
            }
        };
        let make_commit = |overwrite: bool| WriteCommit {
            publisher: publisher.clone(),
            table_path: table.clone(),
            write_id: WRITE_ID,
            overwrite: if overwrite {
                FileWriteOverwriteMode::Full
            } else {
                FileWriteOverwriteMode::None
            },
            write_success_file: true,
            local_fs_root: true,
            cache_invalidation: None,
            runtime: RuntimeHandle::current(),
        };

        // 1. Append fails cleanly, deletes published siblings, and keeps `k=1` and `_SUCCESS`.
        let a = stage("k=2/a.parquet", "new-a").await?;
        let b = stage("k=1/b.parquet", "new-b").await?;
        let append_err = match make_commit(false).commit_files(vec![a, b], false).await {
            Err(e) => e,
            Ok(()) => return internal_err!("append must fail when k=1 is a regular file"),
        };
        assert!(!is_state_unknown(&append_err), "{append_err}");
        assert!(
            append_err
                .to_string()
                .contains("as it was before the write"),
            "{append_err}"
        );
        assert_eq!(
            list_rel().await?,
            vec!["_SUCCESS", "k=0/old.parquet", "k=1"]
        );
        assert_eq!(
            store.get(&blocker).await?.bytes().await?.as_ref(),
            b"blocker"
        );

        // 2. Overwrite that fails partway through (after `k=1/b.parquet` created
        //    directory `k=1/`) removes the empty directory and restores `k=1` as a file.
        let b_ok = stage("k=1/sub/b.parquet", "new-b").await?;
        let missing = stage("k=2/missing.parquet", "gone").await?;
        if let Publish::Rename(id) = &missing.publish {
            store
                .delete(&staged_file_path(&table, &WRITE_ID, id))
                .await?;
        }
        let partial_err = match make_commit(true)
            .commit_files(vec![b_ok, missing], false)
            .await
        {
            Err(e) => e,
            Ok(()) => return internal_err!("overwrite with missing staged file must fail"),
        };
        assert!(!is_state_unknown(&partial_err), "{partial_err}");
        assert_eq!(
            list_rel().await?,
            vec!["_SUCCESS", "k=0/old.parquet", "k=1"]
        );
        assert_eq!(
            store.get(&blocker).await?.bytes().await?.as_ref(),
            b"blocker"
        );

        // 3. Overwrite succeeds, replacing regular file `k=1` with `k=1/b.parquet`.
        let a = stage("k=2/a.parquet", "new-a").await?;
        let b = stage("k=1/b.parquet", "new-b").await?;
        make_commit(true).commit_files(vec![a, b], false).await?;
        assert_eq!(
            list_rel().await?,
            vec!["_SUCCESS", "k=1/b.parquet", "k=2/a.parquet"]
        );
        assert_eq!(
            store
                .get(&resolve_location(&table, "k=1/b.parquet")?)
                .await?
                .bytes()
                .await?
                .as_ref(),
            b"new-b"
        );
        Ok(())
    }

    #[tokio::test]
    async fn test_overwrite_restores_moved_aside_blocker_when_publish_fails() -> Result<()> {
        // Step 1 failure partway through moving multiple blockers aside restores
        // already-moved blockers and `_SUCCESS`.
        let write = TestWrite::new(Mode::Rename);
        for path in ["table/_SUCCESS", "table/p=1", "table/p=2"] {
            write.put(path).await?;
        }
        let a = write.stage("table/p=1/a.parquet").await?;
        let b = write.stage("table/p=2/b.parquet").await?;
        write.store.fail("RENAME", 1);
        let err = match write.overwrite(vec![a, b]).await {
            Err(e) => e,
            Ok(()) => return internal_err!("overwrite must fail on second stage-aside rename"),
        };
        assert!(!is_state_unknown(&err), "{err}");
        assert_eq!(
            write.store.objects().await?,
            vec!["table/_SUCCESS", "table/p=1", "table/p=2"]
        );

        // Step 2 failure during `publish_files` restores moved-aside blockers and `_SUCCESS`.
        let write = TestWrite::new(Mode::Rename);
        for path in ["table/_SUCCESS", "table/p=1"] {
            write.put(path).await?;
        }
        let a = write.stage("table/p=1/a.parquet").await?;
        let b = write.stage("table/p=2/b.parquet").await?;
        write.store.fail_at("RENAME", "b.parquet");
        let err = match write.overwrite(vec![a, b]).await {
            Err(e) => e,
            Ok(()) => return internal_err!("overwrite must fail on b.parquet rename"),
        };
        assert!(!is_state_unknown(&err), "{err}");
        assert_eq!(
            write.store.objects().await?,
            vec!["table/_SUCCESS", "table/p=1"]
        );
        Ok(())
    }

    #[tokio::test]
    async fn test_commit_reports_unknown_state_when_it_cannot_be_undone() -> Result<()> {
        for mode in Mode::ALL {
            for overwrite in [false, true] {
                let write = TestWrite::new(mode);
                write.put("table/_SUCCESS").await?;
                write.put("table/old.parquet").await?;
                let a = write.stage("table/a.parquet").await?;
                let b = write.stage("table/b.parquet").await?;
                let c = write.stage("table/c.parquet").await?;
                write.store.fail_at(mode.publish_request(), "b.parquet");
                write.store.fail_at("DELETE", "a.parquet");
                let result = write.commit_future(vec![a, b, c], overwrite).await;
                assert!(
                    matches!(&result, Err(e) if is_state_unknown(e)),
                    "{result:?}"
                );
                assert!(
                    !write
                        .requests()
                        .contains(&"PUT table/_SUCCESS 0".to_string()),
                    "{:?}",
                    write.requests()
                );
                // The directory has a file of the write, and no `_SUCCESS` file.
                assert_eq!(
                    write.store.objects().await?,
                    vec!["table/a.parquet", "table/old.parquet"],
                    "{mode:?} {overwrite}"
                );
                assert_eq!(write.store.open_uploads(), Vec::<String>::new());
            }

            // Even when all `DELETE` requests fail after step 1 removed `_SUCCESS` on an
            // overwrite, `undo` never recreates `table/_SUCCESS`.
            let write = TestWrite::new(mode);
            write.put("table/_SUCCESS").await?;
            write.put("table/old.parquet").await?;
            let a = write.stage("table/a.parquet").await?;
            let b = write.stage("table/b.parquet").await?;
            write.store.fail_at(mode.publish_request(), "b.parquet");
            let gate = write.store.hold_at(mode.publish_request(), "a.parquet");
            let mut commit = Box::pin(write.commit_future(vec![a, b], true));
            tokio::select! {
                _ = &mut commit => return internal_err!("the commit must wait"),
                _ = gate.wait_for(1) => {}
            }
            write.store.fail_at("DELETE", "table/");
            gate.open();
            let result = commit.await;
            assert!(
                matches!(&result, Err(e) if is_state_unknown(e)),
                "{result:?}"
            );
            assert!(
                !write
                    .requests()
                    .contains(&"PUT table/_SUCCESS 0".to_string())
            );
            assert!(
                !write
                    .store
                    .objects()
                    .await?
                    .contains(&"table/_SUCCESS".to_string())
            );
        }
        Ok(())
    }

    #[tokio::test]
    async fn test_overwrite_replaces_the_content_when_the_files_are_published() -> Result<()> {
        for mode in Mode::ALL {
            let write = TestWrite::new(mode);
            // The objects that another write has staged are kept, with the names
            // that the object stores give them while they are written.
            let staged = [
                format!("table/_staged-{OTHER_WRITE_ID}-{OTHER_WRITE_ID}"),
                format!("table/._staged-{OTHER_WRITE_ID}-{OTHER_WRITE_ID}.tmp"),
            ];
            let old = [
                "table/.old.parquet.crc",
                "table/_SUCCESS",
                "table/_metadata",
                "table/_started",
                "table/old.parquet",
                "table/p=1/old.parquet",
            ];
            for path in old.iter().copied().chain(staged.iter().map(|x| x.as_str())) {
                write.put(path).await?;
            }
            let a = write.stage("table/a.parquet").await?;
            let b = write.stage("table/p=1/b.parquet").await?;
            write.overwrite(vec![a, b]).await?;
            // The old content is deleted after the files are published.
            assert_eq!(
                write.requests(),
                vec![
                    "LIST table".to_string(),
                    "DELETE table/_SUCCESS".to_string(),
                    write.publish_request("table/a.parquet"),
                    write.publish_request("table/p=1/b.parquet"),
                    "DELETE table/.old.parquet.crc".to_string(),
                    "DELETE table/_metadata".to_string(),
                    "DELETE table/_started".to_string(),
                    "DELETE table/old.parquet".to_string(),
                    "DELETE table/p=1/old.parquet".to_string(),
                    "PUT table/_SUCCESS 0".to_string(),
                ],
                "{mode:?}"
            );
            assert_eq!(
                write.store.objects().await?,
                vec![
                    "table/._staged-*.tmp",
                    "table/_SUCCESS",
                    "table/_staged-*",
                    "table/a.parquet",
                    "table/p=1/b.parquet",
                ]
            );
            assert_eq!(write.read("table/_SUCCESS").await?.as_ref(), b"");

            // A write without files leaves an empty table.
            let mut write = TestWrite::new(mode);
            write.success_file = false;
            write.put("table/_SUCCESS").await?;
            write.put("table/old.parquet").await?;
            write.overwrite(vec![]).await?;
            assert_eq!(write.store.objects().await?, Vec::<String>::new());

            // The directory does not exist.
            let write = TestWrite::new(mode);
            write.overwrite(vec![]).await?;
            assert_eq!(write.requests(), vec!["LIST table", "PUT table/_SUCCESS 0"]);
        }
        Ok(())
    }

    #[tokio::test]
    async fn test_overwrite_that_fails_before_it_publishes_keeps_the_table() -> Result<()> {
        for mode in Mode::ALL {
            for failure in ["LIST", "DELETE"] {
                let write = TestWrite::new(mode);
                let old = ["table/_SUCCESS", "table/old.parquet"];
                for path in old {
                    write.put(path).await?;
                }
                let a = write.stage("table/a.parquet").await?;
                write.store.fail(failure, 0);
                let result = write.overwrite(vec![a]).await;
                assert!(
                    matches!(&result, Err(e) if !is_state_unknown(e) && e.to_string().contains("failure")),
                    "{result:?}"
                );
                assert_eq!(write.store.objects().await?, old, "{mode:?} {failure}");
                assert_eq!(write.store.open_uploads(), Vec::<String>::new());
                assert_eq!(write.store.count(mode.publish_request()), 0);
            }
        }
        Ok(())
    }

    #[tokio::test]
    async fn test_commit_reports_unknown_state_when_it_fails_after_it_has_published() -> Result<()>
    {
        for mode in Mode::ALL {
            // The old content cannot be deleted.
            let write = TestWrite::new(mode);
            write.put("table/_SUCCESS").await?;
            write.put("table/old.parquet").await?;
            let a = write.stage("table/a.parquet").await?;
            write.store.fail_at("DELETE", "old.parquet");
            let result = write.overwrite(vec![a]).await;
            assert!(
                matches!(&result, Err(e) if is_state_unknown(e)),
                "{result:?}"
            );
            assert_eq!(
                write.store.objects().await?,
                vec!["table/a.parquet", "table/old.parquet"]
            );

            // The `_SUCCESS` file cannot be written.
            for overwrite in [false, true] {
                let write = TestWrite::new(mode);
                let a = write.stage("table/a.parquet").await?;
                write.store.fail("PUT", 0);
                let result = write.commit_future(vec![a], overwrite).await;
                assert!(
                    matches!(&result, Err(e) if is_state_unknown(e)),
                    "{result:?}"
                );
                assert_eq!(write.store.objects().await?, vec!["table/a.parquet"]);
            }
        }
        Ok(())
    }

    /// An attempt of a writer task that the driver has given up on can complete
    /// its files after the write is committed.
    #[tokio::test]
    async fn test_attempt_that_completes_after_the_commit_is_not_visible() -> Result<()> {
        for mode in Mode::ALL {
            let write = TestWrite::new(mode);
            let a = write.stage("table/a.parquet").await?;
            // Another attempt of the task is uploading the same file.
            let mut zombie = write.publisher.upload(
                &Path::from("table"),
                &WRITE_ID,
                Path::from("table/a.parquet"),
                2,
                4,
            );
            zombie.put(Bytes::from_static(b"zom")).await?;
            write.commit(vec![a]).await?;
            let committed = vec!["table/_SUCCESS", "table/a.parquet"];
            assert_eq!(write.store.objects().await?, committed);

            zombie.put(Bytes::from_static(b"bie")).await?;
            zombie.finish().await?;
            let mut expected = vec!["table/_SUCCESS"];
            expected.extend(write.staged_objects(1));
            expected.push("table/a.parquet");
            assert_eq!(write.store.objects().await?, expected, "{mode:?}");
            assert_eq!(write.read("table/a.parquet").await?.as_ref(), b"data");
            assert_eq!(write.store.open_uploads().len(), write.staged_uploads(1));
        }
        Ok(())
    }

    #[tokio::test]
    async fn test_commit_rejects_files_that_are_staged_in_another_way() -> Result<()> {
        for mode in Mode::ALL {
            let write = TestWrite::new(mode);
            write.put("table/_SUCCESS").await?;
            let other = match mode {
                Mode::Rename => Mode::Multipart,
                Mode::Multipart => Mode::Rename,
            };
            let a = write
                .stage_with(
                    "table/a.parquet",
                    "data",
                    &write.store.publisher(other),
                    &WRITE_ID,
                )
                .await?;
            let b = write.stage("table/b.parquet").await?;
            let result = write.overwrite(vec![a, b]).await;
            assert!(
                matches!(&result, Err(e) if !is_state_unknown(e)
                    && !CommonErrorCause::new::<NoPythonError>(e).is_retryable()
                    && e.to_string().contains("staged in another way")),
                "{result:?}"
            );
            // Nothing is published, and the directory is not changed.
            assert_eq!(write.store.objects().await?, vec!["table/_SUCCESS"]);
            assert_eq!(write.store.count("LIST"), 0);
            // An upload cannot be aborted without the multipart upload interface.
            assert_eq!(
                write.store.open_uploads().len(),
                usize::from(mode == Mode::Rename)
            );
        }
        Ok(())
    }

    /// How the input of a commit ends after the outputs of its writer tasks.
    #[derive(Debug, Clone, Copy)]
    enum End {
        Ends,
        /// The output ends without one of the writer partitions.
        EndsEarly,
        /// A multi-batch partition ends after its first batch without emitting its remaining files.
        EndsMidPartition,
        Fails,
        Waits,
    }

    #[derive(Debug)]
    struct TestInput {
        tasks: Vec<Vec<StagedFile>>,
        retried: bool,
        end: End,
        properties: Arc<PlanProperties>,
    }

    impl TestInput {
        fn new(tasks: Vec<Vec<StagedFile>>, end: End) -> Arc<Self> {
            Self::with_retried(tasks, false, end)
        }

        fn with_retried(tasks: Vec<Vec<StagedFile>>, retried: bool, end: End) -> Arc<Self> {
            let properties = Arc::new(PlanProperties::new(
                EquivalenceProperties::new(writer_output_schema()),
                Partitioning::UnknownPartitioning(1),
                EmissionType::Incremental,
                Boundedness::Bounded,
            ));
            Arc::new(Self {
                tasks,
                retried,
                end,
                properties,
            })
        }
    }

    impl DisplayAs for TestInput {
        fn fmt_as(&self, _t: DisplayFormatType, f: &mut Formatter) -> std::fmt::Result {
            write!(f, "TestInput")
        }
    }

    impl ExecutionPlan for TestInput {
        fn name(&self) -> &str {
            "TestInput"
        }

        fn properties(&self) -> &Arc<PlanProperties> {
            &self.properties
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
            _children: Vec<Arc<dyn ExecutionPlan>>,
        ) -> Result<Arc<dyn ExecutionPlan>> {
            Ok(self)
        }

        fn execute(
            &self,
            _partition: usize,
            _context: Arc<TaskContext>,
        ) -> Result<SendableRecordBatchStream> {
            let total_tasks = self.tasks.len() + usize::from(matches!(self.end, End::EndsEarly));
            let retried = self.retried;
            let end_mode = self.end;
            let table = Path::from("table");
            let mut batches = Vec::new();
            for (partition, files) in self.tasks.iter().enumerate() {
                if files.is_empty() {
                    batches.push(Ok(writer_empty_batch(partition, total_tasks, retried)?));
                } else {
                    let total_files =
                        files.len() + usize::from(matches!(end_mode, End::EndsMidPartition));
                    for file in files {
                        batches.push(Ok(writer_files_batch(
                            &table,
                            partition,
                            total_tasks,
                            total_files,
                            retried,
                            &[Some(file.clone())],
                        )?));
                    }
                }
            }
            let end: BoxStream<'static, Result<RecordBatch>> = match self.end {
                End::Ends | End::EndsEarly | End::EndsMidPartition => stream::empty().boxed(),
                End::Fails => stream::once(async { exec_err!("writer failure") }).boxed(),
                End::Waits => stream::pending().boxed(),
            };
            Ok(Box::pin(RecordBatchStreamAdapter::new(
                writer_output_schema(),
                stream::iter(batches).chain(end),
            )))
        }
    }

    fn commit_exec(input: &Arc<TestInput>, overwrite: bool) -> Result<FileWriteCommitExec> {
        Ok(FileWriteCommitExec::new(
            Arc::clone(input) as Arc<dyn ExecutionPlan>,
            ObjectStoreUrl::parse("memory://")?,
            Path::from("table"),
            WRITE_ID,
        )
        .with_overwrite(overwrite))
    }

    async fn count(output: SendableRecordBatchStream) -> Result<Vec<u64>> {
        let batches: Vec<RecordBatch> = output.try_collect().await?;
        let mut counts = vec![];
        for batch in &batches {
            counts.extend(as_uint64_array(batch.column(0))?.values().iter().copied());
        }
        Ok(counts)
    }

    #[tokio::test]
    async fn test_commit_exec_publishes_the_files() -> Result<()> {
        for mode in Mode::ALL {
            let write = TestWrite::new(mode);
            write.put("table/_SUCCESS").await?;
            write.put("table/old.parquet").await?;
            let a = write.stage("table/a.parquet").await?;
            let b = write.stage("table/b.parquet").await?;
            let c = write.stage("table/c.parquet").await?;
            let input = TestInput::new(vec![vec![a, b], vec![], vec![c]], End::Ends);
            let plan = commit_exec(&input, true)?;
            assert!(plan.execute(1, write.context()?).is_err());
            let output = plan.execute(0, write.context()?)?;
            assert_eq!(output.schema(), count_schema());
            assert_eq!(count(output).await?, vec![30]);
            assert_eq!(
                write.store.objects().await?,
                vec![
                    "table/_SUCCESS",
                    "table/a.parquet",
                    "table/b.parquet",
                    "table/c.parquet"
                ],
                "{mode:?}"
            );
            assert_eq!(write.store.open_uploads(), Vec::<String>::new());
        }
        Ok(())
    }

    #[tokio::test]
    async fn test_commit_exec_aborts_when_its_input_fails_or_is_incomplete() -> Result<()> {
        let incomplete_task =
            "the write is incomplete: the output of 2 of 3 writer tasks has arrived";
        let incomplete_batch =
            "the write is incomplete: the output of 0 of 2 writer tasks has arrived";
        let ends = [
            (End::Fails, "writer failure"),
            (End::EndsEarly, incomplete_task),
            (End::EndsMidPartition, incomplete_batch),
        ];
        for (mode, (end, error)) in Mode::ALL
            .into_iter()
            .flat_map(|mode| ends.iter().map(move |(end, error)| (mode, (*end, *error))))
        {
            let write = TestWrite::new(mode);
            let old = ["table/_SUCCESS", "table/old.parquet"];
            for path in old {
                write.put(path).await?;
            }
            let a = write.stage("table/a.parquet").await?;
            let b = write.stage("table/b.parquet").await?;
            let input = TestInput::new(vec![vec![a], vec![b]], end);
            write.store.clear_requests();
            let output = commit_exec(&input, true)?.execute(0, write.context()?)?;
            let result = count(output).await;
            assert!(
                matches!(&result, Err(e) if e.to_string().contains(error)),
                "{mode:?} {end:?}: {result:?}"
            );
            // Only the received staged files are aborted; zero `LIST` calls are issued.
            write.store.wait_for(&old).await?;
            let mut requests = write.requests();
            requests.sort();
            assert_eq!(
                requests,
                vec![
                    write.abort_request("table/a.parquet"),
                    write.abort_request("table/b.parquet"),
                ],
                "{mode:?} {end:?}"
            );
            assert_eq!(write.store.count("LIST"), 0, "{mode:?} {end:?}");
        }
        Ok(())
    }

    #[tokio::test]
    async fn test_commit_exec_aborts_when_it_is_dropped() -> Result<()> {
        for mode in Mode::ALL {
            let write = TestWrite::new(mode);
            let old = ["table/_SUCCESS", "table/old.parquet"];
            for path in old {
                write.put(path).await?;
            }
            let a = write.stage("table/a.parquet").await?;
            let input = TestInput::new(vec![vec![a]], End::Waits);
            let mut output = commit_exec(&input, true)?.execute(0, write.context()?)?;
            let waiting = tokio::time::timeout(std::time::Duration::from_millis(50), output.next());
            assert!(waiting.await.is_err());
            drop(output);
            write.store.wait_for(&old).await?;
            assert_eq!(write.store.count(mode.publish_request()), 0);
            assert_eq!(write.store.count("LIST"), 0);
        }
        Ok(())
    }

    #[tokio::test]
    async fn test_commit_exec_sweeps_leftover_staged_objects_only_when_retried() -> Result<()> {
        for retried in [false, true] {
            let write = TestWrite::new(Mode::Rename);
            // Simulate an unreported `_staged-<write_id>-*` file from a killed earlier attempt.
            write.stage("table/orphan.parquet").await?;
            let a = write.stage("table/a.parquet").await?;
            let input = TestInput::with_retried(vec![vec![a]], retried, End::Ends);
            write.store.clear_requests();
            let output = commit_exec(&input, false)?.execute(0, write.context()?)?;
            assert_eq!(count(output).await?, vec![10]);
            if retried {
                assert_eq!(write.store.count("LIST"), 1);
                assert_eq!(
                    write.store.objects().await?,
                    vec!["table/_SUCCESS", "table/a.parquet"]
                );
            } else {
                assert_eq!(write.store.count("LIST"), 0);
                assert_eq!(
                    write.store.objects().await?,
                    vec!["table/_SUCCESS", "table/_staged-*", "table/a.parquet"]
                );
            }
        }
        Ok(())
    }

    #[tokio::test]
    async fn test_in_process_staged_files_race_and_duplicate_path_dedup() -> Result<()> {
        for mode in Mode::ALL {
            let write = TestWrite::new(mode);
            let commit = write.write_commit(false);
            let ctx = write.context()?;
            let (input_ctx, in_process) = InProcessStagedFiles::attach(&ctx, commit.write_id);
            let mut guard = CommitAbandonGuard::new(commit.clone(), in_process, None);
            let writer_registry = InProcessStagedFiles::for_write(&input_ctx, &commit.write_id)
                .ok_or_else(|| internal_datafusion_err!("missing in-process registry"))?;

            // Two distinct staged uploads targeting the same path (`dup.parquet`): the first
            // already arrived in `guard.files` while both were registered in `in_process`.
            let dup1 = write.stage("table/dup.parquet").await?;
            let dup2 = write.stage("table/dup.parquet").await?;
            assert_ne!(dup1, dup2);
            guard.files.push(dup1.clone());
            let mut early_slots = vec![Some(dup1), Some(dup2)];
            writer_registry.take_from_slots(&mut early_slots)?;
            assert!(early_slots.iter().all(Option::is_none));

            // `take_abandoned` closes `in_process` and keeps BOTH distinct uploads for `dup.parquet`.
            let abandoned = guard.take_abandoned();
            assert_eq!(abandoned.len(), 2);
            commit.remove(abandoned).await;
            write.store.wait_for(&[]).await?;
            assert_eq!(write.store.open_uploads(), Vec::<String>::new());

            // A late sibling writer task polling `next_batch` AFTER `take_abandoned()` closed
            // `in_process` receives an error WITHOUT taking its slot, leaving its own
            // `AbandonGuard` armed to abort `late`.
            let late = write.stage("table/late.parquet").await?;
            let mut late_slots = vec![Some(late.clone())];
            assert!(writer_registry.take_from_slots(&mut late_slots).is_err());
            assert_eq!(late_slots, vec![Some(late)]);
            commit
                .remove(late_slots.into_iter().flatten().collect())
                .await;
            write.store.wait_for(&[]).await?;
            assert_eq!(write.store.open_uploads(), Vec::<String>::new());
        }
        Ok(())
    }

    #[tokio::test]
    async fn test_persisted_input_retry_preserves_staged_files_and_commits() -> Result<()> {
        for mode in Mode::ALL {
            for failure in [End::Fails, End::Waits] {
                let write = TestWrite::new(mode);
                let a = write.stage("table/a.parquet").await?;
                let b = write.stage("table/b.parquet").await?;
                write.store.clear_requests();

                // Attempt 0 receives batch 0 (`a`) then fails (or is dropped mid-read).
                // On a persisted input while the job is still `Staging`, staged files
                // must remain intact with zero DELETE/ABORT requests so attempt 1 can commit.
                let attempt0_input = TestInput::new(vec![vec![a.clone()]], failure);
                let attempt0_exec = commit_exec(&attempt0_input, false)?;
                let (gated_ctx, _cleanups) =
                    AbortedWriteCleanup::from_writes([(&attempt0_exec, true)], &write.context()?)?;

                match failure {
                    End::Fails => {
                        let result = count(attempt0_exec.execute(0, Arc::clone(&gated_ctx))?).await;
                        assert!(
                            matches!(&result, Err(e) if e.to_string().contains("writer failure")),
                            "{mode:?}: {result:?}"
                        );
                    }
                    End::Waits => {
                        let mut stream = attempt0_exec.execute(0, Arc::clone(&gated_ctx))?;
                        let waiting = tokio::time::timeout(
                            std::time::Duration::from_millis(50),
                            stream.next(),
                        );
                        assert!(waiting.await.is_err());
                        drop(stream);
                        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
                    }
                    _ => {}
                }

                assert_eq!(write.store.count(mode.abort_request()), 0, "{mode:?}");
                assert_eq!(write.store.objects().await?, write.staged_objects(2));
                assert_eq!(write.store.open_uploads().len(), write.staged_uploads(2));

                // Attempt 1 reads all batches from the persisted shuffle and publishes cleanly.
                let attempt1_input = TestInput::new(vec![vec![a], vec![b]], End::Ends);
                let attempt1_exec = commit_exec(&attempt1_input, false)?;
                let counts = count(attempt1_exec.execute(0, gated_ctx)?).await?;
                assert_eq!(counts, vec![20]);
                assert_eq!(
                    write.store.objects().await?,
                    vec!["table/_SUCCESS", "table/a.parquet", "table/b.parquet"],
                    "{mode:?}"
                );
                assert_eq!(write.store.open_uploads(), Vec::<String>::new());
                assert_eq!(write.store.count(mode.abort_request()), 0, "{mode:?}");
            }
        }
        Ok(())
    }

    #[tokio::test]
    async fn test_persisted_input_job_abort_cleans_up_staged_and_deferred_multipart() -> Result<()>
    {
        for mode in Mode::ALL {
            let write = TestWrite::new(mode);
            let old = ["table/_SUCCESS", "table/old.parquet"];
            for path in old {
                write.put(path).await?;
            }
            let a = write.stage("table/a.parquet").await?;
            let b = write.stage("table/b.parquet").await?;
            write.store.clear_requests();

            // Attempt 0 receives `a` and `b` then fails with a retryable error.
            let attempt0_input = TestInput::new(vec![vec![a], vec![b]], End::Fails);
            let exec = commit_exec(&attempt0_input, true)?;
            let (gated_ctx, cleanups) =
                AbortedWriteCleanup::from_writes([(&exec, true)], &write.context()?)?;
            assert!(count(exec.execute(0, gated_ctx)?).await.is_err());
            assert_eq!(write.store.count(mode.abort_request()), 0, "{mode:?}");

            // Job retries are exhausted: `mark_aborted()` reports cleanup work for BOTH
            // `Rename` and `Multipart` (since `deferred_multipart` recorded `a` and `b`),
            // and `run()` removes all staged files while leaving old table content intact.
            assert!(cleanups[0].mark_aborted(), "{mode:?}");
            cleanups[0].run().await;
            write.store.wait_for(&old).await?;
            assert_eq!(write.store.open_uploads(), Vec::<String>::new());
            // A second `run()` on `Multipart` is a no-op (deferred set already drained).
            if mode == Mode::Multipart {
                assert!(!cleanups[0].mark_aborted());
                assert!(!cleanups[0].needs_late_sweep());
            }
        }
        Ok(())
    }

    #[tokio::test]
    async fn test_persisted_input_cancel_race_after_mark_aborted_cleans_up_immediately()
    -> Result<()> {
        for mode in Mode::ALL {
            for termination in [End::Fails, End::Waits] {
                let write = TestWrite::new(mode);
                let a = write.stage("table/a.parquet").await?;
                let input = TestInput::new(vec![vec![a]], termination);
                let exec = commit_exec(&input, false)?;
                let (gated_ctx, cleanups) =
                    AbortedWriteCleanup::from_writes([(&exec, true)], &write.context()?)?;

                match termination {
                    End::Fails => {
                        // `mark_aborted()` transitions the gate before attempt 0 finishes failing.
                        let _ = cleanups[0].mark_aborted();
                        assert!(count(exec.execute(0, gated_ctx)?).await.is_err());
                    }
                    End::Waits => {
                        // Attempt 0 receives `a` and is still running when `mark_aborted()` runs;
                        // dropping the canceled attempt must immediately remove `a`.
                        let mut stream = exec.execute(0, gated_ctx)?;
                        let waiting = tokio::time::timeout(
                            std::time::Duration::from_millis(50),
                            stream.next(),
                        );
                        assert!(waiting.await.is_err());
                        let _ = cleanups[0].mark_aborted();
                        drop(stream);
                    }
                    _ => {}
                }

                write.store.wait_for(&[]).await?;
                assert_eq!(write.store.open_uploads(), Vec::<String>::new());
                assert_eq!(write.store.count(mode.publish_request()), 0);
            }
        }
        Ok(())
    }

    struct SweepOpGuard {
        active: Arc<std::sync::atomic::AtomicUsize>,
    }

    impl Drop for SweepOpGuard {
        fn drop(&mut self) {
            self.active
                .fetch_sub(1, std::sync::atomic::Ordering::SeqCst);
        }
    }

    #[derive(Debug)]
    struct InstrumentedSweepStore {
        inner: Arc<object_store::memory::InMemory>,
        active_ops: Arc<std::sync::atomic::AtomicUsize>,
        max_concurrent_ops: Arc<std::sync::atomic::AtomicUsize>,
        list_count: Arc<std::sync::atomic::AtomicUsize>,
        list_waiting: Arc<std::sync::atomic::AtomicUsize>,
        delete_waiting: Arc<std::sync::atomic::AtomicUsize>,
        list_gate: Mutex<Option<Arc<tokio::sync::Semaphore>>>,
        delete_gate: Mutex<Option<Arc<tokio::sync::Semaphore>>>,
        panic_on_next_list: std::sync::atomic::AtomicBool,
    }

    impl std::fmt::Display for InstrumentedSweepStore {
        fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
            write!(f, "InstrumentedSweepStore")
        }
    }

    impl InstrumentedSweepStore {
        fn new() -> Arc<Self> {
            Arc::new(Self {
                inner: Arc::new(object_store::memory::InMemory::new()),
                active_ops: Arc::new(std::sync::atomic::AtomicUsize::new(0)),
                max_concurrent_ops: Arc::new(std::sync::atomic::AtomicUsize::new(0)),
                list_count: Arc::new(std::sync::atomic::AtomicUsize::new(0)),
                list_waiting: Arc::new(std::sync::atomic::AtomicUsize::new(0)),
                delete_waiting: Arc::new(std::sync::atomic::AtomicUsize::new(0)),
                list_gate: Mutex::new(None),
                delete_gate: Mutex::new(None),
                panic_on_next_list: std::sync::atomic::AtomicBool::new(false),
            })
        }

        fn enter_op(&self) -> SweepOpGuard {
            let active = self
                .active_ops
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst)
                + 1;
            self.max_concurrent_ops
                .fetch_max(active, std::sync::atomic::Ordering::SeqCst);
            SweepOpGuard {
                active: Arc::clone(&self.active_ops),
            }
        }

        fn set_list_gate(&self, gate: Option<Arc<tokio::sync::Semaphore>>) {
            *self
                .list_gate
                .lock()
                .unwrap_or_else(PoisonError::into_inner) = gate;
        }

        fn set_delete_gate(&self, gate: Option<Arc<tokio::sync::Semaphore>>) {
            *self
                .delete_gate
                .lock()
                .unwrap_or_else(PoisonError::into_inner) = gate;
        }

        fn list_gate(&self) -> Option<Arc<tokio::sync::Semaphore>> {
            self.list_gate
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .clone()
        }

        fn delete_gate(&self) -> Option<Arc<tokio::sync::Semaphore>> {
            self.delete_gate
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .clone()
        }

        fn list_count(&self) -> usize {
            self.list_count.load(std::sync::atomic::Ordering::SeqCst)
        }

        fn max_concurrent_ops(&self) -> usize {
            self.max_concurrent_ops
                .load(std::sync::atomic::Ordering::SeqCst)
        }

        async fn wait_for_list_waiting(&self, expected: usize) -> Result<()> {
            for _ in 0..500 {
                if self.list_waiting.load(std::sync::atomic::Ordering::SeqCst) >= expected {
                    return Ok(());
                }
                tokio::time::sleep(std::time::Duration::from_millis(2)).await;
            }
            internal_err!(
                "timed out waiting for list_waiting >= {expected} (got {})",
                self.list_waiting.load(std::sync::atomic::Ordering::SeqCst)
            )
        }

        async fn wait_for_delete_waiting(&self, expected: usize) -> Result<()> {
            for _ in 0..500 {
                if self
                    .delete_waiting
                    .load(std::sync::atomic::Ordering::SeqCst)
                    >= expected
                {
                    return Ok(());
                }
                tokio::time::sleep(std::time::Duration::from_millis(2)).await;
            }
            internal_err!(
                "timed out waiting for delete_waiting >= {expected} (got {})",
                self.delete_waiting
                    .load(std::sync::atomic::Ordering::SeqCst)
            )
        }

        async fn stage_raw(&self, write_id: &Uuid, suffix: &str) -> Result<Path> {
            let path = Path::from(format!(
                "table/_staged-{}-{suffix}",
                write_id.as_hyphenated()
            ));
            self.inner
                .put(&path, PutPayload::from_static(b"staged"))
                .await?;
            Ok(path)
        }

        async fn objects(&self) -> Result<Vec<String>> {
            let mut objects: Vec<String> = self
                .inner
                .list(None)
                .map_ok(|m| m.location.to_string())
                .try_collect()
                .await?;
            objects.sort();
            Ok(objects)
        }
    }

    #[async_trait::async_trait]
    impl ObjectStore for InstrumentedSweepStore {
        async fn put_opts(
            &self,
            location: &Path,
            payload: PutPayload,
            options: object_store::PutOptions,
        ) -> object_store::Result<object_store::PutResult> {
            self.inner.put_opts(location, payload, options).await
        }

        async fn put_multipart_opts(
            &self,
            location: &Path,
            options: object_store::PutMultipartOptions,
        ) -> object_store::Result<Box<dyn object_store::MultipartUpload>> {
            self.inner.put_multipart_opts(location, options).await
        }

        async fn get_opts(
            &self,
            location: &Path,
            options: object_store::GetOptions,
        ) -> object_store::Result<object_store::GetResult> {
            self.inner.get_opts(location, options).await
        }

        async fn get_ranges(
            &self,
            location: &Path,
            ranges: &[std::ops::Range<u64>],
        ) -> object_store::Result<Vec<Bytes>> {
            self.inner.get_ranges(location, ranges).await
        }

        fn delete_stream(
            &self,
            locations: BoxStream<'static, object_store::Result<Path>>,
        ) -> BoxStream<'static, object_store::Result<Path>> {
            let guard = self.enter_op();
            let inner = Arc::clone(&self.inner);
            let gate = self.delete_gate();
            let delete_waiting = Arc::clone(&self.delete_waiting);
            let stream = stream::once(async move {
                if let Some(gate) = gate {
                    delete_waiting.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                    if let Ok(permit) = gate.acquire().await {
                        permit.forget();
                    }
                }
                inner.delete_stream(locations)
            })
            .flatten();
            stream::unfold(
                (Box::pin(stream), guard),
                |(mut stream, guard)| async move {
                    stream.next().await.map(|item| (item, (stream, guard)))
                },
            )
            .boxed()
        }

        fn list(
            &self,
            prefix: Option<&Path>,
        ) -> BoxStream<'static, object_store::Result<object_store::ObjectMeta>> {
            self.inner.list(prefix)
        }

        async fn list_with_delimiter(
            &self,
            prefix: Option<&Path>,
        ) -> object_store::Result<object_store::ListResult> {
            let _guard = self.enter_op();
            self.list_count
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            if let Some(gate) = self.list_gate() {
                self.list_waiting
                    .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                if let Ok(permit) = gate.acquire().await {
                    permit.forget();
                }
            }
            if self
                .panic_on_next_list
                .swap(false, std::sync::atomic::Ordering::SeqCst)
            {
                #[expect(clippy::panic)]
                {
                    panic!("injected list_with_delimiter panic");
                }
            }
            self.inner.list_with_delimiter(prefix).await
        }

        async fn copy_opts(
            &self,
            from: &Path,
            to: &Path,
            options: object_store::CopyOptions,
        ) -> object_store::Result<()> {
            self.inner.copy_opts(from, to, options).await
        }

        async fn rename_opts(
            &self,
            from: &Path,
            to: &Path,
            options: object_store::RenameOptions,
        ) -> object_store::Result<()> {
            self.inner.rename_opts(from, to, options).await
        }
    }

    fn sweep_cleanup(
        store: &Arc<InstrumentedSweepStore>,
        write_id: Uuid,
    ) -> Result<AbortedWriteCleanup> {
        let store_url = ObjectStoreUrl::parse("memory://sweep-test/")?;
        let runtime = Arc::new(datafusion::execution::runtime_env::RuntimeEnv::default());
        runtime.register_object_store(
            store_url.as_ref(),
            Arc::clone(store) as Arc<dyn ObjectStore>,
        );
        let ctx = Arc::new(TaskContext::default().with_runtime(runtime));
        let input = TestInput::new(vec![], End::Ends);
        let exec = FileWriteCommitExec::new(input, store_url, Path::from("table"), write_id);
        let (_gated_ctx, mut cleanups) = AbortedWriteCleanup::from_writes([(&exec, false)], &ctx)?;
        Ok(cleanups.remove(0))
    }

    #[tokio::test]
    async fn test_aborted_write_cleanup_coalesces_concurrent_runs_and_sweeps_mid_sweep_late_file()
    -> Result<()> {
        let store = InstrumentedSweepStore::new();
        let cleanup = sweep_cleanup(&store, WRITE_ID)?;

        let keep = Path::from("table/keep.parquet");
        store.put(&keep, PutPayload::from_static(b"keep")).await?;
        store.stage_raw(&WRITE_ID, "initial").await?;

        let delete_gate = Arc::new(tokio::sync::Semaphore::new(0));
        store.set_delete_gate(Some(Arc::clone(&delete_gate)));

        let first = tokio::spawn(cleanup.run());
        store.wait_for_delete_waiting(1).await?;

        // Stage a late file mid-sweep (after Sweep 1's LIST already returned `[initial]`)
        // and fire 100 concurrent `run()` calls plus 100 `schedule()` calls.
        store.stage_raw(&WRITE_ID, "late").await?;
        let runs: Vec<_> = (0..100).map(|_| tokio::spawn(cleanup.run())).collect();
        for _ in 0..100 {
            cleanup.schedule();
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;

        assert_eq!(store.list_count(), 1);
        assert_eq!(store.max_concurrent_ops(), 1);
        assert!(!first.is_finished());
        assert!(runs.iter().all(|handle| !handle.is_finished()));

        // Release gate: Sweep 1 deletes `initial` and coalesced Sweep 2 deletes `late`.
        store.set_delete_gate(None);
        delete_gate.add_permits(tokio::sync::Semaphore::MAX_PERMITS / 2);

        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            assert!(first.await.is_ok());
            for handle in runs {
                assert!(handle.await.is_ok());
            }
        })
        .await
        .map_err(|_| internal_datafusion_err!("timed out awaiting coalesced cleanup runs"))?;

        assert_eq!(store.max_concurrent_ops(), 1);
        assert_eq!(store.list_count(), 2);
        assert_eq!(store.objects().await?, vec!["table/keep.parquet"]);

        // A third file staged after idle triggers a fresh pass.
        store.stage_raw(&WRITE_ID, "after-idle").await?;
        cleanup.run().await;
        assert_eq!(store.max_concurrent_ops(), 1);
        assert_eq!(store.list_count(), 3);
        assert_eq!(store.objects().await?, vec!["table/keep.parquet"]);
        Ok(())
    }

    #[tokio::test]
    async fn test_aborted_write_cleanup_pass_one_resolves_before_pass_two_completes() -> Result<()>
    {
        let store = InstrumentedSweepStore::new();
        let cleanup = sweep_cleanup(&store, WRITE_ID)?;
        store.stage_raw(&WRITE_ID, "first").await?;

        let list_gate = Arc::new(tokio::sync::Semaphore::new(0));
        store.set_list_gate(Some(Arc::clone(&list_gate)));

        let first = tokio::spawn(cleanup.run());
        store.wait_for_list_waiting(1).await?;

        store.stage_raw(&WRITE_ID, "late").await?;
        let mut second = cleanup.run();
        assert!(
            tokio::time::timeout(std::time::Duration::from_millis(20), &mut second)
                .await
                .is_err()
        );

        // Permit only Sweep 1's LIST so Sweep 1 finishes while Sweep 2 blocks in LIST.
        list_gate.add_permits(1);
        tokio::time::timeout(std::time::Duration::from_secs(5), first)
            .await
            .map_err(|_| internal_datafusion_err!("timed out awaiting first pass"))?
            .map_err(|e| internal_datafusion_err!("first pass task failed: {e}"))?;

        store.wait_for_list_waiting(2).await?;
        assert!(
            tokio::time::timeout(std::time::Duration::from_millis(20), &mut second)
                .await
                .is_err(),
            "second pass must not resolve before Sweep 2 completes"
        );

        // Permit Sweep 2's LIST so `second` resolves and removes `late`.
        list_gate.add_permits(1);
        tokio::time::timeout(std::time::Duration::from_secs(5), second)
            .await
            .map_err(|_| internal_datafusion_err!("timed out awaiting second pass"))?;

        assert_eq!(store.list_count(), 2);
        assert_eq!(store.max_concurrent_ops(), 1);
        assert_eq!(store.objects().await?, Vec::<String>::new());
        Ok(())
    }

    #[tokio::test]
    async fn test_aborted_write_cleanup_drop_guard_recovers_after_sweep_panic() -> Result<()> {
        let store = InstrumentedSweepStore::new();
        let cleanup = sweep_cleanup(&store, WRITE_ID)?;
        store.stage_raw(&WRITE_ID, "file1").await?;

        // 1. Single waiter unblocks cleanly when the sweep task panics, and a retry recovers.
        store
            .panic_on_next_list
            .store(true, std::sync::atomic::Ordering::SeqCst);
        tokio::time::timeout(std::time::Duration::from_secs(5), cleanup.run())
            .await
            .map_err(|_| internal_datafusion_err!("timed out after injected sweep panic"))?;

        cleanup.run().await;
        assert_eq!(store.list_count(), 2);
        assert_eq!(store.objects().await?, Vec::<String>::new());

        // 2. Panic while both a `current_waiter` and a `pending_waiter` are queued unblocks both.
        store.stage_raw(&WRITE_ID, "file2").await?;
        let list_gate = Arc::new(tokio::sync::Semaphore::new(0));
        store.set_list_gate(Some(Arc::clone(&list_gate)));
        store
            .panic_on_next_list
            .store(true, std::sync::atomic::Ordering::SeqCst);

        let first = tokio::spawn(cleanup.run());
        store.wait_for_list_waiting(1).await?;

        let mut second = cleanup.run();
        assert!(
            tokio::time::timeout(std::time::Duration::from_millis(20), &mut second)
                .await
                .is_err()
        );

        store.set_list_gate(None);
        list_gate.add_permits(1);
        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            assert!(first.await.is_ok());
            second.await;
        })
        .await
        .map_err(|_| internal_datafusion_err!("waiters deadlocked after sweep panic"))?;

        cleanup.run().await;
        assert_eq!(store.objects().await?, Vec::<String>::new());
        Ok(())
    }

    #[tokio::test]
    async fn test_aborted_write_cleanup_dropped_future_still_completes_sweep() -> Result<()> {
        let store = InstrumentedSweepStore::new();
        let cleanup = sweep_cleanup(&store, WRITE_ID)?;
        store.stage_raw(&WRITE_ID, "file1").await?;

        let list_gate = Arc::new(tokio::sync::Semaphore::new(0));
        store.set_list_gate(Some(Arc::clone(&list_gate)));

        let mut fut = cleanup.run();
        assert!(
            tokio::time::timeout(std::time::Duration::from_millis(20), &mut fut)
                .await
                .is_err()
        );
        store.wait_for_list_waiting(1).await?;

        // Drop the caller future mid-sweep; the detached task must still finish.
        drop(fut);
        store.set_list_gate(None);
        list_gate.add_permits(1);

        for _ in 0..500 {
            if store.objects().await?.is_empty() {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(2)).await;
        }
        assert_eq!(store.objects().await?, Vec::<String>::new());

        // Subsequent sweep after idle runs cleanly.
        store.stage_raw(&WRITE_ID, "file2").await?;
        cleanup.run().await;
        assert_eq!(store.list_count(), 2);
        assert_eq!(store.max_concurrent_ops(), 1);
        assert_eq!(store.objects().await?, Vec::<String>::new());
        Ok(())
    }

    #[tokio::test]
    async fn test_publish_with_catalog_preserves_multipart_file_across_s3_s3a_aliases() -> Result<()>
    {
        use object_store::memory::InMemory;
        use object_store::multipart::MultipartStore;

        let store = Arc::new(InMemory::new());
        let s3_url = ObjectStoreUrl::parse("s3://bucket")?;
        let s3a_url = ObjectStoreUrl::parse("s3a://bucket")?;
        let table_path = Path::from("t");
        let file_path = Path::from("t/p=1/part-0.parquet");

        let multipart = Arc::clone(&store) as Arc<dyn MultipartStore>;
        let upload_id = multipart.create_multipart(&file_path).await?;
        let part = multipart
            .put_part(&file_path, &upload_id, 0, b"PAR1dataPAR1".as_slice().into())
            .await?;

        let publisher = Publisher::Multipart {
            store: Arc::clone(&store) as Arc<dyn ObjectStore>,
            multipart,
            runtime: RuntimeHandle::try_current().ok(),
        };
        let commit = WriteCommit {
            publisher,
            table_path: table_path.clone(),
            write_id: WRITE_ID,
            overwrite: FileWriteOverwriteMode::None,
            write_success_file: true,
            local_fs_root: false,
            cache_invalidation: None,
            runtime: RuntimeHandle::current(),
        };
        let context = Arc::new(TaskContext::default());
        context
            .runtime_env()
            .register_object_store(s3_url.as_ref(), Arc::clone(&store) as Arc<dyn ObjectStore>);
        context
            .runtime_env()
            .register_object_store(s3a_url.as_ref(), Arc::clone(&store) as Arc<dyn ObjectStore>);

        let mut stores = BTreeMap::new();
        stores.insert(s3_url.clone(), Arc::clone(&store) as Arc<dyn ObjectStore>);
        stores.insert(s3a_url.clone(), Arc::clone(&store) as Arc<dyn ObjectStore>);
        let prepared = PreparedCatalogCommit {
            destinations: vec![(s3a_url.clone(), file_path.clone())],
            stores,
            old_files: BTreeMap::new(),
            has_success_file: false,
            replace_table: None,
            to_create: vec![],
            to_drop: vec![],
            catalog_table: vec!["glue".into(), "db".into(), "t".into()],
        };
        let staged = vec![StagedFile {
            location: file_path.clone(),
            size: 12,
            num_rows: 1,
            publish: Publish::Multipart {
                upload_id,
                parts: vec![part.content_id],
            },
        }];

        commit
            .commit_files_with_catalog(context, s3_url, staged, false, prepared)
            .await?;

        let data = store.get(&file_path).await?.bytes().await?;
        assert_eq!(data.as_ref(), b"PAR1dataPAR1");
        assert!(
            store
                .head(&table_path.join(SUCCESS_FILE_NAME))
                .await
                .is_ok()
        );
        Ok(())
    }

    #[tokio::test]
    async fn test_commit_files_with_catalog_preserves_moved_aside_backups_on_commit_state_unknown()
    -> Result<()> {
        use object_store::memory::InMemory;
        use sail_catalog::provider::CreateFilePartitionOptions;

        let store = Arc::new(InMemory::new());
        let store_url = ObjectStoreUrl::parse("memory:///")?;
        let table_path = Path::from("t");
        let blocker_path = Path::from("t/p=1");
        let dest_path = Path::from("t/p=1/part-0.parquet");
        let staged_id = Uuid::new_v4();
        let staged_path = staged_file_path(&table_path, &WRITE_ID, &staged_id);

        store
            .put(&blocker_path, b"old-backup".as_slice().into())
            .await?;
        store
            .put(&staged_path, b"new-data".as_slice().into())
            .await?;

        let commit = WriteCommit {
            publisher: Publisher::Rename {
                store: Arc::clone(&store) as Arc<dyn ObjectStore>,
            },
            table_path: table_path.clone(),
            write_id: WRITE_ID,
            overwrite: FileWriteOverwriteMode::Full,
            write_success_file: true,
            local_fs_root: false,
            cache_invalidation: None,
            runtime: RuntimeHandle::current(),
        };
        let context = Arc::new(TaskContext::default());
        context.runtime_env().register_object_store(
            store_url.as_ref(),
            Arc::clone(&store) as Arc<dyn ObjectStore>,
        );

        let mut stores = BTreeMap::new();
        stores.insert(
            store_url.clone(),
            Arc::clone(&store) as Arc<dyn ObjectStore>,
        );
        let mut old_files = BTreeMap::new();
        old_files.insert(store_url.clone(), vec![blocker_path]);
        let prepared = PreparedCatalogCommit {
            destinations: vec![(store_url.clone(), dest_path.clone())],
            stores,
            old_files,
            has_success_file: false,
            replace_table: None,
            to_create: vec![CreateFilePartitionOptions {
                values: vec!["1".to_string()],
                location: Some("memory:///t/p=1".to_string()),
                expected_options: vec![],
            }],
            to_drop: vec![],
            catalog_table: vec!["glue".into(), "db".into(), "t".into()],
        };
        let staged = vec![StagedFile {
            location: dest_path.clone(),
            size: 8,
            num_rows: 1,
            publish: Publish::Rename(staged_id),
        }];

        let Err(err) = commit
            .commit_files_with_catalog(context, store_url, staged, true, prepared)
            .await
        else {
            return internal_err!("missing catalog manager should fail partition synchronization");
        };
        assert!(
            err.to_string()
                .contains("catalog partition metadata could not be synchronized"),
            "unexpected error: {err}"
        );

        let objects: Vec<Path> = store
            .list(Some(&table_path))
            .map_ok(|meta| meta.location)
            .try_collect()
            .await?;
        let backups: Vec<&Path> = objects
            .iter()
            .filter(|loc| {
                loc.filename()
                    .is_some_and(|name| is_staged_name_of_write(name, &WRITE_ID))
            })
            .collect();
        assert_eq!(backups.len(), 1, "moved-aside backup must be preserved");
        let backup_bytes = store.get(backups[0]).await?.bytes().await?;
        assert_eq!(backup_bytes.as_ref(), b"old-backup");
        Ok(())
    }

    fn task_context_with_listing_cache(
        object_store_url: &ObjectStoreUrl,
        store: Arc<dyn ObjectStore>,
        cache: Arc<MokaFileListingCache>,
    ) -> Result<Arc<TaskContext>> {
        let cache_config = CacheManagerConfig::default()
            .with_list_files_cache(Some(Arc::clone(&cache) as Arc<ListFilesCache>));
        let runtime_env = RuntimeEnvBuilder::new()
            .with_cache_manager(cache_config)
            .build_arc()?;
        runtime_env.register_object_store(object_store_url.as_ref(), store);
        let session_config = SessionConfig::new().with_extension(cache);
        Ok(Arc::new(TaskContext::new(
            None,
            "sess-1".to_string(),
            session_config,
            HashMap::new(),
            HashMap::new(),
            HashMap::new(),
            HashMap::new(),
            runtime_env,
        )))
    }

    fn put_listing_cache_entry(
        cache: &MokaFileListingCache,
        listing_url: &ListingTableUrl,
        path: &str,
    ) -> TableScopedPath {
        let key = TableScopedPath {
            table: Some(listing_table_ref(listing_url, "sess-1")),
            path: Path::from(path),
        };
        cache.put(&key, CachedFileList::new(vec![]));
        key
    }

    #[tokio::test]
    async fn test_commit_exec_invalidates_listing_cache_on_failed_publish_and_panic() -> Result<()>
    {
        let memory_url = ObjectStoreUrl::parse("memory://")?;
        let memory_listing = ListingTableUrl::parse("memory:///")?;

        // Failed `publish` (injected RENAME error) still invalidates overlapping prefixes.
        let write = TestWrite::new(Mode::Rename);
        let cache = Arc::new(MokaFileListingCache::new(None, None));
        let ctx = task_context_with_listing_cache(
            &memory_url,
            Arc::clone(&write.store) as Arc<dyn ObjectStore>,
            Arc::clone(&cache),
        )?;
        let hit_key = put_listing_cache_entry(&cache, &memory_listing, "table");
        let sibling_key = put_listing_cache_entry(&cache, &memory_listing, "table_other");

        let staged = write.stage("table/a.parquet").await?;
        write.store.fail("RENAME", 0);
        let input = TestInput::new(vec![vec![staged]], End::Ends);
        assert!(
            count(commit_exec(&input, false)?.execute(0, ctx)?)
                .await
                .is_err()
        );
        assert!(!cache.contains_key(&hit_key));
        assert!(cache.contains_key(&sibling_key));

        // Panic inside the spawned commit task still invalidates via `ListingCacheGuard`.
        let sweep_store = InstrumentedSweepStore::new();
        sweep_store
            .panic_on_next_list
            .store(true, std::sync::atomic::Ordering::SeqCst);
        let panic_cache = Arc::new(MokaFileListingCache::new(None, None));
        let panic_hit = put_listing_cache_entry(&panic_cache, &memory_listing, "table");
        let panic_sibling = put_listing_cache_entry(&panic_cache, &memory_listing, "table_other");
        let panic_ctx = task_context_with_listing_cache(
            &memory_url,
            Arc::clone(&sweep_store) as Arc<dyn ObjectStore>,
            Arc::clone(&panic_cache),
        )?;
        let commit = WriteCommit {
            publisher: Publisher::Rename {
                store: Arc::clone(&sweep_store) as Arc<dyn ObjectStore>,
            },
            table_path: Path::from("table"),
            write_id: WRITE_ID,
            overwrite: FileWriteOverwriteMode::None,
            write_success_file: false,
            local_fs_root: false,
            cache_invalidation: ListingCacheInvalidation::new(
                &panic_ctx,
                memory_url,
                Path::from("table"),
            ),
            runtime: RuntimeHandle::current(),
        };
        assert!(commit.commit_files(vec![], true).await.is_err());
        assert!(!panic_cache.contains_key(&panic_hit));
        assert!(panic_cache.contains_key(&panic_sibling));
        Ok(())
    }
}
