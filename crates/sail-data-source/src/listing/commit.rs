// SPDX-License-Identifier: Apache-2.0

use std::borrow::Cow;
use std::collections::{HashMap, HashSet};
use std::fmt::Formatter;
use std::sync::atomic::{AtomicBool, AtomicU8, Ordering};
use std::sync::{Arc, LazyLock, Mutex, PoisonError};

use datafusion::arrow::array::{
    Array, ArrayRef, BooleanArray, ListBuilder, RecordBatch, StringBuilder, UInt64Array,
    new_null_array,
};
use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use datafusion::common::tree_node::{TreeNode, TreeNodeRecursion};
use datafusion::execution::cache::cache_manager::ListFilesCache;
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
    DataFusionError, Result, exec_datafusion_err, exec_err, internal_datafusion_err, internal_err,
};
use futures::future::BoxFuture;
use futures::{FutureExt, StreamExt, TryStreamExt, stream};
use object_store::path::Path;
use object_store::{ObjectStore, ObjectStoreExt, PutPayload};
use sail_common_datafusion::error::{CommitStateUnknownError, NonRetryableError};
use sail_common_datafusion::extension::{EagerShuffleRead, task_context_with_extension};
use uuid::Uuid;

use crate::listing::staging::{
    Publish, Publisher, StagedFile, has_io_error_kind, is_not_a_directory, is_staged_name,
    is_staged_name_of_write, local_path_is_non_dir, staged_file_path, staging_dir,
};

/// The name of the empty file that marks a completed write.
const SUCCESS_FILE_NAME: &str = "_SUCCESS";

/// Maximum number of rows in a single `RecordBatch` emitted by a writer task.
pub(crate) const WRITER_OUTPUT_BATCH_ROWS: usize = 8_192;

/// Maximum variable-length byte payload (`location` + `rename_path` + `upload_id` + `parts`)
/// in a single `RecordBatch` emitted by a writer task.
pub(crate) const WRITER_OUTPUT_BATCH_BYTES: usize = 4 * 1024 * 1024;

const COMMIT_GATE_STAGING: u8 = 0;
const COMMIT_GATE_PUBLISHING: u8 = 1;
const COMMIT_GATE_ABORTED: u8 = 2;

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
            Field::new("rename_path", DataType::Utf8, true),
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
        Publish::Rename(staged) => staged.as_ref().len(),
        Publish::Multipart { upload_id, parts } => {
            upload_id.len() + parts.iter().map(|p| p.len() + 4).sum::<usize>()
        }
        Publish::Empty => 0,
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
    let mut rename_paths = StringBuilder::with_capacity(rows, rows * 64);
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
            Publish::Rename(staged) => {
                rename_paths.append_value(staged.as_ref());
                upload_ids.append_null();
                parts.append_null();
            }
            Publish::Multipart {
                upload_id,
                parts: part_ids,
            } => {
                rename_paths.append_null();
                upload_ids.append_value(upload_id);
                for part_id in part_ids {
                    parts.values().append_value(part_id);
                }
                parts.append(true);
            }
            Publish::Empty => {
                rename_paths.append_null();
                upload_ids.append_null();
                parts.append_null();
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
        Arc::new(rename_paths.finish()),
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
            rename_path,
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
        let rename_path = as_string_array(rename_path).map_err(invalid_writer_output)?;
        let upload_id = as_string_array(upload_id).map_err(invalid_writer_output)?;
        let parts = as_list_array(parts).map_err(invalid_writer_output)?;

        if partition.null_count() != 0
            || tasks.null_count() != 0
            || files.null_count() != 0
            || retried.null_count() != 0
            || size.null_count() != 0
            || num_rows.null_count() != 0
            || parts.values().null_count() != 0
        {
            return internal_err!("invalid output of a writer task: unexpected null");
        }

        let mut result = Ok(());
        for i in 0..batch.num_rows() {
            let decoded_file = if location.is_null(i) {
                if !rename_path.is_null(i)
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
                let publish = if !rename_path.is_null(i) && upload_id.is_null(i) && parts.is_null(i)
                {
                    Path::parse(rename_path.value(i))
                        .map_err(invalid_writer_output)
                        .and_then(|staged| {
                            if staged.filename().is_some_and(is_staged_name) {
                                Ok(Publish::Rename(staged))
                            } else {
                                internal_err!(
                                    "invalid output of a writer task: invalid staged rename path {staged}"
                                )
                            }
                        })
                } else if rename_path.is_null(i) && !upload_id.is_null(i) && !parts.is_null(i) {
                    let list = parts.value(i);
                    as_string_array(list.as_ref())
                        .map_err(invalid_writer_output)
                        .map(|arr| Publish::Multipart {
                            upload_id: upload_id.value(i).to_string(),
                            parts: (0..arr.len()).map(|j| arr.value(j).to_string()).collect(),
                        })
                } else if rename_path.is_null(i)
                    && upload_id.is_null(i)
                    && parts.is_null(i)
                    && size.value(i) == 0
                {
                    Ok(Publish::Empty)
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
pub(crate) async fn delete_files(store: &Arc<dyn ObjectStore>, files: Vec<Path>) -> Result<()> {
    let mut deleted = store.delete_stream(stream::iter(files.into_iter().map(Ok)).boxed());
    let mut result = Ok(());
    while let Some(file) = deleted.next().await {
        match file {
            Ok(_) | Err(object_store::Error::NotFound { .. }) => {}
            Err(e) if is_not_a_directory(&e) => {}
            Err(e) => result = result.and(Err(e.into())),
        }
    }
    result
}

/// Runs the work that makes a write visible in a task of its own, which is
/// not canceled when the caller is. The state of the write is unknown if
/// the task does not end.
async fn run_to_end(work: impl Future<Output = Result<()>> + Send + 'static) -> Result<()> {
    match tokio::spawn(work).await {
        Ok(result) => result,
        Err(e) => Err(commit_state_unknown(
            "the task that publishes the files of the write has not ended",
            DataFusionError::External(Box::new(e)),
        )),
    }
}

async fn remove_prefix_objects(store: &Arc<dyn ObjectStore>, prefix: &Path) {
    let mut locations = Vec::new();
    let mut objects = store.list(Some(prefix));
    while let Some(item) = objects.next().await {
        match item {
            Ok(meta) => locations.push(meta.location),
            Err(object_store::Error::NotFound { .. }) => return,
            Err(e) => {
                log::warn!("failed to list objects under {prefix}: {e}");
                return;
            }
        }
    }
    if locations.is_empty() {
        return;
    }
    if let Err(e) = delete_files(store, locations).await {
        log::warn!("failed to remove objects under {prefix}: {e}");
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

#[derive(Clone)]
struct ListingCacheInvalidation {
    cache: Arc<ListFilesCache>,
    object_store_url: ObjectStoreUrl,
    session_id: String,
}

impl std::fmt::Debug for ListingCacheInvalidation {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ListingCacheInvalidation")
            .field("object_store_url", &self.object_store_url)
            .field("session_id", &self.session_id)
            .finish_non_exhaustive()
    }
}

/// The commit of a write: the work that makes the staged files of the writer
/// tasks visible, or that removes them.
#[derive(Debug, Clone)]
struct WriteCommit {
    publisher: Publisher,
    table_path: Path,
    write_id: Uuid,
    /// Whether the write replaces the content of the table directory.
    overwrite: bool,
    /// Whether the `_SUCCESS` file is written.
    write_success_file: bool,
    /// Listing cache invalidation scope when a listing cache is configured on the runtime.
    cache_invalidation: Option<ListingCacheInvalidation>,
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
        let _ =
            tokio::spawn(async move { publisher.abort_all(&table_path, &write_id, &files).await })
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
        if self.publisher.is_local_fs_root() && local_path_is_non_dir(&self.table_path) {
            return Ok((vec![self.table_path.clone()], false));
        }
        let own: HashSet<&Path> = files.iter().map(|file| &file.location).collect();
        let success_file = self.table_path.clone().join(SUCCESS_FILE_NAME);
        let mut has_success_file = false;
        let mut locations = vec![];
        let mut objects = self.publisher.store().list(Some(&self.table_path));
        loop {
            match objects.try_next().await {
                Ok(Some(object)) => {
                    if object.location == success_file {
                        has_success_file = true;
                    } else if !object.location.filename().is_some_and(is_staged_name)
                        && !own.contains(&object.location)
                    {
                        locations.push(object.location);
                    }
                }
                Ok(None) => break,
                Err(e) if is_not_a_directory(&e) => {
                    return Ok((vec![self.table_path.clone()], false));
                }
                Err(e) => return Err(e.into()),
            }
        }
        Ok((locations, has_success_file))
    }

    /// Moves aside any existing object in `old_content` at `table_path` itself or
    /// whose path is a parent directory of a file in `files` when publishing by rename.
    ///
    /// On a file system, a regular file at `table` or `table/p=1` blocks creating
    /// `table/...` or `table/p=1/part-0.parquet`. Renaming the blocker to a hidden
    /// staged path before `publish_files` lets the new directory be created, replaces
    /// the entry in `old_content` so step 3 deletes the staged-aside file rather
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
        let mut moved = vec![];
        for old in old_content.iter_mut() {
            let aside_dir = if *old == self.table_path {
                self.table_path.parent()
            } else if ancestors.contains(old.as_ref()) {
                Some(self.table_path.clone())
            } else {
                None
            };
            if let Some(dir) = aside_dir {
                let aside = staged_file_path(&dir, &self.write_id, &Uuid::new_v4());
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
        for dir in dirs {
            if let Ok(obj_path) = Path::parse(dir)
                && let Ok(fs_path) = local.path_to_filesystem(&obj_path)
            {
                let _ = tokio::fs::remove_dir(fs_path).await;
            }
        }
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
        let mut result: Result<()> = Ok(());
        let mut unmended = vec![];
        for (original, aside) in moved_aside.into_iter().rev() {
            let mut outcome = store.rename(&aside, &original).await;
            if let Err(e) = &outcome
                && self.publisher.is_local_fs_root()
                && has_io_error_kind(e, std::io::ErrorKind::IsADirectory)
            {
                self.remove_empty_local_dirs(files, &original).await;
                outcome = store.rename(&aside, &original).await;
            }
            if let Err(e) = outcome {
                result = result.and(Err(e.into()));
                unmended.push(aside);
            }
        }
        if !unmended.is_empty() {
            let _ = delete_files(store, unmended).await;
        }
        result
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
            if !self.overwrite {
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

        let failed = self
            .publisher
            .publish_all(&self.table_path, &self.write_id, &files)
            .await;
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

    /// Removes the staged objects of the write from the table directory (and its
    /// parent directory when a root non-directory blocker on `file:///` caused
    /// parent-directory staging).
    ///
    /// This runs after publication when a distributed write has retried at least
    /// one writer task, cleaning up objects from earlier attempts whose process
    /// was stopped before removing its own files.
    async fn remove_leftover(&self, also_parent: bool) {
        let Publisher::Rename { store, .. } = &self.publisher else {
            return;
        };
        remove_leftover_objects(store, &self.table_path, &self.write_id).await;
        if also_parent && let Some(parent) = self.table_path.parent() {
            remove_leftover_objects(store, &parent, &self.write_id).await;
        }
    }

    async fn commit_files(&self, files: Vec<StagedFile>, any_retried: bool) -> Result<()> {
        let commit = self.clone();
        let staged_in_parent = any_retried
            && commit.publisher.is_local_fs_root()
            && (local_path_is_non_dir(&commit.table_path)
                || files.iter().any(|f| {
                    matches!(&f.publish, Publish::Rename(p) if !p.prefix_matches(&commit.table_path))
                }));
        run_to_end(async move {
            let result = commit.clone().publish(files).await;
            if any_retried {
                commit.remove_leftover(staged_in_parent).await;
            }
            if let Some(inv) = &commit.cache_invalidation {
                sail_cache::scope::invalidate_listing_cache_prefix(
                    inv.cache.as_ref(),
                    &inv.object_store_url,
                    &inv.session_id,
                    &commit.table_path,
                );
            }
            result
        })
        .await
        .map_err(NonRetryableError::wrap)
    }
}

/// Returns the error of a commit that has changed the table directory and
/// that has not completed. The client of the write receives the error, and nothing
/// attempts the write again.
fn commit_state_unknown(message: impl Into<String>, source: DataFusionError) -> DataFusionError {
    DataFusionError::External(Box::new(CommitStateUnknownError::with_source(
        message.into(),
        source,
    )))
}

#[derive(Debug)]
pub(crate) struct WriteCommitGates(HashMap<Uuid, Arc<AtomicU8>>);

impl WriteCommitGates {
    pub(crate) fn begin_publish(context: &TaskContext, write_id: &Uuid) -> Result<()> {
        let Some(gates) = context.session_config().get_extension::<Self>() else {
            return Ok(());
        };
        let Some(gate) = gates.0.get(write_id) else {
            return Ok(());
        };
        match gate.compare_exchange(
            COMMIT_GATE_STAGING,
            COMMIT_GATE_PUBLISHING,
            Ordering::AcqRel,
            Ordering::Acquire,
        ) {
            Ok(_) => Ok(()),
            Err(COMMIT_GATE_ABORTED) => Err(NonRetryableError::wrap(exec_datafusion_err!(
                "the write is canceled"
            ))),
            Err(_) => Err(NonRetryableError::wrap(internal_datafusion_err!(
                "write {write_id} has already started publishing"
            ))),
        }
    }
}

#[derive(Debug)]
struct InProcessWriteState<T> {
    closed: bool,
    files: Vec<T>,
}

impl<T> Default for InProcessWriteState<T> {
    fn default() -> Self {
        Self {
            closed: false,
            files: Vec::new(),
        }
    }
}

/// Shared state for a single write's in-process files (`local` mode).
#[derive(Debug)]
pub(crate) struct InProcessWriteFiles<T = StagedFile>(Arc<Mutex<InProcessWriteState<T>>>);

impl<T> Clone for InProcessWriteFiles<T> {
    fn clone(&self) -> Self {
        Self(Arc::clone(&self.0))
    }
}

impl<T> Default for InProcessWriteFiles<T> {
    fn default() -> Self {
        Self(Arc::new(Mutex::new(InProcessWriteState::default())))
    }
}

impl<T> InProcessWriteFiles<T> {
    fn state(&self) -> std::sync::MutexGuard<'_, InProcessWriteState<T>> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Moves the files of an outgoing writer batch into this shared registry
    /// before the writer task disarms its own guard, or returns an error without taking
    /// any slot if the commit abandon guard has already closed the write.
    pub(crate) fn take_from_slots(&self, slots: &mut [Option<T>]) -> Result<()> {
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

    pub(crate) fn close_and_clear(&self) {
        let mut state = self.state();
        state.closed = true;
        state.files = Vec::new();
    }

    pub(crate) fn close_and_take(&self) -> Vec<T> {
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

    fn attach(context: &TaskContext, write_id: Uuid) -> (Arc<TaskContext>, InProcessWriteFiles) {
        let shared = InProcessWriteFiles::default();
        let mut map = context
            .session_config()
            .get_extension::<Self>()
            .map(|ext| ext.0.clone())
            .unwrap_or_default();
        map.insert(write_id, shared.clone());
        let context = task_context_with_extension(context, Arc::new(Self(map)));
        let context = task_context_with_extension(&context, Arc::new(EagerShuffleRead));
        (context, shared)
    }
}

#[derive(Debug, Clone, Copy)]
enum CleanupTarget {
    /// Listing table write on a rename store: delete only `_staged-<write_id>-*`
    /// in `table_path` (or its parent directory when `table_path` is a non-directory
    /// on `file:///`).
    StagedOfWrite { write_id: Uuid, local_fs_root: bool },
    /// Private checkpoint relation prefix: delete all objects under `table_path`.
    Prefix,
}

/// Removes leftover uncommitted objects when a distributed write or checkpoint job
/// fails or is canceled before its commit operator publishes.
#[derive(Debug, Clone)]
pub struct AbortedWriteCleanup {
    store: Arc<dyn ObjectStore>,
    table_path: Path,
    target: CleanupTarget,
    gate: Arc<AtomicU8>,
    initial_sweep_done: Arc<AtomicBool>,
}

impl AbortedWriteCleanup {
    /// Extracts cleanup targets for any [`FileWriteCommitExec`] (rename stores) or
    /// [`crate::remote_checkpoint::RemoteCheckpointCommitExec`] (all stores) nodes in `plan`,
    /// attaching shared publish gates to the returned [`TaskContext`] when non-empty.
    pub fn from_plan(
        plan: &Arc<dyn ExecutionPlan>,
        context: &Arc<TaskContext>,
    ) -> Result<(Arc<TaskContext>, Vec<Self>)> {
        let mut cleanups = Vec::new();
        let mut gates = HashMap::new();
        plan.apply(|node| {
            if let Some(write) = node.downcast_ref::<FileWriteCommitExec>() {
                if let Publisher::Rename {
                    store,
                    local_fs_root,
                } = Publisher::try_new(context, &write.object_store_url)?
                {
                    let gate = gates
                        .entry(write.write_id)
                        .or_insert_with(|| Arc::new(AtomicU8::new(COMMIT_GATE_STAGING)))
                        .clone();
                    cleanups.push(Self {
                        store,
                        table_path: write.table_path.clone(),
                        target: CleanupTarget::StagedOfWrite {
                            write_id: write.write_id,
                            local_fs_root,
                        },
                        gate,
                        initial_sweep_done: Arc::new(AtomicBool::new(false)),
                    });
                }
            } else if let Some(checkpoint) =
                node.downcast_ref::<crate::remote_checkpoint::RemoteCheckpointCommitExec>()
            {
                let store = context
                    .runtime_env()
                    .object_store(checkpoint.object_store_url())?;
                let gate = gates
                    .entry(checkpoint.write_id())
                    .or_insert_with(|| Arc::new(AtomicU8::new(COMMIT_GATE_STAGING)))
                    .clone();
                cleanups.push(Self {
                    store,
                    table_path: checkpoint.prefix().clone(),
                    target: CleanupTarget::Prefix,
                    gate,
                    initial_sweep_done: Arc::new(AtomicBool::new(false)),
                });
            }
            Ok(TreeNodeRecursion::Continue)
        })?;
        let context = if cleanups.is_empty() {
            Arc::clone(context)
        } else {
            task_context_with_extension(context, Arc::new(WriteCommitGates(gates)))
        };
        Ok((context, cleanups))
    }

    /// Returns whether the initial post-`CloseJob` directory sweep has started.
    pub fn initial_sweep_done(&self) -> bool {
        self.initial_sweep_done.load(Ordering::Acquire)
    }

    /// Atomically marks the write as aborted unless publication has already started.
    /// Returns `true` when leftover uncommitted objects should be swept.
    pub fn mark_aborted(&self) -> bool {
        matches!(
            self.gate.compare_exchange(
                COMMIT_GATE_STAGING,
                COMMIT_GATE_ABORTED,
                Ordering::AcqRel,
                Ordering::Acquire,
            ),
            Ok(_) | Err(COMMIT_GATE_ABORTED)
        )
    }

    /// Spawns a detached task that removes leftover uncommitted objects of this
    /// write or checkpoint unless publication has already started.
    pub fn run(&self) -> BoxFuture<'static, ()> {
        if !self.mark_aborted() {
            return std::future::ready(()).boxed();
        }
        self.initial_sweep_done.store(true, Ordering::Release);
        let store = Arc::clone(&self.store);
        let table_path = self.table_path.clone();
        let target = self.target;
        async move {
            let _ = tokio::spawn(async move {
                match target {
                    CleanupTarget::StagedOfWrite {
                        write_id,
                        local_fs_root,
                    } => {
                        let dir = staging_dir(local_fs_root, &table_path);
                        remove_leftover_objects(&store, &dir, &write_id).await;
                    }
                    CleanupTarget::Prefix => {
                        remove_prefix_objects(&store, &table_path).await;
                    }
                }
            })
            .await;
        }
        .boxed()
    }
}

struct CommitAbandonGuard {
    publisher: Publisher,
    table_path: Path,
    write_id: Uuid,
    files: Vec<StagedFile>,
    in_process: InProcessWriteFiles,
    armed: bool,
}

impl CommitAbandonGuard {
    fn new(
        publisher: Publisher,
        table_path: Path,
        write_id: Uuid,
        in_process: InProcessWriteFiles,
    ) -> Self {
        Self {
            publisher,
            table_path,
            write_id,
            files: Vec::new(),
            in_process,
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
        files
    }

    async fn abort_abandoned(&mut self) {
        let files = self.take_abandoned();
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
        let _ =
            tokio::spawn(async move { publisher.abort_all(&table_path, &write_id, &files).await })
                .await;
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
        let publisher = self.publisher.clone();
        let table_path = self.table_path.clone();
        let write_id = self.write_id;
        match tokio::runtime::Handle::try_current() {
            Ok(runtime) => {
                runtime.spawn(async move {
                    log::warn!(
                        "removing {} staged files of the write {} to {}, which are not published",
                        files.len(),
                        write_id,
                        table_path
                    );
                    publisher.abort_all(&table_path, &write_id, &files).await;
                });
            }
            Err(e) => log::warn!(
                "{} staged files of the write {} to {} are not removed: {e}",
                files.len(),
                write_id,
                table_path
            ),
        }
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
    /// Whether the write replaces the content of the table directory.
    overwrite: bool,
    /// Whether the `_SUCCESS` file is written.
    write_success_file: bool,
    properties: Arc<PlanProperties>,
}

impl FileWriteCommitExec {
    pub fn new(
        input: Arc<dyn ExecutionPlan>,
        object_store_url: ObjectStoreUrl,
        table_path: Path,
        write_id: Uuid,
    ) -> Self {
        let properties = Arc::new(
            PlanProperties::new(
                EquivalenceProperties::new(count_schema()),
                Partitioning::UnknownPartitioning(1),
                EmissionType::Final,
                Boundedness::Bounded,
            )
            .with_evaluation_type(EvaluationType::Eager)
            .with_scheduling_type(SchedulingType::Cooperative),
        );
        Self {
            input,
            object_store_url,
            table_path,
            write_id,
            overwrite: false,
            write_success_file: true,
            properties,
        }
    }

    /// Sets whether the write replaces the content of the table directory.
    pub fn with_overwrite(mut self, overwrite: bool) -> Self {
        self.overwrite = overwrite;
        self
    }

    pub fn overwrite(&self) -> bool {
        self.overwrite
    }

    /// Sets whether the `_SUCCESS` file is written when the write is completed.
    pub fn with_success_file(mut self, write_success_file: bool) -> Self {
        self.write_success_file = write_success_file;
        self
    }

    pub fn write_success_file(&self) -> bool {
        self.write_success_file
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
        let cache_invalidation = context
            .runtime_env()
            .cache_manager
            .get_list_files_cache()
            .map(|cache| ListingCacheInvalidation {
                cache,
                object_store_url: self.object_store_url.clone(),
                session_id: context.session_id().to_string(),
            });
        Ok(WriteCommit {
            publisher,
            table_path: self.table_path.clone(),
            write_id: self.write_id,
            overwrite: self.overwrite,
            write_success_file: self.write_success_file,
            cache_invalidation,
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
        if self.overwrite {
            write!(f, ", overwrite")?;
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
            .with_overwrite(self.overwrite)
            .with_success_file(self.write_success_file),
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
        let (input_context, in_process) = InProcessStagedFiles::attach(&context, commit.write_id);
        let input = self.input.execute(0, input_context)?;
        let schema = self.schema();
        let output = stream::once(async move {
            // Declare `guard` before `input` so `input` drops first on cancellation
            // or error, stopping any in-process writer tasks before `guard` aborts
            // already-received staged files.
            let mut guard = CommitAbandonGuard::new(
                commit.publisher.clone(),
                commit.table_path.clone(),
                commit.write_id,
                in_process,
            );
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
            if let Some(e) = read_error {
                guard.abort_abandoned().await;
                return Err(e);
            }
            let (count, any_retried) = match outputs.finish().and_then(|res| {
                WriteCommitGates::begin_publish(&context, &commit.write_id).map(|()| res)
            }) {
                Ok(res) => res,
                Err(e) => {
                    guard.abort_abandoned().await;
                    return Err(e);
                }
            };
            let files = guard.disarm();
            commit.commit_files(files, any_retried).await?;
            count_batch(count)
        });
        Ok(Box::pin(RecordBatchStreamAdapter::new(schema, output)))
    }
}

#[cfg(test)]
mod tests {
    use bytes::Bytes;
    use datafusion::arrow::array::StringArray;
    use datafusion::prelude::SessionConfig;
    use futures::stream::BoxStream;
    use object_store::multipart::MultipartStore;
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
                overwrite,
                write_success_file: self.success_file,
                cache_invalidation: None,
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
                publish: Publish::Rename(staged_file_path(&table, &WRITE_ID, &Uuid::from_u128(9))),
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
            StagedFile {
                location: Path::from("table/empty.csv"),
                size: 0,
                num_rows: 0,
                publish: Publish::Empty,
            },
        ];

        // Interleaved multi-batch output across 3 partitions (including an empty partition
        // and a retried partition split across two batches).
        let slots: Vec<Option<StagedFile>> = files.iter().cloned().map(Some).collect();
        let p0_b0 = writer_files_batch(&table, 0, 3, 2, false, &slots[..1])?;
        let p1_empty = writer_empty_batch(1, 3, false)?;
        let p2_only = writer_files_batch(&table, 2, 3, 2, true, &slots[2..4])?;
        let p0_b1 = writer_files_batch(&table, 0, 3, 2, false, &slots[1..2])?;

        let mut outputs = WriterOutputs::default();
        let mut decoded = Vec::new();
        for batch in [&p0_b0, &p1_empty, &p2_only, &p0_b1] {
            outputs.add_batch(&table, batch, &mut decoded)?;
        }
        assert_eq!(outputs.finish()?, (10, true));
        assert_eq!(
            decoded,
            vec![
                files[0].clone(),
                files[2].clone(),
                files[3].clone(),
                files[1].clone()
            ]
        );

        // Root table directory (empty `table_path`) round-trips cleanly.
        let root = Path::default();
        let root_file = StagedFile {
            location: Path::from("p=1/b c%.parquet"),
            size: 7,
            num_rows: 8,
            publish: Publish::Rename(staged_file_path(&root, &WRITE_ID, &Uuid::from_u128(11))),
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
            publish: Publish::Rename(staged_file_path(&table, &WRITE_ID, &Uuid::from_u128(1))),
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

        // `AbortedWriteCleanup` sweeps only own `write_id` `_staged-*` objects on `Rename` stores,
        // is empty on `Multipart` stores, and coordinates atomically with `WriteCommitGates`.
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
            let plan: Arc<dyn ExecutionPlan> = Arc::new(commit_exec(&input, false)?);
            let base_ctx = write.context()?;
            let (_ctx, cleanups) = AbortedWriteCleanup::from_plan(&plan, &base_ctx)?;
            match mode {
                Mode::Multipart => assert!(cleanups.is_empty()),
                Mode::Rename => {
                    assert_eq!(cleanups.len(), 1);
                    cleanups[0].run().await;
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

        // Gate check 1: once `begin_publish` wins, `AbortedWriteCleanup::run()` is a no-op.
        let write = TestWrite::new(Mode::Rename);
        let staged = write.stage("table/a.parquet").await?;
        let input = TestInput::new(vec![vec![staged]], End::Ends);
        let plan: Arc<dyn ExecutionPlan> = Arc::new(commit_exec(&input, false)?);
        let (gated_ctx, cleanups) = AbortedWriteCleanup::from_plan(&plan, &write.context()?)?;
        WriteCommitGates::begin_publish(&gated_ctx, &WRITE_ID)?;
        cleanups[0].run().await;
        assert_eq!(write.store.objects().await?, vec!["table/_staged-*"]);

        // Gate check 2: once `AbortedWriteCleanup::run()` wins, `begin_publish` rejects publication
        // and `FileWriteCommitExec` removes received staged files without publishing.
        let write = TestWrite::new(Mode::Rename);
        let staged = write.stage("table/a.parquet").await?;
        let input = TestInput::new(vec![vec![staged]], End::Ends);
        let exec = commit_exec(&input, false)?;
        let plan: Arc<dyn ExecutionPlan> = Arc::new(exec.clone());
        let (gated_ctx, cleanups) = AbortedWriteCleanup::from_plan(&plan, &write.context()?)?;
        cleanups[0].run().await;
        let result = count(exec.execute(0, gated_ctx)?).await;
        assert!(matches!(&result, Err(e) if e.to_string().contains("the write is canceled")));
        write.store.wait_for(&[]).await?;
        assert_eq!(write.store.count("RENAME"), 0);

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
                local_fs_root: true,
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
                        root_names.iter().all(|name| !is_staged_name(name)),
                        "{root_names:?}"
                    );
                };

                // Zero files published on `append` (`chmod 0000`).
                let a = stage_local(&publisher, &table, "p=2/a.parquet", "new-a").await?;
                let err = match local_commit(&publisher, &table, WRITE_ID, false)
                    .commit_files(vec![a], false)
                    .await
                {
                    Err(e) => e,
                    Ok(()) => return internal_err!("append into 0000 directory must fail"),
                };
                assert!(!is_state_unknown(&err), "{err}");
                assert_intact();

                // Partial publish on `append` (`p=1` published & undone, `p=2` `chmod 0000`).
                let a = stage_local(&publisher, &table, "p=1/a.parquet", "new-a").await?;
                let b = stage_local(&publisher, &table, "p=2/b.parquet", "new-b").await?;
                let err = match local_commit(&publisher, &table, WRITE_ID, false)
                    .commit_files(vec![a, b], false)
                    .await
                {
                    Err(e) => e,
                    Ok(()) => return internal_err!("partial append into 0000 directory must fail"),
                };
                assert!(!is_state_unknown(&err), "{err}");
                assert_intact();

                // Partial publish on `overwrite` (`chmod 0444` allows `list_old_content` on
                // empty `p=2` while denying `rename` and `remove_file` inside `p=2`).
                std::fs::set_permissions(&p2_fs, std::fs::Permissions::from_mode(0o444))?;
                let a = stage_local(&publisher, &table, "p=1/a.parquet", "new-a").await?;
                let b = stage_local(&publisher, &table, "p=2/b.parquet", "new-b").await?;
                let err = match local_commit(&publisher, &table, WRITE_ID, true)
                    .commit_files(vec![a, b], false)
                    .await
                {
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

    async fn stage_local(
        publisher: &Publisher,
        table: &Path,
        rel: &str,
        data: &'static str,
    ) -> Result<StagedFile> {
        let location = resolve_location(table, rel)?;
        let mut upload = publisher.upload(table, &WRITE_ID, location.clone(), 4, 2);
        upload.put(Bytes::from_static(data.as_bytes())).await?;
        let publish = upload.finish().await?;
        Ok(StagedFile {
            location,
            size: data.len() as u64,
            num_rows: 1,
            publish,
        })
    }

    fn local_commit(
        publisher: &Publisher,
        table: &Path,
        write_id: Uuid,
        overwrite: bool,
    ) -> WriteCommit {
        WriteCommit {
            publisher: publisher.clone(),
            table_path: table.clone(),
            write_id,
            overwrite,
            write_success_file: true,
            cache_invalidation: None,
        }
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
            local_fs_root: true,
        };
        let table = Path::from_filesystem_path(dir.path())
            .map_err(|e| internal_datafusion_err!("invalid directory path: {e}"))?;
        let success = resolve_location(&table, "_SUCCESS")?;
        let blocker = resolve_location(&table, "k=1")?;
        let existing = resolve_location(&table, "k=0/old.parquet")?;
        store.put(&success, PutPayload::default()).await?;
        store.put(&blocker, "blocker".into()).await?;
        store.put(&existing, "old".into()).await?;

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

        // 1. Append fails cleanly, deletes published siblings, and keeps `k=1` and `_SUCCESS`.
        let a = stage_local(&publisher, &table, "k=2/a.parquet", "new-a").await?;
        let b = stage_local(&publisher, &table, "k=1/b.parquet", "new-b").await?;
        let append_err = match local_commit(&publisher, &table, WRITE_ID, false)
            .commit_files(vec![a, b], false)
            .await
        {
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
        let b_ok = stage_local(&publisher, &table, "k=1/sub/b.parquet", "new-b").await?;
        let missing = stage_local(&publisher, &table, "k=2/missing.parquet", "gone").await?;
        if let Publish::Rename(staged) = &missing.publish {
            store.delete(staged).await?;
        }
        let partial_err = match local_commit(&publisher, &table, WRITE_ID, true)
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
        let a = stage_local(&publisher, &table, "k=2/a.parquet", "new-a").await?;
        let b = stage_local(&publisher, &table, "k=1/b.parquet", "new-b").await?;
        local_commit(&publisher, &table, WRITE_ID, true)
            .commit_files(vec![a, b], false)
            .await?;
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
            let mut guard = CommitAbandonGuard::new(
                commit.publisher.clone(),
                commit.table_path.clone(),
                commit.write_id,
                in_process,
            );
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
    async fn test_commit_on_local_filesystem_with_regular_file_at_table_root() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let store: Arc<dyn ObjectStore> = Arc::new(object_store::local::LocalFileSystem::new());
        let publisher = Publisher::Rename {
            store: Arc::clone(&store),
            local_fs_root: true,
        };
        let target_fs = dir.path().join("target");
        std::fs::write(&target_fs, b"root-blocker")?;
        let table = Path::from_filesystem_path(&target_fs)
            .map_err(|e| internal_datafusion_err!("invalid file path: {e}"))?;

        // 1. Overwrite that fails partway through restores `target` as a regular file.
        let ok_file = stage_local(&publisher, &table, "p=1/a.parquet", "new-a").await?;
        let missing = stage_local(&publisher, &table, "p=2/missing.parquet", "gone").await?;
        if let Publish::Rename(staged) = &missing.publish {
            store.delete(staged).await?;
        }
        let err = match local_commit(&publisher, &table, WRITE_ID, true)
            .commit_files(vec![ok_file, missing], false)
            .await
        {
            Err(e) => e,
            Ok(()) => return internal_err!("overwrite with missing staged file must fail"),
        };
        assert!(!is_state_unknown(&err), "{err}");
        assert!(target_fs.is_file());
        assert_eq!(std::fs::read(&target_fs)?, b"root-blocker");

        // 2. Non-empty overwrite atomically replaces the regular file with the table directory
        //    and sweeps parent leftovers when `any_retried` is true.
        let _orphan = stage_local(&publisher, &table, "p=9/orphan.parquet", "orphan").await?;
        let a = stage_local(&publisher, &table, "p=1/a.parquet", "new-a").await?;
        local_commit(&publisher, &table, WRITE_ID, true)
            .commit_files(vec![a], true)
            .await?;
        assert!(target_fs.is_dir());
        assert!(target_fs.join("_SUCCESS").is_file());
        assert_eq!(std::fs::read(target_fs.join("p=1/a.parquet"))?, b"new-a");
        let parent_entries: Vec<String> = std::fs::read_dir(dir.path())?
            .filter_map(|e| e.ok().and_then(|e| e.file_name().into_string().ok()))
            .collect();
        assert_eq!(parent_entries, vec!["target"]);

        // 3. Zero-row overwrite also replaces a root regular-file blocker with `target/_SUCCESS`.
        let target0_fs = dir.path().join("target_empty");
        std::fs::write(&target0_fs, b"empty-blocker")?;
        let table0 = Path::from_filesystem_path(&target0_fs)
            .map_err(|e| internal_datafusion_err!("invalid file path: {e}"))?;
        local_commit(&publisher, &table0, OTHER_WRITE_ID, true)
            .commit_files(vec![], false)
            .await?;
        assert!(target0_fs.is_dir());
        assert!(target0_fs.join("_SUCCESS").is_file());
        Ok(())
    }

    #[tokio::test]
    async fn test_commit_exec_invalidates_listing_cache_prefixes() -> Result<()> {
        use datafusion::datasource::listing::ListingTableUrl;
        use datafusion::execution::cache::cache_manager::{CacheManagerConfig, CachedFileList};
        use datafusion::execution::cache::{Cache, TableScopedPath};
        use datafusion::execution::runtime_env::RuntimeEnvBuilder;
        use sail_cache::file_listing_cache::MokaFileListingCache;
        use sail_cache::scope::listing_table_ref;

        let write = TestWrite::new(Mode::Rename);
        let cache = Arc::new(MokaFileListingCache::new(None, None));
        let cache_config = CacheManagerConfig::default()
            .with_file_statistics_cache(None)
            .with_list_files_cache(Some(Arc::clone(&cache) as Arc<ListFilesCache>));
        let runtime_env = RuntimeEnvBuilder::new()
            .with_cache_manager(cache_config)
            .build_arc()?;
        let url = ObjectStoreUrl::parse("memory://")?;
        runtime_env.register_object_store(
            url.as_ref(),
            Arc::clone(&write.store) as Arc<dyn ObjectStore>,
        );

        let session_id = "sess-1";
        let put_key = |sess: &str, p: &str| -> Result<TableScopedPath> {
            let suffix = if p.is_empty() {
                String::new()
            } else {
                format!("{p}/")
            };
            let listing = ListingTableUrl::parse(format!("memory:///{suffix}"))?;
            let key = TableScopedPath {
                table: Some(listing_table_ref(&listing, sess)),
                path: Path::from(p),
            };
            cache.put(&key, CachedFileList::new(vec![]));
            Ok(key)
        };
        let parent_key = put_key(session_id, "")?;
        let exact_key = put_key(session_id, "table")?;
        let child_key = put_key(session_id, "table/p=1")?;
        let sibling_key = put_key(session_id, "table_other")?;
        let other_sess_key = put_key("sess-2", "table")?;

        let staged = write.stage("table/a.parquet").await?;
        let input = TestInput::new(vec![vec![staged]], End::Ends);
        let plan = commit_exec(&input, false)?;
        let ctx = Arc::new(TaskContext::new(
            None,
            session_id.to_string(),
            SessionConfig::new(),
            HashMap::new(),
            HashMap::new(),
            HashMap::new(),
            HashMap::new(),
            runtime_env,
        ));
        assert_eq!(count(plan.execute(0, ctx)?).await?, vec![10]);
        assert!(!cache.contains_key(&parent_key));
        assert!(!cache.contains_key(&exact_key));
        assert!(!cache.contains_key(&child_key));
        assert!(cache.contains_key(&sibling_key));
        assert!(cache.contains_key(&other_sess_key));
        Ok(())
    }
}
