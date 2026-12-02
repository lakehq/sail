// SPDX-License-Identifier: Apache-2.0

use std::borrow::Cow;
use std::collections::HashSet;
use std::fmt::Formatter;
use std::io::Read;
use std::sync::Arc;

use datafusion::arrow::array::{Array, ArrayRef, RecordBatch, UInt64Array};
use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use datafusion::common::tree_node::{TreeNode, TreeNodeRecursion};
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
use datafusion_common::cast::as_uint64_array;
use datafusion_common::{DataFusionError, Result, exec_err, internal_datafusion_err, internal_err};
use futures::future::BoxFuture;
use futures::{FutureExt, StreamExt, TryStreamExt, stream};
use object_store::path::Path;
use object_store::{ObjectStore, ObjectStoreExt, PutPayload};
use sail_common::runtime::RuntimeHandle;
use sail_common_datafusion::error::CommitStateUnknownError;
use sail_common_datafusion::extension::{
    JobCommit, SessionExtensionAccessor, TaskCommitMessages, task_context_with_extension,
};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::listing::staging::{
    PUBLISH_CONCURRENCY, Publish, Publisher, StagedFile, is_staged_name, is_staged_name_of_write,
    staged_file_path,
};

/// The name of the empty file that marks a completed write.
const SUCCESS_FILE_NAME: &str = "_SUCCESS";

/// The uncompressed JSON byte size at which a writer task continues its file
/// list in another zstd-compressed commit message.
const COMMIT_MESSAGE_SIZE: usize = 4 * 1024 * 1024;

/// Fast zstd compression level for task commit payloads.
const COMMIT_MESSAGE_ZSTD_LEVEL: i32 = 1;

/// Upper bound on the decompressed byte size of a single commit message.
const MAX_COMMIT_MESSAGE_DECOMPRESSED_SIZE: usize = 256 * 1024 * 1024;

#[derive(Serialize)]
struct CommitFile<'a> {
    location: &'a str,
    size: u64,
    num_rows: u64,
    publish: &'a Publish,
}

#[derive(Deserialize)]
struct DecodedCommitFile<'a> {
    #[serde(borrow)]
    location: Cow<'a, str>,
    size: u64,
    num_rows: u64,
    publish: Publish,
}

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
            "invalid commit message of a writer task: file {location} is outside table directory {table_path}"
        ),
    }
}

fn resolve_location(table_path: &Path, relative: &str) -> Result<Path> {
    if relative.is_empty() || relative.starts_with('/') || relative.ends_with('/') {
        return internal_err!(
            "invalid commit message of a writer task: invalid relative path {relative:?}"
        );
    }
    let full: Cow<'_, str> = if table_path.as_ref().is_empty() {
        Cow::Borrowed(relative)
    } else {
        Cow::Owned(format!("{}/{relative}", table_path.as_ref()))
    };
    Path::parse(full.as_ref())
        .map_err(|e| internal_datafusion_err!("invalid commit message of a writer task: {e}"))
}

fn compress_commit_message(raw: &[u8]) -> Result<Vec<u8>> {
    zstd::stream::encode_all(raw, COMMIT_MESSAGE_ZSTD_LEVEL)
        .map_err(|e| internal_datafusion_err!("invalid commit message of a writer task: {e}"))
}

fn decompress_commit_message(
    message: &[u8],
    max_decompressed_size: usize,
    out: &mut Vec<u8>,
) -> Result<()> {
    out.clear();
    let decoder = zstd::stream::read::Decoder::with_buffer(message)
        .map_err(|e| internal_datafusion_err!("invalid commit message of a writer task: {e}"))?;
    decoder
        .take((max_decompressed_size + 1) as u64)
        .read_to_end(out)
        .map_err(|e| internal_datafusion_err!("invalid commit message of a writer task: {e}"))?;
    if out.len() > max_decompressed_size {
        return internal_err!(
            "invalid commit message of a writer task: decompressed message exceeds {max_decompressed_size} bytes"
        );
    }
    Ok(())
}

/// Builds the compressed commit messages of a writer task that has staged the
/// files under `table_path`. There is at least one message, and each contains a
/// zstd-compressed slice of the file list with `table_path`-relative locations.
pub(crate) fn commit_messages<'a>(
    table_path: &Path,
    files: impl IntoIterator<Item = &'a StagedFile>,
) -> Result<Vec<Vec<u8>>> {
    commit_messages_of_size(table_path, files, COMMIT_MESSAGE_SIZE)
}

fn commit_messages_of_size<'a>(
    table_path: &Path,
    files: impl IntoIterator<Item = &'a StagedFile>,
    size: usize,
) -> Result<Vec<Vec<u8>>> {
    let mut messages = vec![];
    let mut raw = vec![b'['];
    let mut entry = vec![];
    for file in files {
        entry.clear();
        let item = CommitFile {
            location: relative_location(table_path, &file.location)?,
            size: file.size,
            num_rows: file.num_rows,
            publish: &file.publish,
        };
        serde_json::to_writer(&mut entry, &item).map_err(|e| {
            internal_datafusion_err!("invalid commit message of a writer task: {e}")
        })?;
        if raw.len() > 1 {
            if raw.len() + entry.len() + 2 > size {
                raw.push(b']');
                messages.push(compress_commit_message(&raw)?);
                raw.clear();
                raw.push(b'[');
            } else {
                raw.push(b',');
            }
        }
        raw.extend_from_slice(&entry);
    }
    raw.push(b']');
    messages.push(compress_commit_message(&raw)?);
    Ok(messages)
}

/// Returns the staged files of the commit messages of writer tasks, consuming
/// each compressed message as it is decoded, and the error of the first message
/// that is invalid. The files of all valid messages are returned in any case,
/// so that they can be removed.
pub(crate) fn staged_files(
    table_path: &Path,
    messages: Vec<Vec<u8>>,
) -> (Vec<StagedFile>, Result<()>) {
    staged_files_with_limit(table_path, messages, MAX_COMMIT_MESSAGE_DECOMPRESSED_SIZE)
}

fn staged_files_with_limit(
    table_path: &Path,
    messages: Vec<Vec<u8>>,
    max_decompressed_size: usize,
) -> (Vec<StagedFile>, Result<()>) {
    let mut files = vec![];
    let mut raw = vec![];
    let mut result = Ok(());
    for message in messages {
        let decoded = decompress_commit_message(&message, max_decompressed_size, &mut raw)
            .and_then(|()| {
                drop(message);
                let items: Vec<DecodedCommitFile<'_>> =
                    serde_json::from_slice(&raw).map_err(|e| {
                        internal_datafusion_err!("invalid commit message of a writer task: {e}")
                    })?;
                items
                    .into_iter()
                    .map(|item| {
                        Ok(StagedFile {
                            location: resolve_location(table_path, &item.location)?,
                            size: item.size,
                            num_rows: item.num_rows,
                            publish: item.publish,
                        })
                    })
                    .collect::<Result<Vec<_>>>()
            });
        match decoded {
            Ok(chunk) => files.extend(chunk),
            Err(e) => result = result.and(Err(e)),
        }
    }
    (files, result)
}

fn has_io_error_kind(error: &object_store::Error, kind: std::io::ErrorKind) -> bool {
    let mut source = std::error::Error::source(error);
    while let Some(err) = source {
        if err
            .downcast_ref::<std::io::Error>()
            .is_some_and(|e| e.kind() == kind)
        {
            return true;
        }
        source = err.source();
    }
    false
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
async fn run_to_end(
    io: Option<tokio::runtime::Handle>,
    work: impl Future<Output = Result<()>> + Send + 'static,
) -> Result<()> {
    let task = match io {
        Some(io) => io.spawn(work),
        None => tokio::spawn(work),
    };
    match task.await {
        Ok(result) => result,
        Err(e) => Err(commit_state_unknown(
            "the task that publishes the files of the write has not ended",
            DataFusionError::External(Box::new(e)),
        )),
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
    /// Whether the store is the root local file system (`file:///`).
    local_fs_root: bool,
    io: Option<tokio::runtime::Handle>,
}

impl WriteCommit {
    fn spawn_detached<F>(&self, work: F) -> tokio::task::JoinHandle<F::Output>
    where
        F: Future + Send + 'static,
        F::Output: Send + 'static,
    {
        match &self.io {
            Some(io) => io.spawn(work),
            None => tokio::spawn(work),
        }
    }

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
        let mut objects = self.publisher.store().list(Some(&self.table_path));
        while let Some(object) = objects.try_next().await? {
            if object.location == success_file {
                has_success_file = true;
            } else if !object.location.filename().is_some_and(is_staged_name)
                && !own.contains(&object.location)
            {
                locations.push(object.location);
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
        let _ = match &self.io {
            Some(io) => io.spawn_blocking(work).await,
            None => tokio::task::spawn_blocking(work).await,
        };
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
                && self.local_fs_root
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
    /// This runs when the job of the write has ended, unless the job has
    /// succeeded with one attempt of each task. The objects that are left
    /// then are of the writer tasks that have not reported their files, since
    /// their process was stopped. The uploads of such a task to an object store
    /// with multipart uploads are not objects, and they stay open.
    async fn remove_leftover(&self) {
        let Publisher::Rename { store } = &self.publisher else {
            return;
        };
        let objects = match store.list_with_delimiter(Some(&self.table_path)).await {
            Ok(list) => list.objects,
            Err(object_store::Error::NotFound { .. }) => return,
            Err(e) => {
                log::warn!(
                    "failed to list the staged objects of the write {} to {}: {e}",
                    self.write_id,
                    self.table_path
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
                    .is_some_and(|name| is_staged_name_of_write(name, &self.write_id))
            })
            .collect();
        if leftover.is_empty() {
            return;
        }
        log::warn!(
            "removing {} staged objects of the write {} to {} that no writer task has reported",
            leftover.len(),
            self.write_id,
            self.table_path
        );
        if let Err(e) = delete_files(store, leftover).await {
            log::warn!(
                "failed to remove staged objects of the write {} to {}: {e}",
                self.write_id,
                self.table_path
            );
        }
    }
}

impl JobCommit for WriteCommit {
    fn commit(&self, messages: Vec<Vec<u8>>) -> BoxFuture<'static, Result<()>> {
        let commit = self.clone();
        run_to_end(commit.io.clone(), async move {
            let (files, valid) = staged_files(&commit.table_path, messages);
            match valid {
                Ok(()) => commit.clone().publish(files).await,
                Err(e) => {
                    commit.remove(files).await;
                    Err(e)
                }
            }
        })
        .boxed()
    }

    fn abort(&self, messages: Vec<Vec<u8>>, ended: bool) -> BoxFuture<'static, ()> {
        let commit = self.clone();
        async move {
            // The files are removed whether or not the task is awaited.
            let _ = commit
                .clone()
                .spawn_detached(async move {
                    let (files, valid) = staged_files(&commit.table_path, messages);
                    if let Err(e) = valid {
                        log::warn!(
                            "staged files of the write {} to {} are not removed: {e}",
                            commit.write_id,
                            commit.table_path
                        );
                    }
                    commit.remove(files).await;
                    if ended {
                        commit.remove_leftover().await;
                    }
                })
                .await;
        }
        .boxed()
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

/// Completes a listing table write after all writer tasks have finished.
///
/// The writer tasks of the input stage the files of the write, and each gives
/// the list of its files as a commit message to whoever runs the task, see
/// [`TaskCommitMessages`]. Nothing of the write is visible to the readers of
/// the table until the write is committed. The commit publishes the files, and
/// writes an empty `_SUCCESS` file to the table directory, unless the write is
/// not to have the file. A write that overwrites deletes the old content of
/// the table directory when the files are published. A write that fails or is
/// canceled before the files are published leaves the content of the table
/// as it was. The output is a single row with the number of rows written.
///
/// When the plan is executed for a job, the job runner has given the commit
/// messages of each task a place in the task context, and it owns the commit:
/// it takes the [`job_commit`] of the plan before the job starts, commits
/// with the messages of the tasks when the job has succeeded, and aborts
/// otherwise. This operator only returns the number of rows then.
///
/// When the plan is executed in another way, it is attempted once, in one
/// process, where an input that has failed returns its error and does not
/// end. This operator then collects the commit messages of its input itself,
/// and it publishes the files when the input has ended.
///
/// The commit is not stopped once it has started to publish the files.
/// A write that is canceled at that time is reported as canceled to its
/// client, and it is committed nevertheless when the process keeps running.
/// If the process stops then, the directory has a part of the files.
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
        Ok(WriteCommit {
            publisher: Publisher::try_new(context, &self.object_store_url)?,
            table_path: self.table_path.clone(),
            write_id: self.write_id,
            overwrite: self.overwrite,
            write_success_file: self.write_success_file,
            local_fs_root: self.object_store_url.as_str() == "file:///",
            io: context
                .extension::<RuntimeHandle>()
                .ok()
                .map(|runtime| runtime.primary().clone()),
        })
    }
}

/// Returns the commit of the write of the plan, if the plan has a write,
/// for a job runner that runs the plan with the task context.
pub fn job_commit(
    plan: &Arc<dyn ExecutionPlan>,
    context: &TaskContext,
) -> Result<Option<Arc<dyn JobCommit>>> {
    let mut commit: Option<Arc<dyn JobCommit>> = None;
    plan.apply(|node| {
        if let Some(write) = node.downcast_ref::<FileWriteCommitExec>() {
            if commit.is_some() {
                return internal_err!("a plan must not have more than one write to commit");
            }
            commit = Some(Arc::new(write.write_commit(context)?));
        }
        Ok(TreeNodeRecursion::Continue)
    })?;
    Ok(commit)
}

/// The commit of a write that is executed without a job. The staged files
/// of the commit messages are removed when this is dropped before the write
/// is committed.
struct LocalCommit {
    commit: WriteCommit,
    messages: Arc<TaskCommitMessages>,
}

impl Drop for LocalCommit {
    fn drop(&mut self) {
        let messages = self.messages.end();
        if messages.is_empty() {
            return;
        }
        let runtime = self
            .commit
            .io
            .clone()
            .map(Ok)
            .unwrap_or_else(tokio::runtime::Handle::try_current);
        match runtime {
            Ok(runtime) => {
                runtime.spawn(self.commit.abort(messages, false));
            }
            Err(e) => log::warn!(
                "the staged files of the write {} to {} are not removed: {e}",
                self.commit.write_id,
                self.commit.table_path
            ),
        }
    }
}

/// An input stream that ended before every writer task returned its output.
struct IncompleteWrite {
    received: u64,
    expected: Option<u64>,
}

/// Returns the sum of the numbers of rows that the writer tasks have returned,
/// or [`IncompleteWrite`] when the output of any writer task is missing.
async fn count_rows(
    mut input: SendableRecordBatchStream,
) -> Result<std::result::Result<u64, IncompleteWrite>> {
    let mut count = 0;
    let mut received = 0;
    let mut expected = None;
    while let Some(batch) = input.try_next().await? {
        let [counts, tasks] = batch.columns() else {
            return internal_err!("invalid output of a writer task");
        };
        let counts = as_uint64_array(counts)?;
        let tasks = as_uint64_array(tasks)?;
        if counts.null_count() != 0 || tasks.null_count() != 0 {
            return internal_err!("invalid output of a writer task");
        }
        count += counts.values().iter().sum::<u64>();
        for &tasks in tasks.values() {
            if *expected.get_or_insert(tasks) != tasks {
                return internal_err!("the writer tasks disagree on their number");
            }
            received += 1;
        }
    }
    if expected != Some(received) {
        return Ok(Err(IncompleteWrite { received, expected }));
    }
    Ok(Ok(count))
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

/// The output of a writer task: the number of rows that the task has written,
/// and the number of writer tasks of the write, by which the commit of
/// the write knows whether it has the output of all of them.
pub(crate) fn writer_output_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("count", DataType::UInt64, false),
        Field::new("tasks", DataType::UInt64, false),
    ]))
}

/// The output of one of the writer tasks of a write.
pub(crate) fn writer_output_batch(count: u64, tasks: usize) -> Result<RecordBatch> {
    let count: ArrayRef = Arc::new(UInt64Array::from(vec![count]));
    let tasks: ArrayRef = Arc::new(UInt64Array::from(vec![tasks as u64]));
    Ok(RecordBatch::try_new(
        writer_output_schema(),
        vec![count, tasks],
    )?)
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
        let schema = self.schema();
        if TaskCommitMessages::of(&context).is_some() {
            // The job runner commits the write and attaches the job output only
            // once every task of the job has succeeded. When a writer task has
            // failed, its stream can end without an error for a reader in
            // another process; this task then produces no output without
            // failing, so the error of the writer task stays the cause of a
            // failed job.
            let input = self.input.execute(0, context)?;
            let output = stream::once(async move {
                match count_rows(input).await? {
                    Ok(count) => Ok(Some(count_batch(count)?)),
                    Err(_) => Ok(None),
                }
            })
            .filter_map(|item| async move { item.transpose() });
            return Ok(Box::pin(RecordBatchStreamAdapter::new(schema, output)));
        }
        let local = LocalCommit {
            commit: self.write_commit(&context)?,
            messages: Arc::new(TaskCommitMessages::default()),
        };
        let input_context = task_context_with_extension(&context, Arc::clone(&local.messages));
        let input = self.input.execute(0, input_context)?;
        let output = stream::once(async move {
            // The input is dropped at its end or at its first error, which
            // stops the writer tasks. A writer task that stages its files
            // after that keeps them, and removes them itself.
            let count = match count_rows(input).await? {
                Ok(count) => count,
                Err(IncompleteWrite { received, expected }) => {
                    return exec_err!(
                        "the write is incomplete: the output of {received} of {} writer tasks has arrived",
                        expected.map_or("its".to_string(), |tasks| tasks.to_string())
                    );
                }
            };
            local.commit.commit(local.messages.end()).await?;
            count_batch(count)
        });
        Ok(Box::pin(RecordBatchStreamAdapter::new(schema, output)))
    }
}

#[cfg(test)]
mod tests {
    use std::sync::{Mutex, PoisonError};

    use bytes::Bytes;
    use datafusion::prelude::SessionConfig;
    use futures::stream::BoxStream;
    use object_store::multipart::MultipartStore;
    use sail_common_datafusion::extension::TaskCommitMessageRefusal;
    use sail_common_datafusion::session::multipart::MultipartStoreProvider;

    use super::*;
    use crate::listing::staging::Publish;
    use crate::listing::testing::{FaultStore, Mode};

    const WRITE_ID: Uuid = Uuid::from_u128(1);
    const OTHER_WRITE_ID: Uuid = Uuid::from_u128(2);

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
                local_fs_root: false,
                io: None,
            }
        }

        /// Starts the commit of the messages. Only the requests of the commit
        /// are of interest.
        fn commit_future(
            &self,
            messages: Vec<Vec<u8>>,
            overwrite: bool,
        ) -> BoxFuture<'static, Result<()>> {
            self.store.clear_requests();
            self.write_commit(overwrite).commit(messages)
        }

        async fn commit(&self, messages: Vec<Vec<u8>>) -> Result<()> {
            self.commit_future(messages, false).await
        }

        async fn overwrite(&self, messages: Vec<Vec<u8>>) -> Result<()> {
            self.commit_future(messages, true).await
        }

        async fn abort(&self, messages: Vec<Vec<u8>>, ended: bool) {
            self.store.clear_requests();
            self.write_commit(false).abort(messages, ended).await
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

    /// The commit message of a writer task with a short list of files.
    fn commit_message(files: &[StagedFile]) -> Result<Vec<u8>> {
        match <[_; 1]>::try_from(commit_messages(&Path::from("table"), files)?) {
            Ok([message]) => Ok(message),
            Err(messages) => internal_err!("{} commit messages", messages.len()),
        }
    }

    /// The payload of the commit message of a writer task with the files.
    fn message(files: &[&StagedFile]) -> Result<Vec<u8>> {
        let files: Vec<StagedFile> = files.iter().map(|x| (*x).clone()).collect();
        commit_message(&files)
    }

    fn is_state_unknown(error: &DataFusionError) -> bool {
        matches!(error, DataFusionError::External(e) if e.is::<CommitStateUnknownError>())
    }

    #[test]
    fn test_commit_message_round_trip() -> Result<()> {
        let table = Path::from("table");
        let files = vec![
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
        let message = commit_message(&files)?;
        assert_eq!(staged_files(&table, vec![message.clone()]).0, files);
        // The files of the messages of all tasks, also of a task without files.
        let empty = commit_message(&[])?;
        let first = commit_message(&files[..1])?;
        let second = commit_message(&files[1..])?;
        assert_eq!(
            staged_files(&table, vec![first, empty.clone(), second]).0,
            files
        );
        assert_eq!(staged_files(&table, vec![empty]).0, vec![]);
        assert_eq!(staged_files(&table, vec![]).0, vec![]);

        // Root table directory (empty table_path) round-trips cleanly too.
        let root = Path::default();
        let root_files = vec![StagedFile {
            location: Path::from("p=1/b c%.parquet"),
            size: 7,
            num_rows: 8,
            publish: Publish::Rename(Uuid::from_u128(11)),
        }];
        let root_msgs = commit_messages(&root, &root_files)?;
        assert_eq!(staged_files(&root, root_msgs).0, root_files);

        // A list that is larger than the uncompressed chunk target continues
        // in other compressed messages; each message has at least one file.
        let raw_len = |slice: &[StagedFile]| -> Result<usize> {
            let compressed = commit_message(slice)?;
            let mut raw = vec![];
            decompress_commit_message(&compressed, MAX_COMMIT_MESSAGE_DECOMPRESSED_SIZE, &mut raw)?;
            Ok(raw.len())
        };
        let entry0 = raw_len(&files[..1])? - 2;
        let entry1 = raw_len(&files[1..2])? - 2;
        let two = 2 + entry0 + 1 + entry1;
        let total = raw_len(&files)?;
        for (size, counts) in [
            (0, vec![1, 1, 1]),
            (two - 1, vec![1, 2]),
            (two, vec![2, 1]),
            (total - 1, vec![2, 1]),
            (total, vec![3]),
        ] {
            let messages = commit_messages_of_size(&table, &files, size)?;
            let lengths: Vec<usize> = messages
                .iter()
                .map(|m| staged_files(&table, vec![m.clone()]).0.len())
                .collect();
            assert_eq!(lengths, counts, "{size}");
            assert_eq!(staged_files(&table, messages).0, files, "{size}");
        }

        // Bounded streaming decompression rejects payloads exceeding the limit.
        let (_, over_limit) = staged_files_with_limit(&table, vec![message.clone()], 4);
        assert!(
            matches!(&over_limit, Err(DataFusionError::Internal(e)) if e.contains("exceeds 4 bytes")),
            "{over_limit:?}"
        );

        for payload in [
            b"".to_vec(),
            b"{}".to_vec(),
            compress_commit_message(b"[{\"location\":\"a.parquet\"}]")?,
            compress_commit_message(
                b"[{\"location\":\"/a.parquet\",\"size\":1,\"num_rows\":1,\"publish\":{\"Rename\":\"00000000-0000-0000-0000-000000000001\"}}]",
            )?,
            message[..message.len() - 1].to_vec(),
        ] {
            let (files, result) = staged_files(&table, vec![payload]);
            assert_eq!(files, vec![]);
            assert!(
                matches!(&result, Err(DataFusionError::Internal(e)) if e.contains("invalid commit message")),
                "{result:?}"
            );
        }
        Ok(())
    }

    #[tokio::test]
    async fn test_commit_of_a_malformed_message_publishes_nothing() -> Result<()> {
        for mode in Mode::ALL {
            let write = TestWrite::new(mode);
            write.put("table/_SUCCESS").await?;
            write.put("table/old.parquet").await?;
            let a = write.stage("table/a.parquet").await?;
            let messages = vec![message(&[&a])?, b"not a message".to_vec()];
            let result = write.overwrite(messages).await;
            assert!(
                matches!(&result, Err(DataFusionError::Internal(e)) if e.contains("invalid commit message")),
                "{result:?}"
            );
            // The files of the valid messages are removed.
            assert_eq!(write.store.count(mode.publish_request()), 0, "{mode:?}");
            assert_eq!(
                write.store.objects().await?,
                vec!["table/_SUCCESS", "table/old.parquet"],
                "{mode:?}"
            );
            assert_eq!(write.store.open_uploads(), Vec::<String>::new(), "{mode:?}");
        }
        Ok(())
    }

    #[tokio::test]
    async fn test_commit_publishes_the_files_of_the_messages() -> Result<()> {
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

            let messages = vec![message(&[&b])?, message(&[&a, &c])?, message(&[])?];
            write.commit(messages).await?;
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
            for messages in [vec![], vec![message(&[])?, message(&[])?]] {
                let write = TestWrite::new(mode);
                write.commit(messages).await?;
                assert_eq!(write.requests(), vec!["PUT table/_SUCCESS 0"]);
                assert_eq!(write.store.objects().await?, vec!["table/_SUCCESS"]);
            }

            let mut write = TestWrite::new(mode);
            write.success_file = false;
            let a = write.stage("table/a.parquet").await?;
            write.commit(vec![message(&[&a])?]).await?;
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
    async fn test_abort_removes_the_staged_files_of_the_messages() -> Result<()> {
        for mode in Mode::ALL {
            for ended in [false, true] {
                let write = TestWrite::new(mode);
                write.put("table/_SUCCESS").await?;
                write.put("table/old.parquet").await?;
                let a = write.stage("table/a.parquet").await?;
                let b = write.stage("table/b.parquet").await?;
                write
                    .abort(vec![message(&[&a])?, message(&[])?, message(&[&b])?], ended)
                    .await;
                let mut requests = write.requests();
                requests.sort();
                assert_eq!(
                    requests,
                    vec![
                        write.abort_request("table/a.parquet"),
                        write.abort_request("table/b.parquet"),
                    ],
                    "{mode:?} {ended}"
                );
                assert_eq!(
                    write.store.objects().await?,
                    vec!["table/_SUCCESS", "table/old.parquet"]
                );
                assert_eq!(write.store.open_uploads(), Vec::<String>::new());

                // A malformed message removes nothing, and it does not stop
                // the removal of the staged objects that are left.
                let c = write.stage("table/c.parquet").await?;
                write.abort(vec![b"not a message".to_vec()], ended).await;
                let mut expected = vec!["table/_SUCCESS"];
                if !ended {
                    expected.extend(write.staged_objects(1));
                }
                expected.push("table/old.parquet");
                assert_eq!(write.store.objects().await?, expected, "{mode:?} {ended}");
                write.abort(vec![message(&[&c])?], false).await;
                write
                    .store
                    .wait_for(&["table/_SUCCESS", "table/old.parquet"])
                    .await?;
            }
        }
        Ok(())
    }

    /// The writer tasks whose process was stopped have not reported their
    /// files, and their staged objects are removed when the job has ended.
    #[tokio::test]
    async fn test_abort_of_an_ended_job_removes_the_staged_objects_of_the_write() -> Result<()> {
        for mode in Mode::ALL {
            let write = TestWrite::new(mode);
            write.put("table/_SUCCESS").await?;
            write.put("table/old.parquet").await?;
            // The objects that another write has staged are kept, with the names
            // that the object stores give them while they are written.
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
            let a = write.stage("table/a.parquet").await?;
            // No message has these files.
            write.stage("table/b.parquet").await?;
            write
                .put(&format!("table/._staged-{WRITE_ID}-{WRITE_ID}.tmp"))
                .await?;

            // A job that has not ended can have writer tasks that are running.
            write.abort(vec![message(&[&a])?], false).await;
            let mut expected = vec![
                "table/._staged-*.tmp",
                "table/._staged-*.tmp",
                "table/_SUCCESS",
            ];
            expected.extend(vec!["table/_staged-*"; 1 + write.staged_objects(2).len()]);
            expected.push("table/old.parquet");
            assert_eq!(write.store.objects().await?, expected, "{mode:?}");

            // The staged objects that are left are listed only when the files
            // are published by renaming them.
            write.abort(vec![], true).await;
            let leftover = 1 + usize::from(mode == Mode::Multipart);
            let mut expected = vec!["table/._staged-*.tmp"; leftover];
            expected.push("table/_SUCCESS");
            expected.extend(vec!["table/_staged-*"; 1 + write.staged_objects(1).len()]);
            expected.push("table/old.parquet");
            assert_eq!(write.store.objects().await?, expected, "{mode:?}");
            // The file that the other write has staged is kept.
            write
                .publisher
                .publish(&Path::from("table"), &OTHER_WRITE_ID, &other_write)
                .await?;
            let mut expected = vec!["table/._staged-*.tmp"; leftover];
            expected.extend([
                "table/_SUCCESS",
                "table/_staged-*",
                "table/old.parquet",
                "table/x.parquet",
            ]);
            assert_eq!(write.store.objects().await?, expected, "{mode:?}");
            // The uploads of the files that no message has are not objects,
            // and they stay open.
            let uploads = match mode {
                Mode::Rename => vec![],
                Mode::Multipart => vec!["table/b.parquet".to_string()],
            };
            assert_eq!(write.store.open_uploads(), uploads, "{mode:?}");
        }
        Ok(())
    }

    /// A message can be aborted after its files are published, for example
    /// when the job runner receives the message of an attempt twice.
    #[tokio::test]
    async fn test_abort_does_not_remove_published_files() -> Result<()> {
        for mode in Mode::ALL {
            for ended in [false, true] {
                let write = TestWrite::new(mode);
                let a = write.stage("table/a.parquet").await?;
                let b = write.stage("table/b.parquet").await?;
                let messages = vec![message(&[&a])?, message(&[&b])?];
                write.commit(messages.clone()).await?;
                let committed = vec!["table/_SUCCESS", "table/a.parquet", "table/b.parquet"];
                assert_eq!(write.store.objects().await?, committed);
                write.abort(messages, ended).await;
                assert_eq!(write.store.objects().await?, committed, "{mode:?} {ended}");
                assert_eq!(write.read("table/a.parquet").await?.as_ref(), b"data");
                let requests = write.store.requests();
                for path in ["table/a.parquet", "table/b.parquet"] {
                    assert!(
                        !requests.contains(&format!("DELETE {path}")),
                        "{requests:?}"
                    );
                }
                assert_eq!(write.store.open_uploads(), Vec::<String>::new());
            }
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
            let messages = vec![message(&[&a])?, message(&[&b])?];
            let mut commit = Box::pin(write.commit_future(messages, true));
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
            write.commit(vec![message(&[&a, &b])?]).await?;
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
                let messages = vec![message(&[&a, &b, &c])?];
                let result = write.commit_future(messages, overwrite).await;
                let error = match result {
                    Err(e) => e,
                    Ok(()) => return internal_err!("the commit must fail"),
                };
                // The write can be attempted again.
                assert!(!is_state_unknown(&error), "{error}");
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
                    let err = match write.commit_future(vec![message(&[&a])?], overwrite).await {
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
                let err = match write
                    .commit_future(vec![message(&[&a, &b])?], overwrite)
                    .await
                {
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
                    let err = match write.commit_future(vec![message(&[&a])?], overwrite).await {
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
                    let err = match write.commit_future(vec![message(&[&a])?], overwrite).await {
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
                let err = match write.commit_future(vec![message(&[&a])?], overwrite).await {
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
                let err = match write.commit_future(vec![message(&[&a])?], overwrite).await {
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
                    overwrite,
                    write_success_file: true,
                    local_fs_root: true,
                    io: None,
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
                        root_names.iter().all(|name| !is_staged_name(name)),
                        "{root_names:?}"
                    );
                };

                // Zero files published on `append` (`chmod 0000`).
                let a = stage("p=2/a.parquet", "new-a").await?;
                let err = match make_commit(false)
                    .commit(commit_messages(&table, &[a])?)
                    .await
                {
                    Err(e) => e,
                    Ok(()) => return internal_err!("append into 0000 directory must fail"),
                };
                assert!(!is_state_unknown(&err), "{err}");
                assert_intact();

                // Partial publish on `append` (`p=1` published & undone, `p=2` `chmod 0000`).
                let a = stage("p=1/a.parquet", "new-a").await?;
                let b = stage("p=2/b.parquet", "new-b").await?;
                let err = match make_commit(false)
                    .commit(commit_messages(&table, &[a, b])?)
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
                let a = stage("p=1/a.parquet", "new-a").await?;
                let b = stage("p=2/b.parquet", "new-b").await?;
                let err = match make_commit(true)
                    .commit(commit_messages(&table, &[a, b])?)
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
            overwrite,
            write_success_file: true,
            local_fs_root: true,
            io: None,
        };

        // 1. Append fails cleanly, deletes published siblings, and keeps `k=1` and `_SUCCESS`.
        let a = stage("k=2/a.parquet", "new-a").await?;
        let b = stage("k=1/b.parquet", "new-b").await?;
        let append_err = match make_commit(false)
            .commit(commit_messages(&table, &[a, b])?)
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
        let b_ok = stage("k=1/sub/b.parquet", "new-b").await?;
        let missing = stage("k=2/missing.parquet", "gone").await?;
        if let Publish::Rename(id) = &missing.publish {
            store
                .delete(&staged_file_path(&table, &WRITE_ID, id))
                .await?;
        }
        let partial_err = match make_commit(true)
            .commit(commit_messages(&table, &[b_ok, missing])?)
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
        make_commit(true)
            .commit(commit_messages(&table, &[a, b])?)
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
        let err = match write.overwrite(vec![message(&[&a, &b])?]).await {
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
        let err = match write.overwrite(vec![message(&[&a, &b])?]).await {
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
                let messages = vec![message(&[&a, &b, &c])?];
                let result = write.commit_future(messages, overwrite).await;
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
            let mut commit = Box::pin(write.commit_future(vec![message(&[&a, &b])?], true));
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
            write.overwrite(vec![message(&[&a, &b])?]).await?;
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
            write.overwrite(vec![message(&[])?]).await?;
            assert_eq!(write.store.objects().await?, Vec::<String>::new());

            // The directory does not exist.
            let write = TestWrite::new(mode);
            write.overwrite(vec![message(&[])?]).await?;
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
                let result = write.overwrite(vec![message(&[&a])?]).await;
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
            let result = write.overwrite(vec![message(&[&a])?]).await;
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
                let result = write.commit_future(vec![message(&[&a])?], overwrite).await;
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
            write.commit(vec![message(&[&a])?]).await?;
            let committed = vec!["table/_SUCCESS", "table/a.parquet"];
            assert_eq!(write.store.objects().await?, committed);

            zombie.put(Bytes::from_static(b"bie")).await?;
            zombie.finish().await?;
            let mut expected = vec!["table/_SUCCESS"];
            expected.extend(write.staged_objects(1));
            expected.push("table/a.parquet");
            assert_eq!(write.store.objects().await?, expected, "{mode:?}");
            assert_eq!(write.read("table/a.parquet").await?.as_ref(), b"data");
            // What the attempt has staged stays until the job runner aborts
            // its message or until the job has ended.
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
            let result = write.overwrite(vec![message(&[&a, &b])?]).await;
            assert!(
                matches!(&result, Err(DataFusionError::Internal(e)) if e.contains("staged in another way")),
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
        /// The output ends without the output of one of the writer tasks.
        EndsEarly,
        Fails,
        Waits,
    }

    /// The writer tasks of a write as the input of its commit. Each task gives
    /// the commit message of its files to the commit messages of the task
    /// context, and it outputs its number of rows and the number of tasks.
    #[derive(Debug)]
    struct TestInput {
        tasks: Vec<Vec<StagedFile>>,
        end: End,
        /// The commit messages of the task context of the input.
        messages: Mutex<Option<Arc<TaskCommitMessages>>>,
        properties: Arc<PlanProperties>,
    }

    impl TestInput {
        fn new(tasks: Vec<Vec<StagedFile>>, end: End) -> Arc<Self> {
            let properties = Arc::new(PlanProperties::new(
                EquivalenceProperties::new(writer_output_schema()),
                Partitioning::UnknownPartitioning(1),
                EmissionType::Incremental,
                Boundedness::Bounded,
            ));
            Arc::new(Self {
                tasks,
                end,
                messages: Mutex::new(None),
                properties,
            })
        }

        fn messages(&self) -> Result<Arc<TaskCommitMessages>> {
            self.messages
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .clone()
                .ok_or_else(|| internal_datafusion_err!("the input is not executed"))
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
            context: Arc<TaskContext>,
        ) -> Result<SendableRecordBatchStream> {
            let messages = TaskCommitMessages::of(&context)
                .ok_or_else(|| internal_datafusion_err!("missing commit messages"))?;
            *self.messages.lock().unwrap_or_else(PoisonError::into_inner) =
                Some(Arc::clone(&messages));
            let tasks = self.tasks.len() + usize::from(matches!(self.end, End::EndsEarly));
            let outputs = stream::iter(self.tasks.clone()).map(move |files| {
                let count = files.iter().map(|file| file.num_rows).sum();
                match messages.add(commit_message(&files)?) {
                    Ok(()) => writer_output_batch(count, tasks),
                    Err(_) => exec_err!("the write is canceled"),
                }
            });
            let end: BoxStream<'static, Result<RecordBatch>> = match self.end {
                End::Ends | End::EndsEarly => stream::empty().boxed(),
                End::Fails => stream::once(async { exec_err!("writer failure") }).boxed(),
                End::Waits => stream::pending().boxed(),
            };
            Ok(Box::pin(RecordBatchStreamAdapter::new(
                writer_output_schema(),
                outputs.chain(end),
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

    /// The plan of a write that is executed without a job commits the write itself.
    #[tokio::test]
    async fn test_commit_plan_without_a_job_publishes_the_files() -> Result<()> {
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
            // The messages have ended with the input.
            let d = write.stage("table/d.parquet").await?;
            let late = commit_message(std::slice::from_ref(&d))?;
            assert_eq!(
                input.messages()?.add(late),
                Err(TaskCommitMessageRefusal::TaskEnded)
            );
        }
        Ok(())
    }

    #[tokio::test]
    async fn test_commit_plan_without_a_job_aborts_when_its_input_fails() -> Result<()> {
        // An input that ends without the output of a writer task has failed as well.
        let incomplete = "the write is incomplete: the output of 2 of 3 writer tasks has arrived";
        let ends = [(End::Fails, "writer failure"), (End::EndsEarly, incomplete)];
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
                "{result:?}"
            );
            // The staged files of the messages that were added are removed.
            write.store.wait_for(&old).await?;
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
            let c = write.stage("table/c.parquet").await?;
            let late = commit_message(std::slice::from_ref(&c))?;
            assert_eq!(
                input.messages()?.add(late),
                Err(TaskCommitMessageRefusal::TaskEnded)
            );
        }
        Ok(())
    }

    #[tokio::test]
    async fn test_commit_plan_without_a_job_aborts_when_it_is_dropped() -> Result<()> {
        for mode in Mode::ALL {
            let write = TestWrite::new(mode);
            let old = ["table/_SUCCESS", "table/old.parquet"];
            for path in old {
                write.put(path).await?;
            }
            let a = write.stage("table/a.parquet").await?;
            // The second writer task is running.
            let input = TestInput::new(vec![vec![a]], End::Waits);
            let mut output = commit_exec(&input, true)?.execute(0, write.context()?)?;
            let waiting = tokio::time::timeout(std::time::Duration::from_millis(50), output.next());
            assert!(waiting.await.is_err());
            drop(output);
            write.store.wait_for(&old).await?;
            assert_eq!(write.store.count(mode.publish_request()), 0);
        }
        Ok(())
    }

    /// The writer task that is running gives its commit message after the
    /// output of the commit is dropped.
    #[tokio::test]
    async fn test_commit_plan_without_a_job_refuses_messages_after_it_is_dropped() -> Result<()> {
        for mode in Mode::ALL {
            let write = TestWrite::new(mode);
            let a = write.stage("table/a.parquet").await?;
            let input = TestInput::new(vec![vec![a]], End::Waits);
            let mut output = commit_exec(&input, false)?.execute(0, write.context()?)?;
            let waiting = tokio::time::timeout(std::time::Duration::from_millis(50), output.next());
            assert!(waiting.await.is_err());
            let messages = input.messages()?;
            drop(output);
            write.store.wait_for(&[]).await?;
            let b = write.stage("table/b.parquet").await?;
            let late = commit_message(std::slice::from_ref(&b))?;
            assert_eq!(messages.add(late), Err(TaskCommitMessageRefusal::TaskEnded));
            assert_eq!(write.store.count(mode.publish_request()), 0);
        }
        Ok(())
    }

    /// The job runner commits the write of a plan that it executes.
    #[tokio::test]
    async fn test_commit_plan_of_a_job_only_counts_the_rows() -> Result<()> {
        for mode in Mode::ALL {
            let write = TestWrite::new(mode);
            let a = write.stage("table/a.parquet").await?;
            let b = write.stage("table/b.parquet").await?;
            let input = TestInput::new(vec![vec![a.clone()], vec![b.clone()]], End::Ends);
            let plan: Arc<dyn ExecutionPlan> = Arc::new(commit_exec(&input, true)?);
            let messages = Arc::new(TaskCommitMessages::default());
            let context =
                task_context_with_extension(write.context()?.as_ref(), Arc::clone(&messages));
            write.store.clear_requests();
            let job_commit = job_commit(&plan, &context)?
                .ok_or_else(|| internal_datafusion_err!("missing commit"))?;
            assert_eq!(
                count(plan.execute(0, Arc::clone(&context))?).await?,
                vec![20]
            );
            assert_eq!(write.requests(), Vec::<String>::new(), "{mode:?}");
            assert_eq!(write.store.objects().await?, write.staged_objects(2));
            assert_eq!(write.store.open_uploads().len(), write.staged_uploads(2));
            // The messages of the input are the messages of the job.
            let messages: Vec<_> = messages.end();
            assert_eq!(messages, vec![commit_message(&[a])?, commit_message(&[b])?]);
            job_commit.commit(messages).await?;
            assert_eq!(
                write.store.objects().await?,
                vec!["table/_SUCCESS", "table/a.parquet", "table/b.parquet"]
            );
        }
        Ok(())
    }

    /// In a job, the output of a writer task that has failed can end without
    /// an error. The commit operator produces no output without failing, so
    /// the error of the writer task stays the cause of a failed job.
    #[tokio::test]
    async fn test_commit_plan_of_a_job_produces_no_output_without_the_output_of_a_writer_task()
    -> Result<()> {
        let write = TestWrite::new(Mode::Rename);
        let a = write.stage("table/a.parquet").await?;
        for tasks in [vec![vec![a]], vec![]] {
            let input = TestInput::new(tasks, End::EndsEarly);
            let messages = Arc::new(TaskCommitMessages::default());
            let context = task_context_with_extension(write.context()?.as_ref(), messages);
            let counts = count(commit_exec(&input, false)?.execute(0, context)?).await?;
            assert!(counts.is_empty());
        }
        Ok(())
    }

    #[tokio::test]
    async fn test_job_commit_of_a_plan() -> Result<()> {
        let write = TestWrite::new(Mode::Rename);
        let context = write.context()?;
        // A plan without a write has no commit.
        let input: Arc<dyn ExecutionPlan> = TestInput::new(vec![], End::Ends);
        assert!(job_commit(&input, &context)?.is_none());
        let plan = |input: Arc<dyn ExecutionPlan>| -> Result<Arc<dyn ExecutionPlan>> {
            Ok(Arc::new(FileWriteCommitExec::new(
                input,
                ObjectStoreUrl::parse("memory://")?,
                Path::from("table"),
                WRITE_ID,
            )))
        };
        let one = plan(input)?;
        assert!(job_commit(&one, &context)?.is_some());
        // A job has one commit, so a plan with two writes is not accepted.
        let two = plan(one)?;
        let result = job_commit(&two, &context);
        assert!(
            matches!(&result, Err(e) if e.to_string().contains("more than one write")),
            "{result:?}"
        );
        Ok(())
    }
}
