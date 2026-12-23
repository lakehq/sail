// SPDX-License-Identifier: Apache-2.0
// SPDX-FileComment: Credit: https://github.com/delta-io/delta/blob/v4.5.0/spark/src/main/scala/org/apache/spark/sql/delta/hooks/GenerateSymlinkManifest.scala
// SPDX-FileComment: Credit: https://github.com/delta-io/delta/blob/v4.5.0/spark/src/main/scala/org/apache/spark/sql/delta/commands/DeltaGenerateCommand.scala

use std::collections::{BTreeMap, HashMap, HashSet};
use std::path::PathBuf;
use std::sync::{Arc, LazyLock, Weak};

use bytes::Bytes;
use datafusion::arrow::array::RecordBatch;
use datafusion::common::{DataFusionError, Result, internal_datafusion_err, plan_err};
use datafusion::execution::SessionState;
use futures::StreamExt;
use futures::stream::FuturesUnordered;
use object_store::path::{Path, PathPart};
use object_store::{
    GetOptions, GetRange, GetResult, GetResultPayload, ObjectStore, ObjectStoreExt, PutPayload,
};
use sail_common::runtime::HandleExt;
use sail_common::utils::hive_partition::{escape_path_name, get_partition_value_string};
use sail_common_datafusion::catalog::canonical_storage_scheme;
use sail_common_datafusion::lakeprocedure::LakeProcedureInvocation;
use sail_data_source::listing::utils::is_hidden_path_name;
use tokio::sync::{Mutex, OwnedMutexGuard};
use url::Url;

use super::optional_string;
use crate::delta_log::LogStoreRef;
use crate::snapshot::DeltaSnapshot;
use crate::spec::utils::{absolute_uri_parts, decode_path, encode_path};
use crate::spec::{ColumnMappingMode, DeltaError, commit_path, delta_log_root_path};

pub(crate) const SYMLINK_FORMAT_MANIFEST_MODE: &str = "symlink_format_manifest";
pub(crate) const MANIFEST_LOCATION: &str = "_symlink_format_manifest";
const MANIFEST_FILE_NAME: &str = "manifest";

pub(super) fn validate_mode(invocation: &LakeProcedureInvocation) -> Result<()> {
    let Some(mode) = optional_string(invocation, "mode")? else {
        return plan_err!("Missing GENERATE mode");
    };
    if !mode.eq_ignore_ascii_case(SYMLINK_FORMAT_MANIFEST_MODE) {
        return plan_err!(
            "[DELTA_MODE_NOT_SUPPORTED] Specified mode '{mode}' is not supported. Supported modes are: {SYMLINK_FORMAT_MANIFEST_MODE}"
        );
    }
    Ok(())
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
enum TableLockKey {
    Local(PathBuf),
    Remote {
        scheme: String,
        username: String,
        host: Option<String>,
        port: Option<u16>,
        path: Vec<String>,
    },
}

// Serialize manifest generation per table across sessions in this process.
// A cancelled request may still own detached store work when the next request starts.
pub(super) struct TableGeneration {
    _guard: OwnedMutexGuard<()>,
}

fn remote_lock_key(table_url: &Url) -> TableLockKey {
    let decoded = decode_path(table_url.path()).unwrap_or_else(|_| table_url.path().to_string());
    let mut path = Vec::new();
    for part in decoded.split('/') {
        match part {
            "" | "." => {}
            ".." => {
                path.pop();
            }
            _ => path.push(part.to_string()),
        }
    }
    // Keep container-like usernames (e.g. abfs://container@account), but omit credentials.
    let username = if table_url.password().is_none() {
        table_url.username().to_string()
    } else {
        String::new()
    };
    TableLockKey::Remote {
        scheme: canonical_storage_scheme(table_url.scheme()).into_owned(),
        username,
        host: table_url.host_str().map(str::to_string),
        port: table_url.port(),
        path,
    }
}

pub(super) async fn lock_table(table_url: &Url) -> Result<Arc<TableGeneration>> {
    let key = if table_url.scheme() == "file" && table_url.host_str().is_none() {
        let dir = table_url.to_file_path().map_err(|()| {
            internal_datafusion_err!("invalid local table URL for manifest generation")
        })?;
        // The table might not exist. Leave missing-table diagnostics to snapshot loading.
        let key = match tokio::fs::canonicalize(&dir).await {
            Ok(path) => path,
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => dir,
            Err(err) => return Err(err.into()),
        };
        TableLockKey::Local(key)
    } else {
        remote_lock_key(table_url)
    };
    type Locks = HashMap<TableLockKey, Weak<Mutex<()>>>;
    static LOCKS: LazyLock<Mutex<Locks>> = LazyLock::new(|| Mutex::new(HashMap::new()));
    let lock = {
        let mut locks = LOCKS.lock().await;
        locks.retain(|_, lock| lock.strong_count() > 0);
        let entry = locks.entry(key).or_default();
        entry.upgrade().unwrap_or_else(|| {
            let lock = Arc::new(Mutex::new(()));
            *entry = Arc::downgrade(&lock);
            lock
        })
    };
    Ok(Arc::new(TableGeneration {
        _guard: lock.lock_owned().await,
    }))
}

fn strip_object_path(mut file_path: PathBuf, location: &Path) -> Option<PathBuf> {
    let mut parts: Vec<_> = location.parts().collect();
    while let Some(part) = parts.pop() {
        if file_path.file_name().and_then(|name| name.to_str()) != Some(part.as_ref()) {
            return None;
        }
        file_path.pop();
    }
    Some(file_path)
}

async fn resolve_local_table_dir(
    store: &Arc<dyn ObjectStore>,
    table_url: &Url,
    version: i64,
) -> Result<Option<PathBuf>> {
    if table_url.scheme() != "file" || table_url.host_str().is_some() {
        return Ok(None);
    }
    let opts = || GetOptions {
        range: Some(GetRange::Bounded(0..1)),
        ..Default::default()
    };
    let commit = commit_path(version);
    match store.get_opts(&commit, opts()).await {
        Ok(GetResult {
            payload: GetResultPayload::File(_, file_path),
            ..
        }) => return Ok(strip_object_path(file_path, &commit)),
        Ok(GetResult {
            payload: GetResultPayload::Stream(_),
            ..
        }) => return Ok(None),
        Err(object_store::Error::NotFound { .. }) => {}
        Err(err) => return Err(err.into()),
    }
    // A checkpoint-only snapshot may not have a JSON commit for `version`.
    let log_root = delta_log_root_path();
    let mut stream = store.list(Some(&log_root));
    while let Some(item) = stream.next().await {
        match item {
            Ok(meta) if meta.size > 0 => {
                return match store.get_opts(&meta.location, opts()).await {
                    Ok(GetResult {
                        payload: GetResultPayload::File(_, file_path),
                        ..
                    }) => Ok(strip_object_path(file_path, &meta.location)),
                    Ok(GetResult {
                        payload: GetResultPayload::Stream(_),
                        ..
                    })
                    | Err(object_store::Error::NotFound { .. }) => Ok(None),
                    Err(err) => Err(err.into()),
                };
            }
            Ok(_) => {}
            Err(object_store::Error::NotFound { .. }) => break,
            Err(err) => return Err(err.into()),
        }
    }
    Ok(None)
}

pub(super) async fn execute(
    session: &SessionState,
    snapshot: Arc<DeltaSnapshot>,
    log_store: LogStoreRef,
    invocation: &LakeProcedureInvocation,
    generation: Arc<TableGeneration>,
) -> Result<RecordBatch> {
    validate_mode(invocation)?;
    assert_table_is_dv_free(&snapshot)?;
    check_column_mapping_mode(&snapshot)?;

    let desired = build_desired_manifests(&snapshot)?;
    let store = log_store.object_store(None);
    let concurrency = session
        .config_options()
        .execution
        .meta_fetch_concurrency
        .get()
        .max(1);
    let schema = invocation.procedure.schema();

    let local_dir =
        resolve_local_table_dir(&store, snapshot.table_url(), snapshot.version()).await?;
    let (stale, mut empty_dirs) = list_stale_manifests(
        &store,
        &desired,
        snapshot.metadata().partition_columns(),
        local_dir.as_deref(),
    )
    .await?;
    // Hadoop validates any existing checksum on read. Invalidate it before replacing
    // a manifest so a later write failure cannot leave a mismatched pair.
    let (checksums, stale) = stale.into_iter().partition(|path| {
        path.filename() == Some(".manifest.crc")
            && path
                .parent()
                .is_some_and(|parent| desired.contains_key(&parent.join(MANIFEST_FILE_NAME)))
    });
    delete_stale_manifests(&store, checksums, concurrency, &generation).await?;
    write_manifests(
        &store,
        &desired,
        concurrency,
        local_dir.as_deref(),
        &generation,
    )
    .await?;
    let deleted = delete_stale_manifests(&store, stale, concurrency, &generation).await?;
    if let Some(table_dir) = local_dir.as_deref() {
        empty_dirs.extend(deleted.iter().filter_map(Path::parent));
        cleanup_empty_local_dirs(table_dir, &empty_dirs)?;
    }

    Ok(RecordBatch::new_empty(schema))
}

fn assert_table_is_dv_free(snapshot: &DeltaSnapshot) -> Result<()> {
    if snapshot
        .adds()
        .iter()
        .any(|add| add.deletion_vector.is_some())
    {
        return plan_err!(
            "[DELTA_UNSUPPORTED_GENERATE_WITH_DELETION_VECTORS] The 'GENERATE {SYMLINK_FORMAT_MANIFEST_MODE}' command is not supported on table versions with deletion vectors. If you need to generate manifests, consider disabling deletion vectors on this table using 'ALTER TABLE table SET TBLPROPERTIES (delta.enableDeletionVectors = false)'."
        );
    }
    Ok(())
}

fn check_column_mapping_mode(snapshot: &DeltaSnapshot) -> Result<()> {
    if snapshot.effective_column_mapping_mode() != ColumnMappingMode::None {
        return plan_err!(
            "[DELTA_UNSUPPORTED_MANIFEST_GENERATION_WITH_COLUMN_MAPPING] Manifest generation is not supported for tables that leverage column mapping, as external readers cannot read these Delta tables."
        );
    }
    Ok(())
}

fn build_desired_manifests(snapshot: &DeltaSnapshot) -> Result<BTreeMap<Path, Vec<String>>> {
    let partition_cols = snapshot.metadata().partition_columns();
    let table_url = snapshot.table_url();
    let mut manifests: BTreeMap<Path, Vec<String>> = BTreeMap::new();

    if partition_cols.is_empty() {
        let mut uris = Vec::with_capacity(snapshot.adds().len());
        for add in snapshot.adds() {
            uris.push(manifest_entry_uri(table_url, &add.path)?);
        }
        uris.sort();
        let manifest_path = Path::from(MANIFEST_LOCATION).join(
            PathPart::parse(MANIFEST_FILE_NAME).map_err(|e| {
                internal_datafusion_err!("invalid manifest file name {MANIFEST_FILE_NAME}: {e}")
            })?,
        );
        manifests.insert(manifest_path, uris);
        return Ok(manifests);
    }

    for add in snapshot.adds() {
        let mut manifest_path = Path::from(MANIFEST_LOCATION);
        for column in partition_cols {
            let value = partition_value(&add.partition_values, column);
            let segment = format!(
                "{}={}",
                escape_path_name(column),
                get_partition_value_string(value)
            );
            let part = PathPart::parse(&segment).map_err(|e| {
                internal_datafusion_err!("invalid manifest partition segment {segment}: {e}")
            })?;
            manifest_path = manifest_path.join(part);
        }
        manifest_path = manifest_path.join(PathPart::parse(MANIFEST_FILE_NAME).map_err(|e| {
            internal_datafusion_err!("invalid manifest file name {MANIFEST_FILE_NAME}: {e}")
        })?);
        let uri = manifest_entry_uri(table_url, &add.path)?;
        manifests.entry(manifest_path).or_default().push(uri);
    }

    for uris in manifests.values_mut() {
        uris.sort();
    }
    Ok(manifests)
}

fn partition_value<'a>(
    partition_values: &'a HashMap<String, Option<String>>,
    column: &str,
) -> Option<&'a str> {
    if let Some(value) = partition_values.get(column) {
        return value.as_deref();
    }
    partition_values
        .iter()
        .find(|(key, _)| key.eq_ignore_ascii_case(column))
        .and_then(|(_, value)| value.as_deref())
}

fn manifest_entry_uri(table_url: &Url, add_path: &str) -> Result<String> {
    // Classify before decoding so an escaped colon cannot turn a relative path into a URI.
    let is_absolute_uri = absolute_uri_parts(add_path).is_some();
    let decoded = decode_path(add_path).map_err(DeltaError::generic_err)?;
    let path = decoded.as_str();
    // Hadoop absolute paths have an absolute path component, not merely a scheme.
    let absolute_uri = absolute_uri_parts(path).filter(|_| is_absolute_uri);
    let encoded = encode_path(path);
    let mut url = if let Some((scheme, rest)) = absolute_uri {
        if scheme.eq_ignore_ascii_case(table_url.scheme())
            && (!rest.starts_with("//") || rest.starts_with("///"))
        {
            // Qualify before parsing: special URL schemes otherwise infer a host from the path.
            let mut qualified = table_url.clone();
            qualified.set_path(&encode_path(rest.strip_prefix("//").unwrap_or(rest)));
            Ok(qualified)
        } else {
            Url::parse(&encoded)
        }
    } else if let Some(rest) = path.strip_prefix("///") {
        let mut qualified = table_url.clone();
        qualified.set_path(&encode_path(&format!("/{rest}")));
        Ok(qualified)
    } else if path.starts_with('/') {
        table_url.join(&encoded)
    } else {
        let mut root = table_url.clone();
        if !root.path().ends_with('/') {
            root.set_path(&format!("{}/", root.path()));
        }
        root.join(&format!("./{encoded}"))
    }
    .map_err(DeltaError::generic_err)?;
    // Qualify a missing authority with the table's filesystem, never replace a host.
    if url.scheme() == table_url.scheme() && url.host_str().is_none() {
        let mut qualified = table_url.clone();
        qualified.set_path(url.path());
        url = qualified;
    }

    let path = decode_path(url.path()).map_err(DeltaError::generic_err)?;
    // Hadoop resolves dot segments lexically. A cancelled directory need not exist on disk.
    let mut parts = Vec::new();
    for part in path.split('/') {
        match part {
            "" | "." => {}
            ".." => {
                parts.pop();
            }
            _ => parts.push(part),
        }
    }
    let prefix = if url.scheme() == "file" && url.host_str().is_none() {
        "file:"
    } else {
        &url[..url::Position::BeforePath]
    };
    let uri = format!("{prefix}/{}", parts.join("/"));
    // Manifests store one physical path per line. URL parsing can strip literal CR/LF.
    if add_path.contains(['\r', '\n'])
        || decoded.contains(['\r', '\n'])
        || uri.contains(['\r', '\n'])
    {
        return plan_err!("Cannot generate a symlink manifest for a path containing a line break");
    }
    Ok(uri)
}

// Dropping a buffered stream on the first error can interrupt a local PUT
// between staging and rename. Stop scheduling new work, but let each started
// operation finish before the caller can retry.
async fn run_manifest_operations<T>(
    mut operations: impl Iterator<Item = impl Future<Output = Result<T>>>,
    concurrency: usize,
) -> Result<Vec<T>> {
    let mut pending: FuturesUnordered<_> = operations.by_ref().take(concurrency).collect();
    let mut completed = Vec::new();
    while let Some(result) = pending.next().await {
        match result {
            Ok(value) => completed.push(value),
            Err(err) => {
                while pending.next().await.is_some() {}
                return Err(err);
            }
        }
        if let Some(next) = operations.next() {
            pending.push(next);
        }
    }
    Ok(completed)
}

// A local PUT may finish on a blocking thread after the command is cancelled.
// Keep the staged file owned until publication, including inside the task's result.
struct StagedManifest {
    _generation: Arc<TableGeneration>,
    path: PathBuf,
    published: bool,
}

impl Drop for StagedManifest {
    fn drop(&mut self) {
        if !self.published {
            let _ = std::fs::remove_file(&self.path);
        }
    }
}

async fn write_local_manifest(
    store: Arc<dyn ObjectStore>,
    table_dir: PathBuf,
    generation: Arc<TableGeneration>,
    path: Path,
    payload: PutPayload,
) -> Result<()> {
    let parent = path
        .parent()
        .ok_or_else(|| internal_datafusion_err!("missing manifest parent directory"))?;
    // LocalFileSystem stages PUTs as <name>#<number>. Keep both names hidden.
    let upload = parent.join(format!(".manifest-{}", uuid::Uuid::new_v4()));
    let staged = StagedManifest {
        _generation: generation,
        path: table_dir.join(upload.as_ref()),
        published: false,
    };
    let mut staged = tokio::runtime::Handle::current()
        .spawn_detached(async move {
            store.put(&upload, payload).await?;
            Ok::<_, DataFusionError>(staged)
        })
        .await
        .map_err(|err| DataFusionError::External(Box::new(err)))??;

    // Only the live caller publishes. A detached async rename could otherwise
    // replace a newer manifest after cancellation and retry.
    std::fs::rename(&staged.path, table_dir.join(path.as_ref()))?;
    staged.published = true;
    Ok(())
}

fn manifest_payload(uris: &[String]) -> PutPayload {
    if uris.is_empty() {
        PutPayload::from_bytes(Bytes::new())
    } else {
        let mut content = uris.join("\n");
        content.push('\n');
        PutPayload::from_bytes(Bytes::from(content))
    }
}

async fn write_manifests(
    store: &Arc<dyn ObjectStore>,
    desired: &BTreeMap<Path, Vec<String>>,
    concurrency: usize,
    local_dir: Option<&std::path::Path>,
    generation: &Arc<TableGeneration>,
) -> Result<()> {
    let operations = desired.iter().map(|(path, uris)| {
        let store = Arc::clone(store);
        let generation = Arc::clone(generation);
        let local_dir = local_dir.map(std::path::Path::to_path_buf);
        let path = path.clone();
        async move {
            let payload = manifest_payload(uris);
            if let Some(table_dir) = local_dir {
                write_local_manifest(store, table_dir, generation, path, payload).await?;
            } else {
                // RuntimeAwareObjectStore detaches PUTs; keep the table locked
                // until an in-flight upload finishes after cancellation.
                tokio::runtime::Handle::current()
                    .spawn_detached(async move {
                        let _generation = generation;
                        store.put(&path, payload).await
                    })
                    .await
                    .map_err(|err| DataFusionError::External(Box::new(err)))??;
            }
            Ok::<_, DataFusionError>(())
        }
    });
    run_manifest_operations(operations, concurrency).await?;
    Ok(())
}

// A previous layout may have different partition columns. Only remove files that
// GENERATE or Hadoop writes, leaving unrelated objects under the same prefix alone.
fn is_manifest_file(path: &Path) -> bool {
    matches!(path.filename(), Some(MANIFEST_FILE_NAME | ".manifest.crc"))
        && path.parent().is_some_and(|dir| is_manifest_dir(&dir))
}

fn is_manifest_dir(path: &Path) -> bool {
    let mut parts = path.parts();
    parts
        .next()
        .is_some_and(|part| part.as_ref() == MANIFEST_LOCATION)
        && parts.all(|part| part.as_ref().contains('='))
}

// Hive SymlinkTextInputFormat opens every non-hidden child of a manifest
// directory, including ._COPYING_ suffixes and directories left behind by
// obsolete partitions. A hidden file inside such a directory keeps it alive.
fn visible_to_hive(path: &Path, partition_prefixes: &[String]) -> bool {
    // A registered Hive partition may still point at a leaf after all of its
    // rows were removed, including when the partition column starts with '.'.
    let mut parts = path.parts();
    parts
        .next()
        .is_some_and(|root| root.as_ref() == MANIFEST_LOCATION)
        && partition_prefixes.iter().all(|prefix| {
            parts
                .next()
                .is_some_and(|part| part.as_ref().starts_with(prefix))
        })
        && parts
            .next()
            .is_some_and(|child| !child.as_ref().starts_with(['.', '_']))
}

async fn list_stale_manifests(
    store: &Arc<dyn ObjectStore>,
    desired: &BTreeMap<Path, Vec<String>>,
    partition_columns: &[String],
    local_dir: Option<&std::path::Path>,
) -> Result<(Vec<Path>, Vec<Path>)> {
    let partition_prefixes: Vec<_> = partition_columns
        .iter()
        .map(|column| format!("{}=", escape_path_name(column)))
        .collect();
    let mut empty_dirs = Vec::new();
    let manifest_root = Path::from(MANIFEST_LOCATION);
    let mut desired_dirs = HashSet::new();
    for path in desired.keys() {
        let mut parent = path.parent();
        while let Some(dir) = parent {
            if dir == manifest_root || !desired_dirs.insert(dir.clone()) {
                break;
            }
            parent = dir.parent();
        }
    }
    let mut stale = Vec::new();
    let mut check = |path: Path| -> Result<()> {
        if desired.contains_key(&path) {
            return Ok(());
        }
        if is_manifest_file(&path) {
            stale.push(path);
        } else if visible_to_hive(&path, &partition_prefixes)
            || path.prefix_match(&manifest_root).is_some_and(|mut parts| {
                // Also guard recursive readers outside the current partition layout.
                parts.all(|part| {
                    let name = part.as_ref();
                    !is_hidden_path_name(name) || !name.starts_with(['.', '_'])
                })
            })
        {
            // Readers would treat an unrelated visible file as another manifest.
            return plan_err!("Cannot generate manifests with unexpected file: {path}");
        }
        Ok(())
    };

    if let Some(table_dir) = local_dir {
        // LocalFileSystem.list omits names ending in #digits, including interrupted
        // manifest uploads. Hadoop readers still consume these files.
        let mut pending = vec![manifest_root.clone()];
        while let Some(dir) = pending.pop() {
            let root = table_dir.join(dir.as_ref());
            match tokio::fs::symlink_metadata(&root).await {
                Ok(meta) if !meta.is_dir() => {
                    return plan_err!("Expected a directory for manifest generation: {dir}");
                }
                Ok(_) => {}
                Err(err) if err.kind() == std::io::ErrorKind::NotFound => continue,
                Err(err) => return Err(err.into()),
            }
            let mut entries = tokio::fs::read_dir(root).await?;
            let mut empty = true;
            while let Some(entry) = entries.next_entry().await? {
                empty = false;
                let name = entry.file_name();
                let name = name.to_str().ok_or_else(|| {
                    DataFusionError::Plan("Invalid file name in manifest directory".into())
                })?;
                let part =
                    PathPart::parse(name).map_err(|err| DataFusionError::Plan(err.to_string()))?;
                let path = dir.clone().join(part);
                let kind = entry.file_type().await?;
                if kind.is_dir() {
                    if desired.contains_key(&path) {
                        return plan_err!(
                            "Cannot generate manifests with unexpected directory: {path}"
                        );
                    }
                    pending.push(path);
                } else if kind.is_file() {
                    if desired_dirs.contains(&path) {
                        return plan_err!("Expected a directory for manifest generation: {path}");
                    }
                    check(path)?;
                } else {
                    return plan_err!("Cannot generate manifests with unexpected file: {path}");
                }
            }
            if empty && dir != manifest_root {
                if is_manifest_dir(&dir) {
                    // A failed cleanup can leave a partition with no file to list on retry.
                    empty_dirs.push(dir);
                } else if visible_to_hive(&dir, &partition_prefixes) {
                    return plan_err!("Cannot generate manifests with unexpected directory: {dir}");
                }
            }
        }
    } else {
        let mut stream = store.list(Some(&manifest_root));
        while let Some(item) = stream.next().await {
            match item {
                // Object stores can return a directory marker for the prefix itself.
                Ok(meta) if meta.location == manifest_root => {}
                Ok(meta) => check(meta.location)?,
                Err(object_store::Error::NotFound { .. }) => break,
                Err(err) => return Err(err.into()),
            }
        }
    }
    Ok((stale, empty_dirs))
}

async fn delete_stale_manifests(
    store: &Arc<dyn ObjectStore>,
    stale: Vec<Path>,
    concurrency: usize,
    generation: &Arc<TableGeneration>,
) -> Result<Vec<Path>> {
    let operations = stale.into_iter().map(|path| {
        let store = Arc::clone(store);
        let generation = Arc::clone(generation);
        async move {
            // Keep the table locked until an in-flight delete completes even if the
            // caller is dropped (blocking local unlink or detached object-store work).
            let target = path.clone();
            let result = tokio::runtime::Handle::current()
                .spawn_detached(async move {
                    let _generation = generation;
                    store.delete(&target).await
                })
                .await
                .map_err(|err| DataFusionError::External(Box::new(err)))?;
            match result {
                Ok(()) | Err(object_store::Error::NotFound { .. }) => Ok(path),
                Err(err) => Err(DataFusionError::ObjectStore(Box::new(err))),
            }
        }
    });
    run_manifest_operations(operations, concurrency).await
}

/// Remove empty partition directories left behind under `_symlink_format_manifest/` on local storage.
fn cleanup_empty_local_dirs(table_dir: &std::path::Path, dirs: &[Path]) -> Result<()> {
    use std::io::ErrorKind::{DirectoryNotEmpty, NotFound};

    let manifest_root = table_dir.join(MANIFEST_LOCATION);
    for path in dirs {
        let mut dir = table_dir.join(path.as_ref());
        while dir != manifest_root && dir.starts_with(&manifest_root) {
            match std::fs::remove_dir(&dir) {
                Ok(()) => {}
                Err(err) if matches!(err.kind(), DirectoryNotEmpty | NotFound) => break,
                Err(err) => {
                    // A writable partition under a read-only parent may have received
                    // new manifests since preflight. POSIX can report permission denied
                    // before checking whether the directory is populated.
                    if dir.read_dir()?.next().transpose()?.is_some() {
                        break;
                    }
                    return Err(DataFusionError::from(err).context(format!(
                        "Could not remove obsolete manifest directory {}",
                        dir.display()
                    )));
                }
            }
            dir.pop();
        }
    }
    Ok(())
}

#[cfg(test)]
#[expect(clippy::unwrap_used)]
mod tests {
    use std::collections::HashMap;

    use datafusion::prelude::SessionContext;
    use object_store::local::LocalFileSystem;
    use object_store::memory::InMemory;
    use sail_common_datafusion::lakeprocedure::{LakeProcedureInvocation, LakeProcedureValue};
    use uuid::Uuid;

    use super::*;
    use crate::delta_log::{StorageConfig, default_logstore};
    use crate::snapshot::{DeltaSnapshot, DeltaSnapshotConfig};
    use crate::spec::inspection::DeltaCommandType;
    use crate::spec::{
        Add, ColumnMappingMode, ColumnMetadataKey, CommitAction, DataType,
        DeletionVectorDescriptor, DeltaOperation, Metadata, MetadataValue, Protocol, Remove,
        SaveMode, StorageType, StructField, StructType, TableFeature,
    };
    use crate::transaction::CommitBuilder;

    fn generate_invocation(mode: &str) -> LakeProcedureInvocation {
        let procedure = super::super::descriptor(DeltaCommandType::Generate);
        LakeProcedureInvocation {
            arguments: vec![
                LakeProcedureValue::Utf8("t".to_string()),
                LakeProcedureValue::Utf8(mode.to_string()),
            ],
            procedure,
        }
    }

    #[tokio::test]
    async fn cancelling_local_write_cleans_staging_without_publishing() -> Result<()> {
        let table = std::env::temp_dir().join(format!("sail-cancel-{}", Uuid::new_v4()));
        let dir = table.join(MANIFEST_LOCATION);
        std::fs::create_dir_all(&dir)?;
        let target = dir.join(MANIFEST_FILE_NAME);
        let store = Arc::new(LocalFileSystem::new_with_prefix(&table)?);
        let mut write = Box::pin(write_local_manifest(
            store.clone(),
            table.clone(),
            lock_table(&Url::from_directory_path(&table).unwrap()).await?,
            Path::from(MANIFEST_LOCATION).join(MANIFEST_FILE_NAME),
            PutPayload::from_bytes(Bytes::from_static(b"cancelled")),
        ));

        // On the current-thread runtime, the first poll schedules the staging
        // task but cannot run it yet. Cancel and publish a newer generation.
        assert!(futures::poll!(&mut write).is_pending());
        drop(write);
        std::fs::write(&target, b"newer")?;
        assert_eq!(Arc::strong_count(&store), 2);
        tokio::time::timeout(std::time::Duration::from_secs(10), async {
            while Arc::strong_count(&store) > 1 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .map_err(|err| DataFusionError::External(Box::new(err)))?;
        assert_eq!(std::fs::read(&target)?, b"newer");
        assert_eq!(std::fs::read_dir(&dir)?.count(), 1);
        std::fs::remove_dir_all(table)?;
        Ok(())
    }

    #[tokio::test]
    async fn cancelled_local_delete_holds_table_until_unlink_finishes() -> Result<()> {
        let table = std::env::temp_dir().join(format!("sail-unlink-{}", Uuid::new_v4()));
        let url = Url::from_directory_path(&table).unwrap();
        let path = Path::from(MANIFEST_LOCATION)
            .join("p=old")
            .join(MANIFEST_FILE_NAME);
        let target = table.join(path.as_ref());
        std::fs::create_dir_all(target.parent().unwrap())?;
        std::fs::write(&target, b"old")?;
        let store: Arc<dyn ObjectStore> = Arc::new(LocalFileSystem::new_with_prefix(&table)?);
        let generation = lock_table(&url).await?;
        let pending = Arc::downgrade(&generation);

        // Cancel after scheduling the delete but before its first poll on the
        // current-thread runtime. Only the in-flight task still owns the lock.
        let mut delete = Box::pin(delete_stale_manifests(&store, vec![path], 1, &generation));
        assert!(futures::poll!(&mut delete).is_pending());
        drop(delete);
        drop(generation);
        assert!(pending.upgrade().is_some());

        let _retry = lock_table(&url).await?;
        assert!(pending.upgrade().is_none());
        assert!(!target.exists());
        std::fs::remove_dir_all(table)?;
        Ok(())
    }

    #[tokio::test]
    async fn failed_manifest_operation_drains_started_writes_and_stops_scheduling() {
        use std::sync::atomic::{AtomicBool, Ordering};

        let failure = tokio::sync::Notify::new();
        let finished = AtomicBool::new(false);
        let operations = (0..3).map(|index| {
            let finished = &finished;
            let failure = &failure;
            async move {
                match index {
                    0 => {
                        failure.notified().await;
                        finished.store(true, Ordering::SeqCst);
                        Ok(())
                    }
                    1 => {
                        failure.notify_one();
                        plan_err!("write failed")
                    }
                    _ => unreachable!("no more writes should start after an error"),
                }
            }
        });
        let result = run_manifest_operations(operations, 2).await;
        assert!(result.is_err());
        assert!(finished.load(Ordering::SeqCst));
    }

    #[test]
    fn manifest_entry_uri_formats_local_and_object_store_paths() -> Result<()> {
        let local_root = Url::parse("file:///tmp/table%20with%20%25%20space/").unwrap();
        assert_eq!(
            manifest_entry_uri(&local_root, "part-0.parquet")?,
            "file:/tmp/table with % space/part-0.parquet"
        );
        assert_eq!(
            manifest_entry_uri(&local_root, "p=100%2525/part-0.parquet")?,
            "file:/tmp/table with % space/p=100%25/part-0.parquet"
        );
        assert_eq!(
            manifest_entry_uri(&local_root, "p1=yes%20space/p2=a%252Fb/part-0.parquet")?,
            "file:/tmp/table with % space/p1=yes space/p2=a%2Fb/part-0.parquet"
        );
        assert_eq!(
            manifest_entry_uri(&local_root, "file:///other/a%20b/part-0.parquet")?,
            "file:/other/a b/part-0.parquet"
        );
        assert_eq!(
            manifest_entry_uri(&local_root, "file:/other/a%20b/part-0.parquet")?,
            "file:/other/a b/part-0.parquet"
        );

        let s3_root = Url::parse("s3://my-bucket/warehouse/t/").unwrap();
        assert_eq!(
            manifest_entry_uri(&s3_root, "p=a%20b/part-0.parquet")?,
            "s3://my-bucket/warehouse/t/p=a b/part-0.parquet"
        );
        assert_eq!(
            manifest_entry_uri(&s3_root, "s3://other-bucket/p=1/part-0.parquet")?,
            "s3://other-bucket/p=1/part-0.parquet"
        );
        assert_eq!(
            manifest_entry_uri(&s3_root, "s3://other-bucket/a/../p=1/part%252F0.parquet")?,
            "s3://other-bucket/p=1/part%2F0.parquet"
        );
        assert_eq!(
            manifest_entry_uri(&s3_root, "a%3A/./part%250A0.parquet")?,
            "s3://my-bucket/warehouse/t/a:/part%0A0.parquet"
        );
        // Same-scheme paths omitting authority inherit the table authority; explicit authorities are preserved.
        assert_eq!(
            manifest_entry_uri(&s3_root, "s3:/warehouse/t/data.parquet")?,
            "s3://my-bucket/warehouse/t/data.parquet"
        );
        assert_eq!(
            manifest_entry_uri(&s3_root, "s3:///warehouse/t/data.parquet")?,
            "s3://my-bucket/warehouse/t/data.parquet"
        );
        assert_eq!(
            manifest_entry_uri(&s3_root, "S3:/a/../warehouse/t/data%20%252F.parquet")?,
            "s3://my-bucket/warehouse/t/data %2F.parquet"
        );
        assert_eq!(
            manifest_entry_uri(&s3_root, "//my-bucket/warehouse/t/data.parquet")?,
            "s3://my-bucket/warehouse/t/data.parquet"
        );
        assert_eq!(
            manifest_entry_uri(&s3_root, "//other-bucket/warehouse/t/data.parquet")?,
            "s3://other-bucket/warehouse/t/data.parquet"
        );
        assert_eq!(
            manifest_entry_uri(&s3_root, "///warehouse/t/data.parquet")?,
            "s3://my-bucket/warehouse/t/data.parquet"
        );
        assert_eq!(
            manifest_entry_uri(&s3_root, "/warehouse/t/data.parquet")?,
            "s3://my-bucket/warehouse/t/data.parquet"
        );
        assert_eq!(
            manifest_entry_uri(&s3_root, "gs:/other/data.parquet")?,
            "gs:/other/data.parquet"
        );
        assert!(manifest_entry_uri(&s3_root, "s3://my-bucket:invalid/data.parquet").is_err());

        let s3_no_slash = Url::parse("s3://my-bucket/warehouse/t").unwrap();
        assert_eq!(
            manifest_entry_uri(&s3_no_slash, "part-0.parquet")?,
            "s3://my-bucket/warehouse/t/part-0.parquet"
        );

        let https_root = Url::parse("https://bucket.s3.amazonaws.com/table/").unwrap();
        assert_eq!(
            manifest_entry_uri(&https_root, "https:/table/data.parquet")?,
            "https://bucket.s3.amazonaws.com/table/data.parquet"
        );
        assert_eq!(
            manifest_entry_uri(&https_root, "https:///table/data.parquet")?,
            "https://bucket.s3.amazonaws.com/table/data.parquet"
        );
        assert_eq!(
            manifest_entry_uri(&https_root, "//other.s3.amazonaws.com/table/data.parquet")?,
            "https://other.s3.amazonaws.com/table/data.parquet"
        );
        assert_eq!(
            manifest_entry_uri(&https_root, "///table/data.parquet")?,
            "https://bucket.s3.amazonaws.com/table/data.parquet"
        );

        let win_root = Url::parse("file:///C:/tmp/table%20with%20%25%20space/").unwrap();
        assert_eq!(
            manifest_entry_uri(&win_root, "part-0.parquet")?,
            "file:/C:/tmp/table with % space/part-0.parquet"
        );
        assert_eq!(
            manifest_entry_uri(&win_root, "file:///C:/other/part-0.parquet")?,
            "file:/C:/other/part-0.parquet"
        );
        assert_eq!(
            manifest_entry_uri(&win_root, "file:/C:/other/part-0.parquet")?,
            "file:/C:/other/part-0.parquet"
        );
        assert_eq!(
            manifest_entry_uri(&win_root, "//server/share/part-0.parquet")?,
            "file://server/share/part-0.parquet"
        );

        for line_break in ["%0A", "%0D"] {
            let root = Url::parse(&format!("file:///tmp/table{line_break}name/")).unwrap();
            assert!(manifest_entry_uri(&root, "part.parquet").is_err());
            assert!(
                manifest_entry_uri(&s3_root, &format!("s3://other/a{line_break}b.parquet"))
                    .is_err()
            );
        }
        Ok(())
    }

    #[tokio::test]
    async fn generate_manifest_writes_updates_and_cleans_local_partitions() -> Result<()> {
        let base_tmp = std::env::temp_dir().join(format!("sail-symlink-test-{}", Uuid::new_v4()));
        let table_dir = base_tmp.join("table with % space");
        std::fs::create_dir_all(&table_dir)?;
        let url = Url::from_directory_path(&table_dir)
            .map_err(|()| DataFusionError::Plan("invalid temp dir url".into()))?;
        let root_store: Arc<dyn ObjectStore> = Arc::new(LocalFileSystem::new());
        let prefixed_store: Arc<dyn ObjectStore> =
            Arc::new(LocalFileSystem::new_with_prefix(&table_dir)?);
        let log_store = default_logstore(prefixed_store, root_store, &url, &StorageConfig);

        let protocol = Protocol::new(1, 2, None, None);
        let metadata = Metadata::try_new(
            None,
            None,
            StructType::try_new([
                StructField::nullable("id", DataType::LONG),
                StructField::nullable("p1", DataType::STRING),
                StructField::nullable("p2", DataType::STRING),
            ])?,
            vec!["p1".to_string(), "p2".to_string()],
            0,
            HashMap::new(),
        )?;

        let add1 = Add {
            path: "p1=yes%20space/p2=100%2525/part-0.parquet".to_string(),
            partition_values: HashMap::from([
                ("p1".to_string(), Some("yes space".to_string())),
                ("p2".to_string(), Some("100%".to_string())),
            ]),
            size: 10,
            modification_time: 1,
            data_change: true,
            stats: None,
            tags: None,
            deletion_vector: None,
            base_row_id: None,
            default_row_commit_version: None,
            clustering_provider: None,
            commit_version: None,
            commit_timestamp: None,
        };
        let add2 = Add {
            path: "p1=__HIVE_DEFAULT_PARTITION__/p2=__HIVE_DEFAULT_PARTITION__/part-1.parquet"
                .to_string(),
            partition_values: HashMap::from([
                ("p1".to_string(), None),
                ("p2".to_string(), Some(String::new())),
            ]),
            size: 10,
            modification_time: 1,
            data_change: true,
            stats: None,
            tags: None,
            deletion_vector: None,
            base_row_id: None,
            default_row_commit_version: None,
            clustering_provider: None,
            commit_version: None,
            commit_timestamp: None,
        };

        CommitBuilder::default()
            .with_actions(vec![
                CommitAction::Protocol(protocol.clone()),
                CommitAction::Metadata(metadata.clone()),
                CommitAction::Add(add1.clone()),
                CommitAction::Add(add2.clone()),
            ])
            .build(
                None,
                log_store.clone(),
                DeltaOperation::Create {
                    mode: SaveMode::ErrorIfExists,
                    location: url.to_string(),
                    protocol: Box::new(protocol),
                    metadata: Box::new(metadata),
                },
            )
            .await?;

        let session = SessionContext::new().state();
        let inv = generate_invocation("symlink_ForMat_Manifest");
        let snapshot = Arc::new(
            DeltaSnapshot::try_new(
                log_store.as_ref(),
                DeltaSnapshotConfig::default(),
                None,
                None,
            )
            .await?,
        );
        let batch = execute(
            &session,
            snapshot,
            log_store.clone(),
            &inv,
            lock_table(&url).await?,
        )
        .await?;
        assert_eq!(batch.num_rows(), 0);
        assert_eq!(batch.num_columns(), 0);

        let p1_dir = format!("p1={}", escape_path_name("yes space"));
        let p2_dir = format!("p2={}", escape_path_name("100%"));
        let mroot = table_dir.join(MANIFEST_LOCATION);
        let m1 = mroot.join(&p1_dir).join(&p2_dir).join(MANIFEST_FILE_NAME);
        let m2 = mroot.join("p1=__HIVE_DEFAULT_PARTITION__/p2=__HIVE_DEFAULT_PARTITION__/manifest");
        let expected_base = decode_path(url.path()).unwrap();
        let expected_base = expected_base.trim_end_matches('/');
        assert_eq!(
            std::fs::read_to_string(&m1)?,
            format!("file:{expected_base}/p1=yes space/p2=100%25/part-0.parquet\n")
        );
        assert_eq!(
            std::fs::read_to_string(&m2)?,
            format!(
                "file:{expected_base}/p1=__HIVE_DEFAULT_PARTITION__/p2=__HIVE_DEFAULT_PARTITION__/part-1.parquet\n"
            )
        );

        // Remove add1 and verify its stale manifest and empty parent dir are cleaned up.
        let remove1 = Remove {
            path: add1.path.clone(),
            deletion_timestamp: Some(2),
            data_change: true,
            extended_file_metadata: Some(true),
            partition_values: Some(add1.partition_values.clone()),
            size: Some(add1.size),
            stats: None,
            tags: None,
            deletion_vector: None,
            base_row_id: None,
            default_row_commit_version: None,
        };
        let snapshot_v0 = Arc::new(
            DeltaSnapshot::try_new(
                log_store.as_ref(),
                DeltaSnapshotConfig::default(),
                None,
                None,
            )
            .await?,
        );
        CommitBuilder::default()
            .with_actions(vec![CommitAction::Remove(remove1)])
            .build(
                Some(snapshot_v0),
                log_store.clone(),
                DeltaOperation::Delete { predicate: None },
            )
            .await?;

        let snapshot_v1 = Arc::new(
            DeltaSnapshot::try_new(
                log_store.as_ref(),
                DeltaSnapshotConfig::default(),
                None,
                None,
            )
            .await?,
        );
        execute(
            &session,
            snapshot_v1,
            log_store.clone(),
            &inv,
            lock_table(&url).await?,
        )
        .await?;
        assert!(!m1.exists());
        assert!(!mroot.join(&p1_dir).exists());
        assert!(m2.exists());
        let _ = std::fs::remove_dir_all(&base_tmp);
        Ok(())
    }

    #[tokio::test]
    async fn generate_manifest_rejects_dvs_column_mapping_and_invalid_mode() -> Result<()> {
        let store = Arc::new(InMemory::new());
        let url = Url::parse("memory:///dv-check/").unwrap();
        let log_store = default_logstore(store.clone(), store, &url, &StorageConfig);
        let protocol = Protocol::new(
            3,
            7,
            Some(vec![TableFeature::DeletionVectors]),
            Some(vec![TableFeature::DeletionVectors]),
        );
        let metadata = Metadata::try_new(
            None,
            None,
            StructType::try_new([StructField::nullable("id", DataType::LONG)])?,
            vec![],
            0,
            HashMap::from([("delta.enableDeletionVectors".into(), "true".into())]),
        )?;
        let add_with_dv = Add {
            path: "part-0.parquet".to_string(),
            partition_values: HashMap::new(),
            size: 10,
            modification_time: 1,
            data_change: true,
            stats: Some(r#"{"numRecords":10}"#.to_string()),
            tags: None,
            deletion_vector: Some(DeletionVectorDescriptor {
                storage_type: StorageType::UuidRelativePath,
                path_or_inline_dv: "ab^-aqEH.-t@S}K{vb[*k^".to_string(),
                offset: Some(1),
                size_in_bytes: 40,
                cardinality: 1,
            }),
            base_row_id: None,
            default_row_commit_version: None,
            clustering_provider: None,
            commit_version: None,
            commit_timestamp: None,
        };
        CommitBuilder::default()
            .with_actions(vec![
                CommitAction::Protocol(protocol.clone()),
                CommitAction::Metadata(metadata.clone()),
                CommitAction::Add(add_with_dv),
            ])
            .build(
                None,
                log_store.clone(),
                DeltaOperation::Create {
                    mode: SaveMode::ErrorIfExists,
                    location: url.to_string(),
                    protocol: Box::new(protocol),
                    metadata: Box::new(metadata),
                },
            )
            .await?;

        let session = SessionContext::new().state();
        let snapshot = Arc::new(
            DeltaSnapshot::try_new(
                log_store.as_ref(),
                DeltaSnapshotConfig::default(),
                None,
                None,
            )
            .await?,
        );

        let invalid_err = execute(
            &session,
            Arc::clone(&snapshot),
            log_store.clone(),
            &generate_invocation("unknown_mode"),
            lock_table(&url).await?,
        )
        .await
        .unwrap_err();
        assert!(invalid_err.to_string().contains("DELTA_MODE_NOT_SUPPORTED"));

        let dv_err = execute(
            &session,
            snapshot,
            log_store,
            &generate_invocation("symlink_format_manifest"),
            lock_table(&url).await?,
        )
        .await
        .unwrap_err();
        assert!(
            dv_err
                .to_string()
                .contains("DELTA_UNSUPPORTED_GENERATE_WITH_DELETION_VECTORS")
        );

        // Column mapping rejection check
        let cm_store = Arc::new(InMemory::new());
        let cm_url = Url::parse("memory:///cm-check/").unwrap();
        let cm_log_store = default_logstore(cm_store.clone(), cm_store, &cm_url, &StorageConfig);
        let cm_protocol = Protocol::new(2, 5, None, None);
        let cm_metadata = Metadata::try_new(
            None,
            None,
            StructType::try_new([StructField::nullable("id", DataType::LONG).with_metadata([
                (
                    ColumnMetadataKey::ColumnMappingPhysicalName.as_ref(),
                    MetadataValue::String("col-1".to_string()),
                ),
                (
                    ColumnMetadataKey::ColumnMappingId.as_ref(),
                    MetadataValue::Number(1),
                ),
            ])])?,
            vec![],
            0,
            HashMap::from([
                (
                    "delta.columnMapping.mode".into(),
                    ColumnMappingMode::Name.as_ref().to_string(),
                ),
                ("delta.columnMapping.maxColumnId".into(), "1".into()),
            ]),
        )?;
        CommitBuilder::default()
            .with_actions(vec![
                CommitAction::Protocol(cm_protocol.clone()),
                CommitAction::Metadata(cm_metadata.clone()),
            ])
            .build(
                None,
                cm_log_store.clone(),
                DeltaOperation::Create {
                    mode: SaveMode::ErrorIfExists,
                    location: cm_url.to_string(),
                    protocol: Box::new(cm_protocol),
                    metadata: Box::new(cm_metadata),
                },
            )
            .await?;
        let cm_snapshot = Arc::new(
            DeltaSnapshot::try_new(
                cm_log_store.as_ref(),
                DeltaSnapshotConfig::default(),
                None,
                None,
            )
            .await?,
        );
        let cm_err = execute(
            &session,
            cm_snapshot,
            cm_log_store,
            &generate_invocation("symlink_format_manifest"),
            lock_table(&cm_url).await?,
        )
        .await
        .unwrap_err();
        assert!(
            cm_err
                .to_string()
                .contains("DELTA_UNSUPPORTED_MANIFEST_GENERATION_WITH_COLUMN_MAPPING")
        );
        Ok(())
    }

    #[test]
    fn cleanup_empty_local_dirs_prunes_shared_parents_for_sibling_subpartitions() -> Result<()> {
        let base_tmp =
            std::env::temp_dir().join(format!("sail-symlink-cleanup-test-{}", Uuid::new_v4()));

        // 2-level (p1, p2): deleting >= 2 sibling sub-partitions under p1=a removes p1=a while keeping p1=b/p2=z.
        let two_level = base_tmp.join("two_level");
        let two_root = two_level.join(MANIFEST_LOCATION);
        for rel in ["p1=a/p2=x", "p1=a/p2=y", "p1=b/p2=z"] {
            std::fs::create_dir_all(two_root.join(rel))?;
        }
        std::fs::write(two_root.join("p1=b/p2=z/manifest"), "file:/kept\n")?;
        cleanup_empty_local_dirs(
            &two_level,
            &[
                Path::from("_symlink_format_manifest/p1=a/p2=x"),
                Path::from("_symlink_format_manifest/p1=a/p2=y"),
            ],
        )?;
        assert!(!two_root.join("p1=a").exists());
        assert!(two_root.join("p1=b/p2=z/manifest").is_file());

        // 3-level (p1, p2, p3): deleting sibling sub-partitions across multiple levels leaves zero empty dirs.
        let three_level = base_tmp.join("three_level");
        let three_root = three_level.join(MANIFEST_LOCATION);
        for rel in ["p1=a/p2=x/p3=1", "p1=a/p2=x/p3=2", "p1=a/p2=y/p3=1"] {
            std::fs::create_dir_all(three_root.join(rel))?;
        }
        cleanup_empty_local_dirs(
            &three_level,
            &[
                Path::from("_symlink_format_manifest/p1=a/p2=x/p3=1"),
                Path::from("_symlink_format_manifest/p1=a/p2=x/p3=2"),
                Path::from("_symlink_format_manifest/p1=a/p2=y/p3=1"),
            ],
        )?;
        assert!(!three_root.join("p1=a").exists());
        assert_eq!(std::fs::read_dir(&three_root)?.count(), 0);

        let _ = std::fs::remove_dir_all(&base_tmp);
        Ok(())
    }

    #[tokio::test]
    async fn lock_table_serializes_equivalent_remote_urls_without_blocking_other_tables()
    -> Result<()> {
        let id = Uuid::new_v4();
        let primary = Url::parse(&format!("s3://bucket-{id}/warehouse/t")).unwrap();
        let equivalent = Url::parse(&format!("s3://bucket-{id}/warehouse/x/../t/")).unwrap();
        let s3a_alias = Url::parse(&format!("s3a://bucket-{id}/warehouse/t/")).unwrap();
        let other_table = Url::parse(&format!("s3://bucket-{id}/warehouse/other/")).unwrap();
        let other_bucket = Url::parse(&format!("s3://other-{id}/warehouse/t/")).unwrap();

        let guard = lock_table(&primary).await?;
        let mut waiting = Box::pin(lock_table(&equivalent));
        assert!(futures::poll!(&mut waiting).is_pending());
        let mut waiting_alias = Box::pin(lock_table(&s3a_alias));
        assert!(futures::poll!(&mut waiting_alias).is_pending());

        // Distinct tables, buckets, and containers acquire independently.
        let _other = lock_table(&other_table).await?;
        let _other_bucket = lock_table(&other_bucket).await?;
        let abfs_url = Url::parse(&format!("abfs://c1@acct{id}.dfs.core.windows.net/t/")).unwrap();
        let abfss_url =
            Url::parse(&format!("abfss://c1@acct{id}.dfs.core.windows.net/t/")).unwrap();
        let abfs = lock_table(&abfs_url).await?;
        let mut waiting_abfss = Box::pin(lock_table(&abfss_url));
        assert!(futures::poll!(&mut waiting_abfss).is_pending());
        let _abfs2 = lock_table(
            &Url::parse(&format!("abfs://c2@acct{id}.dfs.core.windows.net/t/")).unwrap(),
        )
        .await?;
        drop(abfs);
        let _acquired_abfss = waiting_abfss.await?;

        drop(guard);
        let acquired = waiting.await?;
        drop(acquired);
        let _acquired_alias = waiting_alias.await?;
        Ok(())
    }

    #[tokio::test]
    async fn custom_file_store_uses_object_store_operations_without_local_fs() -> Result<()> {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let url = Url::parse(&format!(
            "file:///nonexistent-in-memory-delta-{}/",
            Uuid::new_v4()
        ))
        .unwrap();
        let log_store =
            default_logstore(Arc::clone(&store), Arc::clone(&store), &url, &StorageConfig);

        let protocol = Protocol::new(1, 2, None, None);
        let metadata = Metadata::try_new(
            None,
            None,
            StructType::try_new([StructField::nullable("id", DataType::LONG)])?,
            vec![],
            0,
            HashMap::new(),
        )?;
        let add = Add {
            path: "part-0.parquet".to_string(),
            partition_values: HashMap::new(),
            size: 10,
            modification_time: 1,
            data_change: true,
            stats: None,
            tags: None,
            deletion_vector: None,
            base_row_id: None,
            default_row_commit_version: None,
            clustering_provider: None,
            commit_version: None,
            commit_timestamp: None,
        };
        CommitBuilder::default()
            .with_actions(vec![
                CommitAction::Protocol(protocol.clone()),
                CommitAction::Metadata(metadata.clone()),
                CommitAction::Add(add),
            ])
            .build(
                None,
                Arc::clone(&log_store),
                DeltaOperation::Create {
                    mode: SaveMode::ErrorIfExists,
                    location: url.to_string(),
                    protocol: Box::new(protocol),
                    metadata: Box::new(metadata),
                },
            )
            .await?;

        let session = SessionContext::new().state();
        let snapshot = Arc::new(
            DeltaSnapshot::try_new(
                log_store.as_ref(),
                DeltaSnapshotConfig::default(),
                None,
                None,
            )
            .await?,
        );
        let inv = generate_invocation(SYMLINK_FORMAT_MANIFEST_MODE);
        execute(&session, snapshot, log_store, &inv, lock_table(&url).await?).await?;

        let manifest_path = Path::from(MANIFEST_LOCATION).join(MANIFEST_FILE_NAME);
        let bytes = store.get(&manifest_path).await?.bytes().await?;
        let base = decode_path(url.path()).unwrap();
        let base = base.trim_end_matches('/');
        assert_eq!(
            String::from_utf8(bytes.to_vec()).unwrap(),
            format!("file:{base}/part-0.parquet\n")
        );
        Ok(())
    }

    #[tokio::test]
    async fn cancelled_remote_put_holds_table_until_upload_finishes() -> Result<()> {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let url = Url::parse(&format!("s3://bucket-{}/table/", Uuid::new_v4())).unwrap();
        let path = Path::from(MANIFEST_LOCATION).join(MANIFEST_FILE_NAME);
        let desired = BTreeMap::from([(path.clone(), vec![format!("{url}part-0.parquet")])]);

        let generation = lock_table(&url).await?;
        let pending = Arc::downgrade(&generation);

        // Cancel after scheduling the upload but before its first poll on the
        // current-thread runtime. Only the in-flight task still owns the lock.
        let mut write = Box::pin(write_manifests(&store, &desired, 1, None, &generation));
        assert!(futures::poll!(&mut write).is_pending());
        drop(write);
        drop(generation);
        assert!(pending.upgrade().is_some());

        let _retry = lock_table(&url).await?;
        assert!(pending.upgrade().is_none());
        let bytes = store.get(&path).await?.bytes().await?;
        assert_eq!(
            String::from_utf8(bytes.to_vec()).unwrap(),
            format!("{url}part-0.parquet\n")
        );
        Ok(())
    }

    #[tokio::test]
    async fn object_store_prefix_directory_marker_is_ignored_during_preflight() -> Result<()> {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let manifest_root = Path::from(MANIFEST_LOCATION);
        // Simulate an object store directory marker at `_symlink_format_manifest/`.
        store.put(&manifest_root, PutPayload::new()).await?;
        let stale_manifest = manifest_root.clone().join("p=old").join(MANIFEST_FILE_NAME);
        store
            .put(
                &stale_manifest,
                PutPayload::from_bytes(Bytes::from_static(b"s3://b/t/old.parquet\n")),
            )
            .await?;

        let desired = BTreeMap::from([(
            manifest_root.join("p=new").join(MANIFEST_FILE_NAME),
            vec!["s3://b/t/new.parquet".to_string()],
        )]);
        let (stale, empty_dirs) =
            list_stale_manifests(&store, &desired, &["p".to_string()], None).await?;
        assert_eq!(stale, vec![stale_manifest]);
        assert!(empty_dirs.is_empty());
        Ok(())
    }

    #[tokio::test]
    async fn concurrent_object_store_generate_serializes_snapshot_and_publication() -> Result<()> {
        use std::fmt;
        use std::sync::atomic::{AtomicBool, Ordering};

        use async_trait::async_trait;
        use futures::stream::BoxStream;
        use object_store::{
            CopyOptions, GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta,
            PutMultipartOptions, PutOptions, PutResult,
        };

        #[derive(Debug)]
        struct GatedStore {
            inner: Arc<InMemory>,
            pause_next_manifest_put: AtomicBool,
            entered: Arc<tokio::sync::Notify>,
            release: Arc<tokio::sync::Notify>,
        }

        impl fmt::Display for GatedStore {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                write!(f, "GatedStore")
            }
        }

        #[async_trait]
        impl ObjectStore for GatedStore {
            async fn put_opts(
                &self,
                location: &Path,
                payload: PutPayload,
                options: PutOptions,
            ) -> object_store::Result<PutResult> {
                if location.as_ref().starts_with(MANIFEST_LOCATION)
                    && self.pause_next_manifest_put.swap(false, Ordering::SeqCst)
                {
                    self.entered.notify_one();
                    self.release.notified().await;
                }
                self.inner.put_opts(location, payload, options).await
            }

            async fn put_multipart_opts(
                &self,
                location: &Path,
                options: PutMultipartOptions,
            ) -> object_store::Result<Box<dyn MultipartUpload>> {
                self.inner.put_multipart_opts(location, options).await
            }

            async fn get_opts(
                &self,
                location: &Path,
                options: GetOptions,
            ) -> object_store::Result<GetResult> {
                self.inner.get_opts(location, options).await
            }

            fn delete_stream(
                &self,
                locations: BoxStream<'static, object_store::Result<Path>>,
            ) -> BoxStream<'static, object_store::Result<Path>> {
                self.inner.delete_stream(locations)
            }

            fn list(
                &self,
                prefix: Option<&Path>,
            ) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
                self.inner.list(prefix)
            }

            async fn list_with_delimiter(
                &self,
                prefix: Option<&Path>,
            ) -> object_store::Result<ListResult> {
                self.inner.list_with_delimiter(prefix).await
            }

            async fn copy_opts(
                &self,
                from: &Path,
                to: &Path,
                options: CopyOptions,
            ) -> object_store::Result<()> {
                self.inner.copy_opts(from, to, options).await
            }
        }

        let inner = Arc::new(InMemory::new());
        let entered = Arc::new(tokio::sync::Notify::new());
        let release = Arc::new(tokio::sync::Notify::new());
        let store: Arc<dyn ObjectStore> = Arc::new(GatedStore {
            inner: Arc::clone(&inner),
            pause_next_manifest_put: AtomicBool::new(true),
            entered: Arc::clone(&entered),
            release: Arc::clone(&release),
        });
        let url = Url::parse(&format!("memory:///concurrent-{}/", Uuid::new_v4())).unwrap();
        let log_store =
            default_logstore(Arc::clone(&store), Arc::clone(&store), &url, &StorageConfig);

        let protocol = Protocol::new(1, 2, None, None);
        let metadata = Metadata::try_new(
            None,
            None,
            StructType::try_new([
                StructField::nullable("id", DataType::LONG),
                StructField::nullable("p", DataType::STRING),
            ])?,
            vec!["p".to_string()],
            0,
            HashMap::new(),
        )?;
        let make_add = |part: &str, file: &str| Add {
            path: format!("p={part}/{file}"),
            partition_values: HashMap::from([("p".to_string(), Some(part.to_string()))]),
            size: 10,
            modification_time: 1,
            data_change: true,
            stats: None,
            tags: None,
            deletion_vector: None,
            base_row_id: None,
            default_row_commit_version: None,
            clustering_provider: None,
            commit_version: None,
            commit_timestamp: None,
        };
        let add_a = make_add("a", "part-a.parquet");
        let add_b = make_add("b", "part-b.parquet");
        CommitBuilder::default()
            .with_actions(vec![
                CommitAction::Protocol(protocol.clone()),
                CommitAction::Metadata(metadata.clone()),
                CommitAction::Add(add_a.clone()),
                CommitAction::Add(add_b.clone()),
            ])
            .build(
                None,
                Arc::clone(&log_store),
                DeltaOperation::Create {
                    mode: SaveMode::ErrorIfExists,
                    location: url.to_string(),
                    protocol: Box::new(protocol),
                    metadata: Box::new(metadata),
                },
            )
            .await?;

        let session = SessionContext::new().state();
        let inv = generate_invocation(SYMLINK_FORMAT_MANIFEST_MODE);

        // Request 1 acquires the table lock, loads v0, and pauses during manifest publication.
        let first_session = session.clone();
        let first_log_store = Arc::clone(&log_store);
        let first_url = url.clone();
        let first_inv = inv.clone();
        let first = tokio::spawn(async move {
            let guard = lock_table(&first_url).await?;
            let snapshot = Arc::new(
                DeltaSnapshot::try_new(
                    first_log_store.as_ref(),
                    DeltaSnapshotConfig::default(),
                    None,
                    None,
                )
                .await?,
            );
            execute(&first_session, snapshot, first_log_store, &first_inv, guard).await
        });
        entered.notified().await;

        // Commit v1 (remove p=a, add p=c) while request 1 is in flight.
        let snapshot_v0 = Arc::new(
            DeltaSnapshot::try_new(
                log_store.as_ref(),
                DeltaSnapshotConfig::default(),
                None,
                None,
            )
            .await?,
        );
        let remove_a = Remove {
            path: add_a.path.clone(),
            deletion_timestamp: Some(2),
            data_change: true,
            extended_file_metadata: Some(true),
            partition_values: Some(add_a.partition_values.clone()),
            size: Some(add_a.size),
            stats: None,
            tags: None,
            deletion_vector: None,
            base_row_id: None,
            default_row_commit_version: None,
        };
        let add_c = make_add("c", "part-c.parquet");
        CommitBuilder::default()
            .with_actions(vec![
                CommitAction::Remove(remove_a),
                CommitAction::Add(add_c),
            ])
            .build(
                Some(snapshot_v0),
                Arc::clone(&log_store),
                DeltaOperation::Write {
                    mode: SaveMode::Append,
                    partition_by: Some(vec!["p".to_string()]),
                    predicate: None,
                    overwrite_scope: None,
                },
            )
            .await?;

        // Request 2 must wait on the table lock until request 1 completes, then load v1.
        let second_session = session.clone();
        let second_log_store = Arc::clone(&log_store);
        let second_url = url.clone();
        let second_inv = inv.clone();
        let second = tokio::spawn(async move {
            let guard = lock_table(&second_url).await?;
            let snapshot = Arc::new(
                DeltaSnapshot::try_new(
                    second_log_store.as_ref(),
                    DeltaSnapshotConfig::default(),
                    None,
                    None,
                )
                .await?,
            );
            execute(
                &second_session,
                snapshot,
                second_log_store,
                &second_inv,
                guard,
            )
            .await
        });
        tokio::task::yield_now().await;
        assert!(!second.is_finished());

        release.notify_one();
        first.await.unwrap()?;
        second.await.unwrap()?;

        // Final manifests must match v1 (p=b and p=c present; p=a removed).
        let manifest_root = Path::from(MANIFEST_LOCATION);
        let mut manifests = BTreeMap::new();
        let mut stream = inner.list(Some(&manifest_root));
        while let Some(meta) = stream.next().await.transpose()? {
            let bytes = inner.get(&meta.location).await?.bytes().await?;
            manifests.insert(
                meta.location.to_string(),
                String::from_utf8(bytes.to_vec()).unwrap(),
            );
        }
        let base = url.as_str().trim_end_matches('/');
        assert_eq!(
            manifests,
            BTreeMap::from([
                (
                    format!("{MANIFEST_LOCATION}/p=b/{MANIFEST_FILE_NAME}"),
                    format!("{base}/p=b/part-b.parquet\n"),
                ),
                (
                    format!("{MANIFEST_LOCATION}/p=c/{MANIFEST_FILE_NAME}"),
                    format!("{base}/p=c/part-c.parquet\n"),
                ),
            ])
        );
        Ok(())
    }
}
