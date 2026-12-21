// SPDX-License-Identifier: Apache-2.0

use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::Arc;

use chrono::Utc;
use datafusion::arrow::array::RecordBatch;
use datafusion::common::{Result, exec_err, not_impl_err, plan_err};
use datafusion::execution::TaskContext;
use futures::{StreamExt, TryStreamExt, stream};
use object_store::path::Path;
use object_store::{ObjectMeta, ObjectStore, ObjectStoreExt};
use sail_common_datafusion::lakeprocedure::{LakeProcedureCall, LakeProcedureInvocation};
use serde_json::json;
use url::Url;

use super::{optional_bool, optional_string};
use crate::deletion_vector::resolve_dv_absolute_path;
use crate::delta_log::LogStoreRef;
use crate::schema::arrow_field_physical_name;
use crate::snapshot::DeltaSnapshot;
use crate::spec::utils::{absolute_uri_parts, decode_path, encode_path};
use crate::spec::{DeletionVectorDescriptor, DeltaError, DeltaOperation};
use crate::transaction::{CommitBuilder, CommitProperties, PROTOCOL};

mod lite;
mod managed;

use managed::ManagedVacuum;
pub(super) use managed::{prepare_catalog_read, validate_catalog};

pub(super) async fn execute(
    context: &TaskContext,
    snapshot: Arc<DeltaSnapshot>,
    log_store: LogStoreRef,
    call: &LakeProcedureCall,
    options: &BTreeMap<String, String>,
) -> Result<RecordBatch> {
    let invocation = &call.invocation;
    let flag = |key: &str, default| {
        options
            .get(key)
            .map(|value| value.trim().to_ascii_lowercase().parse::<bool>())
            .transpose()
            .map(|value| value.unwrap_or(default))
            .map_err(|e| DeltaError::generic(e.to_string()))
    };
    let lite = match optional_string(invocation, "mode")? {
        Some(mode) if mode.eq_ignore_ascii_case("LITE") => true,
        Some(mode) if mode.eq_ignore_ascii_case("FULL") => false,
        Some(mode) => return plan_err!("Invalid VACUUM mode: {mode}"),
        None => flag("spark.databricks.delta.vacuum.lite.enabled", false)?,
    };
    let dry_run = optional_bool(invocation, "dry_run")?.unwrap_or(false);
    let ignore_window = flag(
        "spark.databricks.delta.vacuum.retentionWindowIgnore.enabled",
        true,
    )?;
    let safety = flag(
        "spark.databricks.delta.retentionDurationCheck.enabled",
        true,
    )?;
    let logging = flag("spark.databricks.delta.vacuum.logging.enabled", true)?;
    let default_retention = i64::try_from(
        snapshot
            .table_properties()
            .deleted_file_retention_duration()
            .as_millis(),
    )
    .map_err(|_| DeltaError::generic("Delta retention exceeds i64 milliseconds"))?;
    let specified = optional_string(invocation, "retention_hours")?
        .map(|hours| {
            let hours = hours
                .parse::<f64>()
                .map_err(|e| DeltaError::generic(e.to_string()))?;
            if !hours.is_finite() || hours < 0.0 || hours.round() > i64::MAX as f64 / 3_600_000.0 {
                return Err(DeltaError::generic(
                    "VACUUM retention must be finite and non-negative",
                ));
            }
            Ok((hours.round() as i64) * 3_600_000)
        })
        .transpose()?
        .filter(|millis| !ignore_window || *millis == 0);
    let retention = specified.unwrap_or(default_retention);
    if safety && retention < default_retention {
        return plan_err!(
            "VACUUM retention is shorter than delta.deletedFileRetentionDuration; set spark.databricks.delta.retentionDurationCheck.enabled=false to explicitly disable the retention check"
        );
    }
    let cutoff = Utc::now()
        .timestamp_millis()
        .checked_sub(retention)
        .ok_or_else(|| DeltaError::generic("VACUUM retention timestamp overflow"))?;
    crate::procedure::managed::verify_commit_sizes(&snapshot, &log_store).await?;
    let mut protected = protected_files(&snapshot, cutoff)?;
    // A ratified change file can be older than the commit that introduced it.
    if !lite && let Some(catalog) = &snapshot.load_config().catalog_managed_commits {
        for commit in &catalog.commits {
            if commit
                .in_commit_timestamp
                .is_none_or(|timestamp| timestamp >= cutoff)
            {
                lite::protect_commit_range(
                    &snapshot,
                    &log_store,
                    commit.version,
                    commit.version,
                    &mut protected,
                )
                .await?;
            }
        }
    }
    let store = log_store.object_store(None);
    let root = snapshot.table_url();
    let concurrency = context.session_config().target_partitions();
    let mut directories = HashSet::new();
    let mut progress = lite::LastVacuumInfo::default();
    let mut candidates = Vec::new();
    let mut dry_paths = Vec::new();
    let (count, bytes) = if lite {
        let (files, info) = lite::discover(&snapshot, &log_store, cutoff, &protected).await?;
        if dry_run {
            dry_paths.extend(files.into_keys());
            (0, 0)
        } else {
            progress = info;
            let count = files.len();
            let bytes = total_bytes(files.values().copied())?;
            candidates = lite::stat_candidates(store.as_ref(), files, concurrency).await?;
            (count, bytes)
        }
    } else {
        let partition_names = snapshot
            .metadata()
            .partition_columns()
            .iter()
            .map(|name| {
                let field = snapshot.schema().field_with_name(name)?;
                Ok(
                    arrow_field_physical_name(field, snapshot.effective_column_mapping_mode())
                        .to_string(),
                )
            })
            .collect::<Result<Vec<_>>>()?;
        let mut listing = store.list(None);
        while let Some(meta) = listing.try_next().await? {
            if hidden(&meta.location, &partition_names) {
                continue;
            }
            if logging && !dry_run {
                record_parent_directories(&mut directories, &meta.location);
            }
            if meta.last_modified.timestamp_millis() < cutoff && !protected.contains(&meta.location)
            {
                candidates.push(meta);
            }
        }
        (
            candidates.len(),
            total_bytes(candidates.iter().map(|file| file.size))?,
        )
    };
    let mut catalog = None;
    let mut latest = snapshot.clone();
    if snapshot.protocol().is_catalog_managed() {
        let managed = ManagedVacuum { context, call };
        let (lakehouse, refreshed) = managed
            .refresh(&snapshot, &log_store, cutoff, &mut protected)
            .await?;
        latest = refreshed;
        catalog = Some((managed, lakehouse));
    }
    if dry_run {
        return dry_run_result(
            invocation,
            root,
            dry_paths
                .iter()
                .chain(candidates.iter().map(|file| &file.location))
                .filter(|path| !protected.contains(*path)),
        );
    }

    let commit_properties = logging
        .then(|| CommitProperties::with_checksum_config(context.session_config()))
        .transpose()?;
    if let Some(properties) = &commit_properties {
        let start_metrics = HashMap::from([
            ("numFilesToDelete".to_string(), json!(count)),
            ("sizeOfDataToDelete".to_string(), json!(bytes)),
        ]);
        let properties = properties.clone().with_operation_metrics(start_metrics);
        let operation = DeltaOperation::VacuumStart {
            retention_check_enabled: safety,
            specified_retention_millis: specified,
            default_retention_millis: default_retention,
        };
        if let Some((managed, lakehouse)) = &mut catalog {
            let version = managed
                .commit(
                    lakehouse,
                    latest.clone(),
                    &log_store,
                    &operation,
                    properties,
                )
                .await?;
            (*lakehouse, latest) = managed
                .refresh(&latest, &log_store, cutoff, &mut protected)
                .await?;
            if latest.version() < version {
                return exec_err!("Delta catalog has not confirmed the VACUUM START version");
            }
        } else {
            CommitBuilder::from(properties)
                .build(Some(snapshot.clone()), log_store.clone(), operation)
                .await?;
        }
    }
    if catalog.is_none() {
        // Protect references committed while discovery was running.
        latest = Arc::new(
            DeltaSnapshot::try_new(
                log_store.as_ref(),
                snapshot.load_config().clone(),
                None,
                None,
            )
            .await?,
        );
        PROTOCOL
            .can_write_to_protocol(latest.protocol())
            .map_err(DeltaError::from)?;
        if latest.metadata() != snapshot.metadata() || latest.protocol() != snapshot.protocol() {
            return exec_err!(
                "Delta metadata or protocol changed during VACUUM discovery; retry the operation"
            );
        }
        if latest.protocol().is_catalog_managed() {
            return not_impl_err!(
                "VACUUM cannot delete files after the table becomes catalog-managed"
            );
        }
        protected = protected_files(&latest, cutoff)?;
        if lite && !candidates.is_empty() && latest.version() > snapshot.version() {
            lite::protect_commit_range(
                &latest,
                &log_store,
                snapshot.version() + 1,
                latest.version(),
                &mut protected,
            )
            .await?;
        }
    }
    let guard = catalog
        .as_ref()
        .map(|(managed, _)| (managed, latest.as_ref()));
    let deleted =
        delete_candidates(store.clone(), &candidates, &protected, concurrency, guard).await?;
    if let Some(properties) = commit_properties {
        let end_metrics = HashMap::from([
            ("numDeletedFiles".to_string(), json!(deleted)),
            (
                "numVacuumedDirectories".to_string(),
                json!(directories.len() + 1),
            ),
        ]);
        let properties = properties.with_operation_metrics(end_metrics);
        let operation = DeltaOperation::VacuumEnd {};
        if let Some((managed, lakehouse)) = catalog {
            managed
                .commit(&lakehouse, latest, &log_store, &operation, properties)
                .await?;
        } else {
            CommitBuilder::from(properties)
                .build(Some(latest), log_store, operation)
                .await?;
        }
    }
    // A failed progress write may require a longer scan on the next run.
    let persist_result = if lite {
        progress.persist(store.as_ref(), root).await
    } else {
        lite::LastVacuumInfo::persist_reset(store.as_ref(), root).await
    };
    if let Err(err) = persist_result {
        log::warn!("Failed to save Delta VACUUM progress: {err}");
    }
    result(
        invocation,
        vec![display_path(root)?.trim_end_matches('/').to_string()],
    )
}

fn total_bytes(mut sizes: impl Iterator<Item = u64>) -> Result<u64> {
    Ok(sizes.try_fold(0_u64, |total, size| {
        total
            .checked_add(size)
            .ok_or_else(|| DeltaError::generic("VACUUM byte count overflow"))
    })?)
}

fn dry_run_result<'a>(
    invocation: &LakeProcedureInvocation,
    root: &Url,
    paths: impl Iterator<Item = &'a Path>,
) -> Result<RecordBatch> {
    let mut paths = paths
        .map(|path| absolute_path(root, path))
        .collect::<Result<Vec<_>>>()?;
    paths.sort();
    result(invocation, paths)
}

fn record_parent_directories(directories: &mut HashSet<Path>, file: &Path) {
    let mut parent = file.parent();
    while let Some(path) = parent {
        if path == Path::ROOT || directories.contains(&path) {
            break;
        }
        parent = path.parent();
        directories.insert(path);
    }
}

async fn delete_candidates(
    store: Arc<dyn ObjectStore>,
    candidates: &[ObjectMeta],
    protected: &HashSet<Path>,
    concurrency: usize,
    guard: Option<(&ManagedVacuum<'_>, &DeltaSnapshot)>,
) -> Result<u64> {
    let mut deleted = 0;
    // Bound the interval between identity checks and deletion while allowing backend batching.
    for batch in candidates.chunks(1000) {
        let checks =
            batch
                .iter()
                .filter(|candidate| !protected.contains(&candidate.location))
                .map(|candidate| {
                    let store = store.clone();
                    let candidate = candidate.clone();
                    async move {
                        let current = match store.head(&candidate.location).await {
                            Ok(meta) => meta,
                            Err(object_store::Error::NotFound { .. }) => return Ok(None),
                            Err(error) => return Err(error),
                        };
                        Ok(same_listed_object(&candidate, &current)
                            .then(|| candidate.location.clone()))
                    }
                })
                .collect::<Vec<_>>();
        let locations = stream::iter(checks)
            .buffer_unordered(concurrency.max(1))
            .try_filter_map(|path| futures::future::ready(Ok(path)))
            .try_collect::<Vec<_>>()
            .await?;
        if let Some((managed, snapshot)) = guard
            && !locations.is_empty()
        {
            // The catalog has no atomic compare-and-delete. Recheck each batch after HEAD.
            managed.check_before_delete(snapshot).await?;
        }
        let mut results = store.delete_stream(stream::iter(locations.into_iter().map(Ok)).boxed());
        while let Some(result) = results.next().await {
            match result {
                Ok(_) => deleted += 1,
                Err(object_store::Error::NotFound { .. }) => {}
                Err(error) => return Err(error.into()),
            }
        }
    }
    Ok(deleted)
}

fn same_listed_object(listed: &ObjectMeta, current: &ObjectMeta) -> bool {
    // HTTP HEAD parses RFC-2822 Last-Modified with second precision, while XML LIST on
    // S3-compatible and GCS stores can carry sub-second timestamps; LIST also omits object
    // versions across S3, GCS, and Azure, and Azure XML LIST omits ETag quotes.
    let same_time = if current.last_modified.timestamp_subsec_nanos() == 0 {
        current.last_modified.timestamp() == listed.last_modified.timestamp()
    } else {
        current.last_modified == listed.last_modified
    };
    let same_etag = match (&listed.e_tag, &current.e_tag) {
        (Some(left), Some(right)) => left.trim_matches('"') == right.trim_matches('"'),
        (left, right) => left == right,
    };
    current.location == listed.location
        && current.size == listed.size
        && same_time
        && same_etag
        && listed
            .version
            .as_ref()
            .is_none_or(|version| current.version.as_ref() == Some(version))
}

fn result(invocation: &LakeProcedureInvocation, paths: Vec<String>) -> Result<RecordBatch> {
    let rows = paths
        .into_iter()
        .map(|path| json!({"path": path}))
        .collect::<Vec<_>>();
    serde_arrow::to_record_batch(invocation.procedure.schema().fields(), &rows)
        .map_err(|e| DeltaError::generic_err(e).into())
}

fn protected_files(snapshot: &DeltaSnapshot, cutoff: i64) -> Result<HashSet<Path>> {
    let mut files = HashSet::new();
    for add in snapshot.adds() {
        protect(
            &mut files,
            snapshot.table_url(),
            &add.path,
            add.deletion_vector.as_ref(),
        )?;
    }
    for remove in snapshot.removes() {
        if remove.deletion_timestamp.unwrap_or(0) >= cutoff {
            protect(
                &mut files,
                snapshot.table_url(),
                &remove.path,
                remove.deletion_vector.as_ref(),
            )?;
        }
    }
    Ok(files)
}

fn protect(
    files: &mut HashSet<Path>,
    root: &Url,
    path: &str,
    dv: Option<&DeletionVectorDescriptor>,
) -> Result<()> {
    if let Some(path) = action_path(root, path)? {
        files.insert(path);
    }
    // Older writers may have persisted a relative file name with an unescaped colon.
    // Protect the literal relative object too; `scheme://` cannot name such an object.
    if absolute_uri_parts(path).is_some_and(|(_, rest)| !rest.starts_with("//")) {
        let encoded = encode_path(&decode_path(path).map_err(DeltaError::generic_err)?);
        let url = root
            .join(&format!("./{encoded}"))
            .map_err(DeltaError::generic_err)?;
        if let Some(path) = relative_path(root, &url)? {
            files.insert(path);
        }
    }
    if let Some(dv) = dv
        && let Some(url) = resolve_dv_absolute_path(root, dv)?
        && let Some(path) = relative_path(root, &url)?
    {
        files.insert(path);
    }
    Ok(())
}

fn action_path(root: &Url, path: &str) -> Result<Option<Path>> {
    // Protection compares physical objects, not log-action identities.
    let is_absolute_uri = absolute_uri_parts(path).is_some();
    let decoded = decode_path(path).map_err(DeltaError::generic_err)?;
    let path = decoded.as_str();
    // Hadoop absolute paths have an absolute path component, not merely a scheme.
    let absolute_uri = absolute_uri_parts(path).filter(|_| is_absolute_uri);
    let encoded = encode_path(path);
    let mut url = if let Some((scheme, rest)) = absolute_uri {
        if scheme.eq_ignore_ascii_case(root.scheme())
            && (!rest.starts_with("//") || rest.starts_with("///"))
        {
            // Qualify before parsing: special URL schemes otherwise infer a host from the path.
            let mut qualified = root.clone();
            qualified.set_path(&encode_path(rest.strip_prefix("//").unwrap_or(rest)));
            Ok(qualified)
        } else {
            Url::parse(&encoded)
        }
    } else if path.starts_with('/') {
        root.join(&encoded)
    } else {
        root.join(&format!("./{encoded}"))
    }
    .map_err(DeltaError::generic_err)?;
    // Qualify a missing authority with the table's filesystem, never replace a host.
    if url.scheme() == root.scheme() && url.host_str().is_none() {
        let mut qualified = root.clone();
        qualified.set_path(url.path());
        url = qualified;
    }
    relative_path(root, &url)
}

pub(super) fn relative_path(root: &Url, url: &Url) -> Result<Option<Path>> {
    if root.scheme() != url.scheme()
        || root.host_str() != url.host_str()
        || root.port() != url.port()
    {
        return Ok(None);
    }
    let base = Path::from_url_path(root.path())?;
    let path = Path::from_url_path(url.path())?;
    Ok(path.prefix_match(&base).map(Path::from_iter))
}

fn absolute_path(root: &Url, path: &Path) -> Result<String> {
    let url = root
        .join(&format!("./{}", encode_path(path.as_ref())))
        .map_err(DeltaError::generic_err)?;
    display_path(&url)
}

fn display_path(url: &Url) -> Result<String> {
    // Hadoop Path strings expose the physical path, including literal percent signs.
    let path = decode_path(url.path()).map_err(DeltaError::generic_err)?;
    Ok(format!("{}{path}", &url[..url::Position::BeforePath]))
}

fn hidden(path: &Path, partition_names: &[String]) -> bool {
    path.as_ref().split('/').any(|part| {
        part == "metadata"
            || ((part.starts_with('.') || part.starts_with('_'))
                && !matches!(part, "_change_data" | "_delta_index")
                && !partition_names
                    .iter()
                    .any(|name| part.starts_with(&format!("{name}="))))
    })
}

#[cfg(test)]
#[expect(clippy::unwrap_used)]
mod tests {
    use std::fmt;
    use std::sync::Mutex;

    use async_trait::async_trait;
    use futures::stream::BoxStream;
    use object_store::memory::InMemory;
    use object_store::{
        CopyOptions, GetOptions, GetResult, ListResult, MultipartUpload, PutMultipartOptions,
        PutOptions, PutPayload, PutResult,
    };

    use super::*;
    use crate::spec::TableFeature;

    #[test]
    fn vacuum_resolves_relative_object_paths() {
        for root in ["file:///table%20%23/", "s3://bucket/table%20%23/"] {
            let root = Url::parse(root).unwrap();
            for (path, encoded) in [
                ("plain.parquet", "plain.parquet"),
                ("data:0001.parquet", "data:0001.parquet"),
                ("nested/data:0002.parquet", "nested/data:0002.parquet"),
                ("data:/nested.parquet", "data:/nested.parquet"),
                ("1scheme:/nested.parquet", "1scheme:/nested.parquet"),
                ("+scheme:/nested.parquet", "+scheme:/nested.parquet"),
                ("-scheme:/nested.parquet", "-scheme:/nested.parquet"),
                (".scheme:/nested.parquet", ".scheme:/nested.parquet"),
                ("space #/%3A?*.parquet", "space%20%23/%253A%3F%2A.parquet"),
            ] {
                let mut files = HashSet::new();
                protect(&mut files, &root, encoded, None).unwrap();
                let object = Path::parse(path).unwrap();
                assert_eq!(files, HashSet::from([object.clone()]), "{root} {path}");
                assert_eq!(
                    absolute_path(&root, &object).unwrap(),
                    format!("{}{path}", display_path(&root).unwrap())
                );
            }
        }
    }

    #[test]
    fn vacuum_protects_only_in_table_absolute_paths() {
        for root in [
            "file:///table/",
            "s3://bucket/table/",
            "https://bucket.s3.amazonaws.com/table/",
        ] {
            let root = Url::parse(root).unwrap();
            for (path, expected) in [
                ("/table/data.parquet".to_string(), true),
                (format!("{root}data.parquet"), true),
                (format!("{}:///table/data.parquet", root.scheme()), true),
                ("foreign://bucket/table/data.parquet".to_string(), false),
                ("/table-other/data.parquet".to_string(), false),
                (
                    format!("{}://other/table/data.parquet", root.scheme()),
                    false,
                ),
                (
                    format!(
                        "{}/outside/data.parquet",
                        &root[..url::Position::BeforePath]
                    ),
                    false,
                ),
                ("//other/table/data.parquet".to_string(), false),
            ] {
                let mut files = HashSet::new();
                protect(&mut files, &root, &path, None).unwrap();
                let expected = if expected {
                    HashSet::from([Path::from("data.parquet")])
                } else {
                    HashSet::new()
                };
                assert_eq!(files, expected, "{root} {path}");
            }
        }
        let mut files = HashSet::new();
        let root = Url::parse("s3://bucket/table/").unwrap();
        protect(&mut files, &root, "//bucket/table/data.parquet", None).unwrap();
        assert_eq!(files, HashSet::from([Path::from("data.parquet")]));
    }

    #[test]
    fn vacuum_protects_both_interpretations_of_decoded_scheme_paths() {
        for root in [
            "file:///table/",
            "s3://bucket/table/",
            "https://bucket.s3.amazonaws.com/table/",
        ] {
            let root = Url::parse(root).unwrap();
            for (suffix, relative) in [
                ("/table/data.parquet", Some("data.parquet")),
                ("/table/space #/%3A?.parquet", Some("space #/%3A?.parquet")),
                ("/outside/data.parquet", None),
            ] {
                let path = format!("{}:{suffix}", root.scheme());
                let mut files = HashSet::new();
                protect(&mut files, &root, &encode_path(&path), None).unwrap();
                let object = Path::parse(&path).unwrap();
                let mut expected = HashSet::from([object.clone()]);
                if let Some(relative) = relative {
                    expected.insert(Path::parse(relative).unwrap());
                }
                assert_eq!(files, expected, "{root} {path}");
                assert_eq!(
                    absolute_path(&root, &object).unwrap(),
                    format!("{}{path}", display_path(&root).unwrap())
                );
            }
            let mut files = HashSet::new();
            protect(&mut files, &root, "foreign:/table/data.parquet", None).unwrap();
            assert_eq!(
                files,
                HashSet::from([Path::from("foreign:/table/data.parquet")])
            );
        }
    }

    #[test]
    fn vacuum_fails_closed_on_invalid_absolute_paths() {
        for root in ["file:///table/", "s3://bucket/table/"] {
            let root = Url::parse(root).unwrap();
            for path in [
                "s3://bucket:invalid/table/data.parquet",
                "https://bucket:invalid/table/data.parquet",
            ] {
                let mut files = HashSet::new();
                assert!(
                    protect(&mut files, &root, path, None).is_err(),
                    "{root} {path}"
                );
                assert!(files.is_empty());
            }
        }
    }

    #[derive(Debug, Default)]
    struct VacuumStore {
        inner: Arc<InMemory>,
        batches: Arc<Mutex<Vec<Vec<Path>>>>,
        gets: Arc<Mutex<Vec<Path>>>,
        fail_head: bool,
        fail_delete: bool,
        log_only: bool,
    }

    impl fmt::Display for VacuumStore {
        fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            write!(f, "VacuumStore")
        }
    }

    fn denied(path: &Path) -> object_store::Error {
        object_store::Error::PermissionDenied {
            path: path.to_string(),
            source: "access denied".into(),
        }
    }

    #[async_trait]
    impl ObjectStore for VacuumStore {
        async fn put_opts(
            &self,
            location: &Path,
            payload: PutPayload,
            options: PutOptions,
        ) -> object_store::Result<PutResult> {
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
            if self.fail_head && options.head {
                return Err(denied(location));
            }
            if !options.head {
                self.gets.lock().unwrap().push(location.clone());
            }
            self.inner.get_opts(location, options).await
        }

        fn delete_stream(
            &self,
            locations: BoxStream<'static, object_store::Result<Path>>,
        ) -> BoxStream<'static, object_store::Result<Path>> {
            let batches = self.batches.clone();
            let inner = self.inner.clone();
            let fail = self.fail_delete;
            stream::once(async move {
                let paths = locations.try_collect::<Vec<_>>().await?;
                batches.lock().unwrap().push(paths.clone());
                let results = stream::iter(
                    paths.into_iter().map(
                        move |path| {
                            if fail { Err(denied(&path)) } else { Ok(path) }
                        },
                    ),
                )
                .boxed();
                Ok::<_, object_store::Error>(inner.delete_stream(results))
            })
            .try_flatten()
            .boxed()
        }

        fn list(
            &self,
            prefix: Option<&Path>,
        ) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
            if self.log_only {
                assert_eq!(prefix, Some(&crate::spec::delta_log_root_path()));
            }
            self.inner.list(prefix)
        }

        async fn list_with_delimiter(
            &self,
            prefix: Option<&Path>,
        ) -> object_store::Result<ListResult> {
            if self.log_only {
                assert_eq!(prefix, Some(&crate::spec::delta_log_root_path()));
            }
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

    #[tokio::test]
    async fn vacuum_protection_requires_the_complete_ratified_commit_after_head() {
        use crate::delta_log::{StorageConfig, default_logstore};
        use crate::snapshot::{
            CatalogManagedCommitFile, CatalogManagedCommitSet, DeltaSnapshotConfig,
            catalog_managed_commit_path,
        };
        use crate::spec::{DataType, Metadata, Protocol, StructField, StructType, commit_path};

        let store = Arc::new(InMemory::new());
        let root = Url::parse("memory:///table/").unwrap();
        let log_store = default_logstore(store.clone(), store.clone(), &root, &StorageConfig);
        let info =
            r#"{"commitInfo":{"timestamp":1000,"inCommitTimestamp":1000,"operation":"UPDATE"}}"#;
        let cdc = r#"{"cdc":{"path":"_change_data/a","size":42,"partitionValues":{},"dataChange":false}}"#;
        let actions = format!("{info}\n{cdc}");
        let file_name = "00000000000000000001.staged.json".to_string();
        let staged = catalog_managed_commit_path(&file_name);
        let config = DeltaSnapshotConfig {
            catalog_managed_commits: Some(CatalogManagedCommitSet {
                latest_table_version: 1,
                commits: vec![CatalogManagedCommitFile {
                    version: 1,
                    file_name,
                    file_size: actions.len() as i64,
                    file_modification_timestamp: 1000,
                    in_commit_timestamp: Some(1000),
                }],
            }),
            ..Default::default()
        };
        let snapshot = DeltaSnapshot::from_metadata_only_parts(
            log_store.as_ref(),
            config,
            1,
            Protocol::new(
                3,
                7,
                Some(vec![TableFeature::CatalogManaged]),
                Some(vec![
                    TableFeature::CatalogManaged,
                    TableFeature::InCommitTimestamp,
                ]),
            ),
            Metadata::try_new(
                None,
                None,
                StructType::try_new([StructField::not_null("id", DataType::LONG)]).unwrap(),
                vec![],
                0,
                HashMap::new(),
            )
            .unwrap(),
            HashMap::new(),
            HashMap::new(),
            BTreeMap::new(),
        )
        .unwrap();
        store.put(&commit_path(1), info.into()).await.unwrap();
        store.put(&staged, actions.into()).await.unwrap();
        crate::procedure::managed::verify_commit_sizes(&snapshot, &log_store)
            .await
            .unwrap();
        let mut protected = HashSet::new();
        lite::protect_commit_range(&snapshot, &log_store, 1, 1, &mut protected)
            .await
            .unwrap();
        assert!(protected.contains(&Path::from("_change_data/a")));

        // After HEAD, neither an incomplete staged file nor a published copy can
        // certify that the change file is safe to delete.
        store.put(&staged, info.into()).await.unwrap();
        let truncated =
            lite::protect_commit_range(&snapshot, &log_store, 1, 1, &mut HashSet::new()).await;
        store.delete(&staged).await.unwrap();
        let missing =
            lite::protect_commit_range(&snapshot, &log_store, 1, 1, &mut HashSet::new()).await;
        assert_eq!((truncated.is_err(), missing.is_err()), (true, true));
    }

    #[tokio::test]
    async fn vacuum_lite_discovers_files_with_only_log_access() {
        use crate::delta_log::{StorageConfig, default_logstore};
        use crate::spec::{DataType, Metadata, Protocol, StructField, StructType, commit_path};

        let store = Arc::new(VacuumStore {
            fail_head: true,
            log_only: true,
            ..Default::default()
        });
        let root = Url::parse("memory:///table/").unwrap();
        let log_store = default_logstore(store.clone(), store.clone(), &root, &StorageConfig);
        let snapshot = DeltaSnapshot::from_metadata_only_parts(
            log_store.as_ref(),
            Default::default(),
            0,
            Protocol::new(1, 2, None, None),
            Metadata::try_new(
                None,
                None,
                StructType::try_new([StructField::not_null("id", DataType::LONG)]).unwrap(),
                vec![],
                0,
                HashMap::new(),
            )
            .unwrap(),
            HashMap::new(),
            HashMap::new(),
            BTreeMap::new(),
        )
        .unwrap();
        let actions = r#"{"remove":{"path":"old%20file","size":12,"dataChange":false}}
{"remove":{"path":"old%20file","size":12,"dataChange":false}}
{"remove":{"path":"memory:///external/data","size":42,"dataChange":true}}
{"remove":{"path":"%2E%2E/external","size":42,"dataChange":true}}
{"remove":{"path":"_delta_log/00000000000000000000.json","size":42,"dataChange":true}}
{"remove":{"path":"retained","size":42,"dataChange":true}}
{"remove":{"path":"retained","deletionTimestamp":9223372036854775807,"size":42,"dataChange":true}}"#;
        store.put(&commit_path(0), actions.into()).await.unwrap();
        let (files, progress) = lite::discover(&snapshot, &log_store, i64::MAX, &HashSet::new())
            .await
            .unwrap();
        assert_eq!(
            files,
            HashMap::from([(Path::parse("old file").unwrap(), 12)])
        );
        // Commit 0 holds a deferred tombstone at i64::MAX, so progress cannot advance past it.
        assert_eq!(progress.latest_version(), None);
    }

    #[tokio::test]
    async fn vacuum_lite_binary_searches_in_commit_timestamps() {
        use crate::delta_log::{StorageConfig, default_logstore};
        use crate::spec::{DataType, Metadata, Protocol, StructField, StructType, commit_path};

        let store = Arc::new(VacuumStore {
            fail_head: true,
            log_only: true,
            ..Default::default()
        });
        let root = Url::parse("memory:///table/").unwrap();
        let log_store = default_logstore(store.clone(), store.clone(), &root, &StorageConfig);
        let protocol = Protocol::new(1, 7, None, Some(vec![TableFeature::InCommitTimestamp]));
        let metadata = Metadata::try_new(
            None,
            None,
            StructType::try_new([StructField::not_null("id", DataType::LONG)]).unwrap(),
            vec![],
            0,
            HashMap::from([(
                "delta.enableInCommitTimestamps".to_string(),
                "true".to_string(),
            )]),
        )
        .unwrap();
        let latest = 63_i64;
        for version in 0..=latest {
            let ts = (version + 1) * 1_000;
            let mut actions = format!(
                r#"{{"commitInfo":{{"timestamp":{ts},"inCommitTimestamp":{ts},"operation":"WRITE"}}}}"#
            );
            if version == 9 {
                actions.push_str(
                    r#"
{"remove":{"path":"expired.parquet","deletionTimestamp":5000,"size":10,"dataChange":true}}"#,
                );
            }
            store
                .put(&commit_path(version), actions.into())
                .await
                .unwrap();
        }
        let snapshot = DeltaSnapshot::from_metadata_only_parts(
            log_store.as_ref(),
            Default::default(),
            latest,
            protocol.clone(),
            metadata.clone(),
            HashMap::new(),
            HashMap::new(),
            BTreeMap::new(),
        )
        .unwrap();

        // Cutoff at 9_000 selects commit 8 (which has no removals) out of 64 commits without
        // reading commits 9..63 linearly.
        store.gets.lock().unwrap().clear();
        let (files, progress) = lite::discover(&snapshot, &log_store, 9_000, &HashSet::new())
            .await
            .unwrap();
        assert!(files.is_empty());
        assert_eq!(progress.latest_version(), Some(8));
        let boundary_gets = store
            .gets
            .lock()
            .unwrap()
            .iter()
            .filter(|path| path.as_ref().ends_with(".json"))
            .filter(|path| {
                crate::delta_log::parse_commit_version_from_location(path)
                    .is_some_and(|version| version > 8)
            })
            .count();
        assert!(
            boundary_gets <= 8,
            "expected logarithmic ICT boundary probes, saw {boundary_gets}"
        );

        // Cutoff at 10_000 selects commit 9 and discovers its expired removal.
        let (files, progress) = lite::discover(&snapshot, &log_store, 10_000, &HashSet::new())
            .await
            .unwrap();
        assert_eq!(files, HashMap::from([(Path::from("expired.parquet"), 10)]));
        assert_eq!(progress.latest_version(), Some(9));

        // With saved progress at 50 and a longer retention cutoff before commit 50,
        // boundary search stays within 50..=63 and preserves progress.
        store
            .put(
                &crate::spec::delta_log_root_path().join("_last_vacuum_info"),
                br#"{"latestCommitVersionOutsideOfRetentionWindow":50}"#
                    .as_slice()
                    .into(),
            )
            .await
            .unwrap();
        store.gets.lock().unwrap().clear();
        let (files, progress) = lite::discover(&snapshot, &log_store, 40_000, &HashSet::new())
            .await
            .unwrap();
        assert!(files.is_empty());
        assert_eq!(progress.latest_version(), Some(50));
        let probed_below_progress = store
            .gets
            .lock()
            .unwrap()
            .iter()
            .filter_map(crate::delta_log::parse_commit_version_from_location)
            .any(|version| version < 50);
        assert!(!probed_below_progress);

        // If the ICT enablement commit is outside retention, within anchor..=latest, and missing,
        // discovery must fail closed with DELTA_CANNOT_VACUUM_LITE.
        store
            .delete(&crate::spec::delta_log_root_path().join("_last_vacuum_info"))
            .await
            .unwrap();
        store.delete(&commit_path(20)).await.unwrap();
        let metadata_with_enablement = Metadata::try_new(
            None,
            None,
            StructType::try_new([StructField::not_null("id", DataType::LONG)]).unwrap(),
            vec![],
            0,
            HashMap::from([
                (
                    "delta.enableInCommitTimestamps".to_string(),
                    "true".to_string(),
                ),
                (
                    "delta.inCommitTimestampEnablementVersion".to_string(),
                    "20".to_string(),
                ),
                (
                    "delta.inCommitTimestampEnablementTimestamp".to_string(),
                    "21000".to_string(),
                ),
            ]),
        )
        .unwrap();
        let enablement_snapshot = DeltaSnapshot::from_metadata_only_parts(
            log_store.as_ref(),
            Default::default(),
            latest,
            protocol,
            metadata_with_enablement,
            HashMap::new(),
            HashMap::new(),
            BTreeMap::new(),
        )
        .unwrap();
        let err = lite::discover(&enablement_snapshot, &log_store, 21_500, &HashSet::new())
            .await
            .unwrap_err();
        assert!(err.to_string().contains("DELTA_CANNOT_VACUUM_LITE"));

        // An invalid enablementVersion > latest must return a clean error rather than panicking.
        let future_enablement_metadata = Metadata::try_new(
            None,
            None,
            StructType::try_new([StructField::not_null("id", DataType::LONG)]).unwrap(),
            vec![],
            0,
            HashMap::from([
                (
                    "delta.enableInCommitTimestamps".to_string(),
                    "true".to_string(),
                ),
                (
                    "delta.inCommitTimestampEnablementVersion".to_string(),
                    (latest + 5).to_string(),
                ),
                (
                    "delta.inCommitTimestampEnablementTimestamp".to_string(),
                    "1000".to_string(),
                ),
            ]),
        )
        .unwrap();
        let future_enablement_snapshot = DeltaSnapshot::from_metadata_only_parts(
            log_store.as_ref(),
            Default::default(),
            latest,
            Protocol::new(1, 7, None, Some(vec![TableFeature::InCommitTimestamp])),
            future_enablement_metadata,
            HashMap::new(),
            HashMap::new(),
            BTreeMap::new(),
        )
        .unwrap();
        for cutoff in [500_i64, 50_000_i64] {
            let err = lite::discover(
                &future_enablement_snapshot,
                &log_store,
                cutoff,
                &HashSet::new(),
            )
            .await
            .unwrap_err();
            assert!(
                err.to_string()
                    .contains("delta.inCommitTimestampEnablementVersion")
            );
        }
    }

    #[tokio::test]
    async fn vacuum_lite_keeps_progress_before_deferred_removals() {
        use crate::delta_log::{StorageConfig, default_logstore};
        use crate::spec::{DataType, Metadata, Protocol, StructField, StructType, commit_path};

        let store = Arc::new(VacuumStore {
            fail_head: true,
            log_only: true,
            ..Default::default()
        });
        let root = Url::parse("memory:///table/").unwrap();
        let log_store = default_logstore(store.clone(), store.clone(), &root, &StorageConfig);
        let protocol = Protocol::new(1, 7, None, Some(vec![TableFeature::InCommitTimestamp]));
        let metadata = Metadata::try_new(
            None,
            None,
            StructType::try_new([StructField::not_null("id", DataType::LONG)]).unwrap(),
            vec![],
            0,
            HashMap::from([(
                "delta.enableInCommitTimestamps".to_string(),
                "true".to_string(),
            )]),
        )
        .unwrap();
        let commits = [
            // v0: external / _delta_log deferred removals must not stall progress
            r#"{"commitInfo":{"timestamp":1000,"inCommitTimestamp":1000,"operation":"CREATE"}}
{"remove":{"path":"memory:///external/a","deletionTimestamp":99999,"size":10,"dataChange":true}}
{"remove":{"path":"_delta_log/00000000000000000000.json","deletionTimestamp":99999,"size":10,"dataChange":true}}"#,
            // v1: expired removal
            r#"{"commitInfo":{"timestamp":2000,"inCommitTimestamp":2000,"operation":"DELETE"}}
{"remove":{"path":"f1.parquet","deletionTimestamp":2000,"size":11,"dataChange":true}}"#,
            // v2: deferred in-table removal (deletionTimestamp >= cutoff 5000)
            r#"{"commitInfo":{"timestamp":3000,"inCommitTimestamp":3000,"operation":"DELETE"}}
{"remove":{"path":"f2.parquet","deletionTimestamp":8000,"size":22,"dataChange":true}}"#,
            // v3: expired removal after the deferred commit
            r#"{"commitInfo":{"timestamp":4000,"inCommitTimestamp":4000,"operation":"DELETE"}}
{"remove":{"path":"f3.parquet","deletionTimestamp":4000,"size":33,"dataChange":true}}"#,
        ];
        for (version, content) in commits.into_iter().enumerate() {
            store
                .put(&commit_path(version as i64), content.into())
                .await
                .unwrap();
        }
        let snapshot = DeltaSnapshot::from_metadata_only_parts(
            log_store.as_ref(),
            Default::default(),
            3,
            protocol,
            metadata,
            HashMap::new(),
            HashMap::new(),
            BTreeMap::new(),
        )
        .unwrap();

        let (files, progress) = lite::discover(&snapshot, &log_store, 5_000, &HashSet::new())
            .await
            .unwrap();
        assert_eq!(
            files,
            HashMap::from([
                (Path::from("f1.parquet"), 11),
                (Path::from("f3.parquet"), 33),
            ])
        );
        // Progress must stop at v1 so v2 is revisited once f2's deletionTimestamp expires.
        assert_eq!(progress.latest_version(), Some(1));

        // Persist progress = 1 and re-run once cutoff advances past 8_000.
        progress.persist(store.as_ref(), &root).await.unwrap();
        let (files, progress) = lite::discover(&snapshot, &log_store, 9_000, &HashSet::new())
            .await
            .unwrap();
        assert_eq!(
            files,
            HashMap::from([
                (Path::from("f2.parquet"), 22),
                (Path::from("f3.parquet"), 33),
            ])
        );
        assert_eq!(progress.latest_version(), Some(3));
    }

    #[tokio::test]
    async fn vacuum_lite_resolves_pruned_historical_ict_via_checksum() {
        use crate::delta_log::{StorageConfig, default_logstore};
        use crate::spec::{
            DataType, Metadata, Protocol, StructField, StructType, VersionChecksum, checksum_path,
            commit_path,
        };

        let store = Arc::new(VacuumStore {
            fail_head: true,
            log_only: true,
            ..Default::default()
        });
        let root = Url::parse("memory:///table/").unwrap();
        let log_store = default_logstore(store.clone(), store.clone(), &root, &StorageConfig);
        let protocol = Protocol::new(1, 7, None, Some(vec![TableFeature::InCommitTimestamp]));
        let ict_metadata = Metadata::try_new(
            None,
            None,
            StructType::try_new([StructField::not_null("id", DataType::LONG)]).unwrap(),
            vec![],
            0,
            HashMap::from([(
                "delta.enableInCommitTimestamps".to_string(),
                "true".to_string(),
            )]),
        )
        .unwrap();
        let disabled_metadata = Metadata::try_new(
            None,
            None,
            StructType::try_new([StructField::not_null("id", DataType::LONG)]).unwrap(),
            vec![],
            0,
            HashMap::from([(
                "delta.enableInCommitTimestamps".to_string(),
                "false".to_string(),
            )]),
        )
        .unwrap();
        // Pruned v0; v1 had ICT enabled (with future ICT > cutoff), v2 disabled ICT and has checkpoint.
        let future_ict = Utc::now().timestamp_millis() + 3_600_000;
        let v1_json = format!(
            r#"{{"commitInfo":{{"timestamp":{future_ict},"inCommitTimestamp":{future_ict},"operation":"UPDATE"}}}}
{{"cdc":{{"path":"_change_data/c1.parquet","partitionValues":{{}},"size":15,"dataChange":false}}}}"#
        );
        let v2_json = format!(
            r#"{{"metaData":{}}}
{{"commitInfo":{{"timestamp":1000,"operation":"SET TBLPROPERTIES"}}}}"#,
            serde_json::to_string(&disabled_metadata).unwrap()
        );
        store.put(&commit_path(1), v1_json.into()).await.unwrap();
        store.put(&commit_path(2), v2_json.into()).await.unwrap();
        store
            .put(
                &crate::spec::delta_log_root_path().join("00000000000000000002.checkpoint.parquet"),
                b"placeholder-checkpoint".as_slice().into(),
            )
            .await
            .unwrap();
        store
            .put(
                &crate::spec::delta_log_root_path().join("_last_vacuum_info"),
                br#"{"latestCommitVersionOutsideOfRetentionWindow":1}"#
                    .as_slice()
                    .into(),
            )
            .await
            .unwrap();
        let crc1 = VersionChecksum {
            txn_id: None,
            table_size_bytes: 0,
            num_files: 0,
            num_deleted_records_opt: None,
            num_deletion_vectors_opt: None,
            num_metadata: 1,
            num_protocol: 1,
            in_commit_timestamp_opt: Some(future_ict),
            set_transactions: None,
            domain_metadata: None,
            metadata: ict_metadata,
            protocol: protocol.clone(),
            file_size_histogram: None,
            deleted_record_counts_histogram_opt: None,
            all_files: None,
        };
        store
            .put(&checksum_path(1), serde_json::to_vec(&crc1).unwrap().into())
            .await
            .unwrap();
        let snapshot = DeltaSnapshot::from_metadata_only_parts(
            log_store.as_ref(),
            Default::default(),
            2,
            protocol,
            disabled_metadata,
            HashMap::new(),
            HashMap::new(),
            BTreeMap::new(),
        )
        .unwrap();

        // With 00001.crc present, v1's ICT is respected and v2 is monotonized after v1,
        // so neither commit is outside retention and progress 1 is preserved.
        let cutoff = Utc::now().timestamp_millis() + 60_000;
        let (files, progress) = lite::discover(&snapshot, &log_store, cutoff, &HashSet::new())
            .await
            .unwrap();
        assert!(files.is_empty());
        assert_eq!(progress.latest_version(), Some(1));

        // Without 00001.crc, anchor..=latest (1..=2) is still contiguous (as on DV or
        // writeChecksumFile=false tables): v1's recorded ICT still protects v2 and preserves
        // progress = 1, and v2 becomes eligible once cutoff passes future_ict + 1.
        store.delete(&checksum_path(1)).await.unwrap();
        let (files, progress) = lite::discover(&snapshot, &log_store, cutoff, &HashSet::new())
            .await
            .unwrap();
        assert!(files.is_empty());
        assert_eq!(progress.latest_version(), Some(1));
        let (files, progress) =
            lite::discover(&snapshot, &log_store, future_ict + 10, &HashSet::new())
                .await
                .unwrap();
        assert!(files.is_empty());
        assert_eq!(progress.latest_version(), Some(2));

        // A corrupt 00001.crc must be ignored rather than failing with a JSON parse error:
        // with anchor..=latest (1..=2) still contiguous, v1's recorded ICT still protects v2.
        store
            .put(&checksum_path(1), b"{corrupt_json".as_slice().into())
            .await
            .unwrap();
        let (files, progress) = lite::discover(&snapshot, &log_store, cutoff, &HashSet::new())
            .await
            .unwrap();
        assert!(files.is_empty());
        assert_eq!(progress.latest_version(), Some(1));

        // Without _last_vacuum_info (anchor = 0, so v0 is missing) and with corrupt 00001.crc,
        // history from anchor is incomplete and v1's ICT state cannot be proven -> fail closed.
        store
            .delete(&crate::spec::delta_log_root_path().join("_last_vacuum_info"))
            .await
            .unwrap();
        let err = lite::discover(&snapshot, &log_store, cutoff, &HashSet::new())
            .await
            .unwrap_err();
        assert!(err.to_string().contains("DELTA_CANNOT_VACUUM_LITE"));
    }

    #[tokio::test]
    async fn vacuum_lite_checks_unreplayable_runs_for_historical_ict() {
        use crate::delta_log::{StorageConfig, default_logstore};
        use crate::spec::{
            DataType, Metadata, Protocol, StructField, StructType, VersionChecksum, checksum_path,
            commit_path,
        };

        let store = Arc::new(VacuumStore {
            fail_head: true,
            log_only: true,
            ..Default::default()
        });
        let root = Url::parse("memory:///table/").unwrap();
        let log_store = default_logstore(store.clone(), store.clone(), &root, &StorageConfig);
        let protocol = Protocol::new(1, 7, None, Some(vec![TableFeature::InCommitTimestamp]));
        let schema = StructType::try_new([StructField::not_null("id", DataType::LONG)]).unwrap();
        let make_metadata = |props: &[(&str, &str)]| {
            Metadata::try_new(
                None,
                None,
                schema.clone(),
                vec![],
                0,
                props
                    .iter()
                    .map(|(k, v)| ((*k).to_string(), (*v).to_string()))
                    .collect(),
            )
            .unwrap()
        };
        let ict_metadata = make_metadata(&[("delta.enableInCommitTimestamps", "true")]);
        let disabled_metadata = make_metadata(&[("delta.enableInCommitTimestamps", "false")]);
        let make_crc = |metadata: Metadata, ict: Option<i64>| VersionChecksum {
            txn_id: None,
            table_size_bytes: 0,
            num_files: 0,
            num_deleted_records_opt: None,
            num_deletion_vectors_opt: None,
            num_metadata: 1,
            num_protocol: 1,
            in_commit_timestamp_opt: ict,
            set_transactions: None,
            domain_metadata: None,
            metadata,
            protocol: protocol.clone(),
            file_size_histogram: None,
            deleted_record_counts_histogram_opt: None,
            all_files: None,
        };

        // Case 1: v0 pruned, v1 expired (ICT = 1_000 <= cutoff), v2 disabled ICT + checkpoint (recent mtime > cutoff).
        let cutoff = Utc::now().timestamp_millis() - 60_000;
        let v1_json = r#"{"commitInfo":{"timestamp":1000,"inCommitTimestamp":1000,"operation":"DELETE"}}
{"remove":{"path":"old.parquet","deletionTimestamp":1000,"size":10,"dataChange":true}}"#;
        let v2_json = format!(
            r#"{{"metaData":{}}}
{{"commitInfo":{{"timestamp":2000,"operation":"SET TBLPROPERTIES"}}}}"#,
            serde_json::to_string(&disabled_metadata).unwrap()
        );
        store.put(&commit_path(1), v1_json.into()).await.unwrap();
        store.put(&commit_path(2), v2_json.into()).await.unwrap();
        store
            .put(
                &checksum_path(1),
                serde_json::to_vec(&make_crc(ict_metadata.clone(), Some(1_000)))
                    .unwrap()
                    .into(),
            )
            .await
            .unwrap();
        store
            .put(
                &checksum_path(2),
                serde_json::to_vec(&make_crc(disabled_metadata.clone(), None))
                    .unwrap()
                    .into(),
            )
            .await
            .unwrap();
        store
            .put(
                &crate::spec::delta_log_root_path().join("00000000000000000002.checkpoint.parquet"),
                b"placeholder-checkpoint".as_slice().into(),
            )
            .await
            .unwrap();
        let disabled_snapshot = DeltaSnapshot::from_metadata_only_parts(
            log_store.as_ref(),
            Default::default(),
            2,
            protocol.clone(),
            disabled_metadata.clone(),
            HashMap::new(),
            HashMap::new(),
            BTreeMap::new(),
        )
        .unwrap();
        let err = lite::discover(&disabled_snapshot, &log_store, cutoff, &HashSet::new())
            .await
            .unwrap_err();
        assert!(err.to_string().contains("DELTA_CANNOT_VACUUM_LITE"));

        // Case 2: _last_vacuum_info = 1, v0 pruned, v1 expired, v2 missing, v3 disabled ICT + checkpoint (recent).
        store.delete(&commit_path(2)).await.unwrap();
        store.delete(&checksum_path(2)).await.unwrap();
        store
            .delete(
                &crate::spec::delta_log_root_path().join("00000000000000000002.checkpoint.parquet"),
            )
            .await
            .unwrap();
        let v3_json = format!(
            r#"{{"metaData":{}}}
{{"commitInfo":{{"timestamp":3000,"operation":"SET TBLPROPERTIES"}}}}"#,
            serde_json::to_string(&disabled_metadata).unwrap()
        );
        store.put(&commit_path(3), v3_json.into()).await.unwrap();
        store
            .put(
                &checksum_path(3),
                serde_json::to_vec(&make_crc(disabled_metadata.clone(), None))
                    .unwrap()
                    .into(),
            )
            .await
            .unwrap();
        store
            .put(
                &crate::spec::delta_log_root_path().join("00000000000000000003.checkpoint.parquet"),
                b"placeholder-checkpoint".as_slice().into(),
            )
            .await
            .unwrap();
        store
            .put(
                &crate::spec::delta_log_root_path().join("_last_vacuum_info"),
                br#"{"latestCommitVersionOutsideOfRetentionWindow":1}"#
                    .as_slice()
                    .into(),
            )
            .await
            .unwrap();
        let gap_snapshot = DeltaSnapshot::from_metadata_only_parts(
            log_store.as_ref(),
            Default::default(),
            3,
            protocol.clone(),
            disabled_metadata,
            HashMap::new(),
            HashMap::new(),
            BTreeMap::new(),
        )
        .unwrap();
        let err = lite::discover(&gap_snapshot, &log_store, cutoff, &HashSet::new())
            .await
            .unwrap_err();
        assert!(err.to_string().contains("DELTA_CANNOT_VACUUM_LITE"));

        // Case 3: v0 pruned, v1 recent non-ICT (with 00001.crc), v2 enables ICT + checkpoint (cutoff < enablement_ts).
        let store3 = Arc::new(VacuumStore {
            fail_head: true,
            log_only: true,
            ..Default::default()
        });
        let log_store3 = default_logstore(store3.clone(), store3.clone(), &root, &StorageConfig);
        let enable_ts = Utc::now().timestamp_millis() + 60_000;
        let enable_ts_str = enable_ts.to_string();
        let enabled_v2_metadata = make_metadata(&[
            ("delta.enableInCommitTimestamps", "true"),
            ("delta.inCommitTimestampEnablementVersion", "2"),
            ("delta.inCommitTimestampEnablementTimestamp", &enable_ts_str),
        ]);
        let plain_metadata = make_metadata(&[]);
        store3
            .put(
                &commit_path(1),
                r#"{"commitInfo":{"timestamp":1000,"operation":"WRITE"}}"#.into(),
            )
            .await
            .unwrap();
        store3
            .put(
                &commit_path(2),
                format!(
                    r#"{{"commitInfo":{{"timestamp":{enable_ts},"inCommitTimestamp":{enable_ts},"operation":"SET TBLPROPERTIES"}}}}"#
                )
                .into(),
            )
            .await
            .unwrap();
        store3
            .put(
                &checksum_path(1),
                serde_json::to_vec(&make_crc(plain_metadata, None))
                    .unwrap()
                    .into(),
            )
            .await
            .unwrap();
        store3
            .put(
                &crate::spec::delta_log_root_path().join("00000000000000000002.checkpoint.parquet"),
                b"placeholder-checkpoint".as_slice().into(),
            )
            .await
            .unwrap();
        let enabled_snapshot = DeltaSnapshot::from_metadata_only_parts(
            log_store3.as_ref(),
            Default::default(),
            2,
            protocol,
            enabled_v2_metadata,
            HashMap::new(),
            HashMap::new(),
            BTreeMap::new(),
        )
        .unwrap();
        let (files, progress) =
            lite::discover(&enabled_snapshot, &log_store3, cutoff, &HashSet::new())
                .await
                .unwrap();
        assert!(files.is_empty());
        assert_eq!(progress.latest_version(), None);

        // Removing 00001.crc prevents verifying v1's ICT state -> fail closed.
        store3.delete(&checksum_path(1)).await.unwrap();
        let err = lite::discover(&enabled_snapshot, &log_store3, cutoff, &HashSet::new())
            .await
            .unwrap_err();
        assert!(err.to_string().contains("DELTA_CANNOT_VACUUM_LITE"));
    }

    #[tokio::test]
    async fn vacuum_lite_monotonizes_surviving_pre_anchor_historical_ict() {
        use crate::delta_log::{StorageConfig, default_logstore};
        use crate::spec::{
            DataType, Metadata, Protocol, StructField, StructType, VersionChecksum, checksum_path,
            commit_path,
        };

        let protocol = Protocol::new(1, 7, None, Some(vec![TableFeature::InCommitTimestamp]));
        let schema = StructType::try_new([StructField::not_null("id", DataType::LONG)]).unwrap();
        let make_metadata = |enabled: &str| {
            Metadata::try_new(
                None,
                None,
                schema.clone(),
                vec![],
                0,
                HashMap::from([(
                    "delta.enableInCommitTimestamps".to_string(),
                    enabled.to_string(),
                )]),
            )
            .unwrap()
        };
        let ict_metadata = make_metadata("true");
        let disabled_metadata = make_metadata("false");
        let make_crc = |metadata: Metadata, ict: Option<i64>| VersionChecksum {
            txn_id: None,
            table_size_bytes: 0,
            num_files: 0,
            num_deleted_records_opt: None,
            num_deletion_vectors_opt: None,
            num_metadata: 1,
            num_protocol: 1,
            in_commit_timestamp_opt: ict,
            set_transactions: None,
            domain_metadata: None,
            metadata,
            protocol: protocol.clone(),
            file_size_histogram: None,
            deleted_record_counts_histogram_opt: None,
            all_files: None,
        };
        let future_ict = Utc::now().timestamp_millis() + 3_600_000;
        let cutoff = Utc::now().timestamp_millis() + 60_000;
        let root = Url::parse("memory:///table/").unwrap();

        // Check both checkpoint at anchor (v2, earliest == anchor) and checkpoint after anchor (v3, earliest > anchor).
        for checkpoint_version in [2_i64, 3_i64] {
            let store = Arc::new(VacuumStore {
                fail_head: true,
                log_only: true,
                ..Default::default()
            });
            let log_store = default_logstore(store.clone(), store.clone(), &root, &StorageConfig);
            let v1_json = format!(
                r#"{{"commitInfo":{{"timestamp":{future_ict},"inCommitTimestamp":{future_ict},"operation":"UPDATE"}}}}"#
            );
            let v2_json = format!(
                r#"{{"metaData":{}}}
{{"commitInfo":{{"timestamp":1000,"operation":"SET TBLPROPERTIES"}}}}"#,
                serde_json::to_string(&disabled_metadata).unwrap()
            );
            let v3_json = r#"{"commitInfo":{"timestamp":1000,"operation":"UPDATE"}}
{"cdc":{"path":"_change_data/c3.parquet","partitionValues":{},"size":15,"dataChange":false}}"#;
            store.put(&commit_path(1), v1_json.into()).await.unwrap();
            store.put(&commit_path(2), v2_json.into()).await.unwrap();
            store.put(&commit_path(3), v3_json.into()).await.unwrap();
            store
                .put(
                    &checksum_path(1),
                    serde_json::to_vec(&make_crc(ict_metadata.clone(), Some(future_ict)))
                        .unwrap()
                        .into(),
                )
                .await
                .unwrap();
            store
                .put(
                    &checksum_path(2),
                    serde_json::to_vec(&make_crc(disabled_metadata.clone(), None))
                        .unwrap()
                        .into(),
                )
                .await
                .unwrap();
            store
                .put(
                    &crate::spec::delta_log_root_path()
                        .join(format!("{checkpoint_version:020}.checkpoint.parquet")),
                    b"placeholder-checkpoint".as_slice().into(),
                )
                .await
                .unwrap();
            store
                .put(
                    &crate::spec::delta_log_root_path().join("_last_vacuum_info"),
                    br#"{"latestCommitVersionOutsideOfRetentionWindow":2}"#
                        .as_slice()
                        .into(),
                )
                .await
                .unwrap();
            let snapshot = DeltaSnapshot::from_metadata_only_parts(
                log_store.as_ref(),
                Default::default(),
                3,
                protocol.clone(),
                disabled_metadata.clone(),
                HashMap::new(),
                HashMap::new(),
                BTreeMap::new(),
            )
            .unwrap();
            let (files, progress) = lite::discover(&snapshot, &log_store, cutoff, &HashSet::new())
                .await
                .unwrap();
            assert!(
                files.is_empty(),
                "checkpoint at v{checkpoint_version} should protect v3 CDC using v1's ICT"
            );
            assert_eq!(progress.latest_version(), Some(2));
        }
    }

    #[tokio::test]
    async fn vacuum_lite_monotonizes_pre_anchor_ict_without_contiguous_crc() {
        use crate::delta_log::{StorageConfig, default_logstore};
        use crate::spec::{
            DataType, Metadata, Protocol, StructField, StructType, VersionChecksum, checksum_path,
            commit_path,
        };

        let protocol = Protocol::new(1, 7, None, Some(vec![TableFeature::InCommitTimestamp]));
        let schema = StructType::try_new([StructField::not_null("id", DataType::LONG)]).unwrap();
        let make_metadata = |enabled: &str| {
            Metadata::try_new(
                None,
                None,
                schema.clone(),
                vec![],
                0,
                HashMap::from([(
                    "delta.enableInCommitTimestamps".to_string(),
                    enabled.to_string(),
                )]),
            )
            .unwrap()
        };
        let ict_metadata = make_metadata("true");
        let disabled_metadata = make_metadata("false");
        let make_crc = |metadata: Metadata, ict: Option<i64>| VersionChecksum {
            txn_id: None,
            table_size_bytes: 0,
            num_files: 0,
            num_deleted_records_opt: None,
            num_deletion_vectors_opt: None,
            num_metadata: 1,
            num_protocol: 1,
            in_commit_timestamp_opt: ict,
            set_transactions: None,
            domain_metadata: None,
            metadata,
            protocol: protocol.clone(),
            file_size_histogram: None,
            deleted_record_counts_histogram_opt: None,
            all_files: None,
        };
        let future_ict = Utc::now().timestamp_millis() + 3_600_000;
        let cutoff = Utc::now().timestamp_millis() + 60_000;
        let root = Url::parse("memory:///table/").unwrap();
        let v2_disabled_json = format!(
            r#"{{"metaData":{}}}
{{"commitInfo":{{"timestamp":1000,"operation":"SET TBLPROPERTIES"}}}}"#,
            serde_json::to_string(&disabled_metadata).unwrap()
        );
        let cdc_json = r#"{"commitInfo":{"timestamp":1000,"operation":"UPDATE"}}
{"cdc":{"path":"_change_data/c_post.parquet","partitionValues":{},"size":15,"dataChange":false}}"#;

        // Case 1: v0 pruned, v1 has ICT without 00001.crc, v2 disables ICT (with 00002.crc + checkpoint + anchor=2), v3 CDC.
        {
            let store = Arc::new(VacuumStore {
                fail_head: true,
                log_only: true,
                ..Default::default()
            });
            let log_store = default_logstore(store.clone(), store.clone(), &root, &StorageConfig);
            let v1_json = format!(
                r#"{{"commitInfo":{{"timestamp":{future_ict},"inCommitTimestamp":{future_ict},"operation":"UPDATE"}}}}"#
            );
            store.put(&commit_path(1), v1_json.into()).await.unwrap();
            store
                .put(&commit_path(2), v2_disabled_json.clone().into())
                .await
                .unwrap();
            store.put(&commit_path(3), cdc_json.into()).await.unwrap();
            store
                .put(
                    &checksum_path(2),
                    serde_json::to_vec(&make_crc(disabled_metadata.clone(), None))
                        .unwrap()
                        .into(),
                )
                .await
                .unwrap();
            store
                .put(
                    &crate::spec::delta_log_root_path()
                        .join("00000000000000000002.checkpoint.parquet"),
                    b"placeholder-checkpoint".as_slice().into(),
                )
                .await
                .unwrap();
            store
                .put(
                    &crate::spec::delta_log_root_path().join("_last_vacuum_info"),
                    br#"{"latestCommitVersionOutsideOfRetentionWindow":2}"#
                        .as_slice()
                        .into(),
                )
                .await
                .unwrap();
            let snapshot = DeltaSnapshot::from_metadata_only_parts(
                log_store.as_ref(),
                Default::default(),
                3,
                protocol.clone(),
                disabled_metadata.clone(),
                HashMap::new(),
                HashMap::new(),
                BTreeMap::new(),
            )
            .unwrap();
            let (files, progress) = lite::discover(&snapshot, &log_store, cutoff, &HashSet::new())
                .await
                .unwrap();
            assert!(files.is_empty());
            assert_eq!(progress.latest_version(), Some(2));

            // Once cutoff moves past future_ict + monotonization offset, v3 CDC becomes eligible.
            let (files, progress) =
                lite::discover(&snapshot, &log_store, future_ict + 10, &HashSet::new())
                    .await
                    .unwrap();
            assert_eq!(
                files,
                HashMap::from([(Path::from("_change_data/c_post.parquet"), 15)])
            );
            assert_eq!(progress.latest_version(), Some(3));
        }

        // Case 2: v0 survives (self-describing protocol+metadata+ICT), v1 pruned, v2 checkpoint + anchor=2, v3 CDC.
        {
            let store = Arc::new(VacuumStore {
                fail_head: true,
                log_only: true,
                ..Default::default()
            });
            let log_store = default_logstore(store.clone(), store.clone(), &root, &StorageConfig);
            let v0_json = format!(
                r#"{{"protocol":{}}}
{{"metaData":{}}}
{{"commitInfo":{{"timestamp":{future_ict},"inCommitTimestamp":{future_ict},"operation":"CREATE"}}}}"#,
                serde_json::to_string(&protocol).unwrap(),
                serde_json::to_string(&ict_metadata).unwrap()
            );
            store.put(&commit_path(0), v0_json.into()).await.unwrap();
            store
                .put(&commit_path(2), v2_disabled_json.clone().into())
                .await
                .unwrap();
            store.put(&commit_path(3), cdc_json.into()).await.unwrap();
            store
                .put(
                    &checksum_path(2),
                    serde_json::to_vec(&make_crc(disabled_metadata.clone(), None))
                        .unwrap()
                        .into(),
                )
                .await
                .unwrap();
            store
                .put(
                    &crate::spec::delta_log_root_path()
                        .join("00000000000000000002.checkpoint.parquet"),
                    b"placeholder-checkpoint".as_slice().into(),
                )
                .await
                .unwrap();
            store
                .put(
                    &crate::spec::delta_log_root_path().join("_last_vacuum_info"),
                    br#"{"latestCommitVersionOutsideOfRetentionWindow":2}"#
                        .as_slice()
                        .into(),
                )
                .await
                .unwrap();
            let snapshot = DeltaSnapshot::from_metadata_only_parts(
                log_store.as_ref(),
                Default::default(),
                3,
                protocol.clone(),
                disabled_metadata.clone(),
                HashMap::new(),
                HashMap::new(),
                BTreeMap::new(),
            )
            .unwrap();
            let (files, progress) = lite::discover(&snapshot, &log_store, cutoff, &HashSet::new())
                .await
                .unwrap();
            assert!(files.is_empty());
            assert_eq!(progress.latest_version(), Some(2));
        }

        // Case 3: v0 and v2 pruned, v1 survives with 00001.crc + ICT, v3 checkpoint + anchor=3, v4 CDC.
        {
            let store = Arc::new(VacuumStore {
                fail_head: true,
                log_only: true,
                ..Default::default()
            });
            let log_store = default_logstore(store.clone(), store.clone(), &root, &StorageConfig);
            let v1_json = format!(
                r#"{{"commitInfo":{{"timestamp":{future_ict},"inCommitTimestamp":{future_ict},"operation":"UPDATE"}}}}"#
            );
            store.put(&commit_path(1), v1_json.into()).await.unwrap();
            store
                .put(&commit_path(3), v2_disabled_json.clone().into())
                .await
                .unwrap();
            store.put(&commit_path(4), cdc_json.into()).await.unwrap();
            store
                .put(
                    &checksum_path(1),
                    serde_json::to_vec(&make_crc(ict_metadata.clone(), Some(future_ict)))
                        .unwrap()
                        .into(),
                )
                .await
                .unwrap();
            store
                .put(
                    &checksum_path(3),
                    serde_json::to_vec(&make_crc(disabled_metadata.clone(), None))
                        .unwrap()
                        .into(),
                )
                .await
                .unwrap();
            store
                .put(
                    &crate::spec::delta_log_root_path()
                        .join("00000000000000000003.checkpoint.parquet"),
                    b"placeholder-checkpoint".as_slice().into(),
                )
                .await
                .unwrap();
            store
                .put(
                    &crate::spec::delta_log_root_path().join("_last_vacuum_info"),
                    br#"{"latestCommitVersionOutsideOfRetentionWindow":3}"#
                        .as_slice()
                        .into(),
                )
                .await
                .unwrap();
            let snapshot = DeltaSnapshot::from_metadata_only_parts(
                log_store.as_ref(),
                Default::default(),
                4,
                protocol.clone(),
                disabled_metadata.clone(),
                HashMap::new(),
                HashMap::new(),
                BTreeMap::new(),
            )
            .unwrap();
            let (files, progress) = lite::discover(&snapshot, &log_store, cutoff, &HashSet::new())
                .await
                .unwrap();
            assert!(files.is_empty());
            assert_eq!(progress.latest_version(), Some(3));
        }

        // Case 4: anchor=2 < earliest=3 without 00002.crc, deriving v2 state from contiguous 00001.crc + v2.json.
        {
            let store = Arc::new(VacuumStore {
                fail_head: true,
                log_only: true,
                ..Default::default()
            });
            let log_store = default_logstore(store.clone(), store.clone(), &root, &StorageConfig);
            let v1_json = format!(
                r#"{{"commitInfo":{{"timestamp":{future_ict},"inCommitTimestamp":{future_ict},"operation":"UPDATE"}}}}"#
            );
            store.put(&commit_path(1), v1_json.into()).await.unwrap();
            store
                .put(&commit_path(2), v2_disabled_json.clone().into())
                .await
                .unwrap();
            store.put(&commit_path(3), cdc_json.into()).await.unwrap();
            store
                .put(
                    &checksum_path(1),
                    serde_json::to_vec(&make_crc(ict_metadata.clone(), Some(future_ict)))
                        .unwrap()
                        .into(),
                )
                .await
                .unwrap();
            store
                .put(
                    &crate::spec::delta_log_root_path()
                        .join("00000000000000000003.checkpoint.parquet"),
                    b"placeholder-checkpoint".as_slice().into(),
                )
                .await
                .unwrap();
            store
                .put(
                    &crate::spec::delta_log_root_path().join("_last_vacuum_info"),
                    br#"{"latestCommitVersionOutsideOfRetentionWindow":2}"#
                        .as_slice()
                        .into(),
                )
                .await
                .unwrap();
            let snapshot = DeltaSnapshot::from_metadata_only_parts(
                log_store.as_ref(),
                Default::default(),
                3,
                protocol.clone(),
                disabled_metadata.clone(),
                HashMap::new(),
                HashMap::new(),
                BTreeMap::new(),
            )
            .unwrap();
            let (files, progress) = lite::discover(&snapshot, &log_store, cutoff, &HashSet::new())
                .await
                .unwrap();
            assert!(files.is_empty());
            assert_eq!(progress.latest_version(), Some(2));
        }

        // Case 5: anchor=2 < earliest=3 with NO .crc files at all (DV / writeChecksumFile=false):
        // v1 ICT still protects v3 CDC, and v3 CDC becomes eligible once cutoff passes future_ict + 2.
        {
            let store = Arc::new(VacuumStore {
                fail_head: true,
                log_only: true,
                ..Default::default()
            });
            let log_store = default_logstore(store.clone(), store.clone(), &root, &StorageConfig);
            let v1_json = format!(
                r#"{{"commitInfo":{{"timestamp":{future_ict},"inCommitTimestamp":{future_ict},"operation":"DELETE"}}}}"#
            );
            store.put(&commit_path(1), v1_json.into()).await.unwrap();
            store
                .put(&commit_path(2), v2_disabled_json.clone().into())
                .await
                .unwrap();
            store.put(&commit_path(3), cdc_json.into()).await.unwrap();
            store
                .put(
                    &crate::spec::delta_log_root_path()
                        .join("00000000000000000003.checkpoint.parquet"),
                    b"placeholder-checkpoint".as_slice().into(),
                )
                .await
                .unwrap();
            store
                .put(
                    &crate::spec::delta_log_root_path().join("_last_vacuum_info"),
                    br#"{"latestCommitVersionOutsideOfRetentionWindow":2}"#
                        .as_slice()
                        .into(),
                )
                .await
                .unwrap();
            let snapshot = DeltaSnapshot::from_metadata_only_parts(
                log_store.as_ref(),
                Default::default(),
                3,
                protocol.clone(),
                disabled_metadata.clone(),
                HashMap::new(),
                HashMap::new(),
                BTreeMap::new(),
            )
            .unwrap();
            let (files, progress) = lite::discover(&snapshot, &log_store, cutoff, &HashSet::new())
                .await
                .unwrap();
            assert!(files.is_empty());
            assert_eq!(progress.latest_version(), Some(2));
            let (files, progress) =
                lite::discover(&snapshot, &log_store, future_ict + 10, &HashSet::new())
                    .await
                    .unwrap();
            assert_eq!(
                files,
                HashMap::from([(Path::from("_change_data/c_post.parquet"), 15)])
            );
            assert_eq!(progress.latest_version(), Some(3));
        }

        // Case 6: v0 survives with future ICT, v1 is missing (gap), v2 disables ICT + checkpoint, v3 CDC:
        // v0's ICT still monotonizes v2/v3 so no commit is outside retention; if v0 is expired, the gap fails.
        {
            let store = Arc::new(VacuumStore {
                fail_head: true,
                log_only: true,
                ..Default::default()
            });
            let log_store = default_logstore(store.clone(), store.clone(), &root, &StorageConfig);
            let v0_future = format!(
                r#"{{"protocol":{}}}
{{"metaData":{}}}
{{"commitInfo":{{"timestamp":{future_ict},"inCommitTimestamp":{future_ict},"operation":"CREATE"}}}}"#,
                serde_json::to_string(&protocol).unwrap(),
                serde_json::to_string(&ict_metadata).unwrap()
            );
            store.put(&commit_path(0), v0_future.into()).await.unwrap();
            store
                .put(&commit_path(2), v2_disabled_json.into())
                .await
                .unwrap();
            store.put(&commit_path(3), cdc_json.into()).await.unwrap();
            store
                .put(
                    &crate::spec::delta_log_root_path()
                        .join("00000000000000000002.checkpoint.parquet"),
                    b"placeholder-checkpoint".as_slice().into(),
                )
                .await
                .unwrap();
            let snapshot = DeltaSnapshot::from_metadata_only_parts(
                log_store.as_ref(),
                Default::default(),
                3,
                protocol,
                disabled_metadata,
                HashMap::new(),
                HashMap::new(),
                BTreeMap::new(),
            )
            .unwrap();
            let (files, progress) = lite::discover(&snapshot, &log_store, cutoff, &HashSet::new())
                .await
                .unwrap();
            assert!(files.is_empty());
            assert_eq!(progress.latest_version(), None);
            let err = lite::discover(&snapshot, &log_store, future_ict + 10, &HashSet::new())
                .await
                .unwrap_err();
            assert!(err.to_string().contains("DELTA_CANNOT_VACUUM_LITE"));
        }
    }

    #[tokio::test]
    async fn vacuum_batches_deletes_and_rechecks_candidates() {
        let store = Arc::new(VacuumStore::default());
        for i in 0..1005 {
            store
                .put(&Path::from(format!("file-{i:04}")), "old".into())
                .await
                .unwrap();
        }
        let candidates = store.list(None).try_collect::<Vec<_>>().await.unwrap();
        let protected = HashSet::from([Path::from("file-0000")]);
        let changed = Path::from("file-0001");
        // Keep size and last-modified equal to exercise the object identity check.
        let mut candidates = candidates;
        store.put(&changed, "new".into()).await.unwrap();
        candidates[1].last_modified = store.head(&changed).await.unwrap().last_modified;
        store.inner.delete(&Path::from("file-0002")).await.unwrap();
        assert_eq!(
            delete_candidates(store.clone(), &candidates, &protected, 4, None)
                .await
                .unwrap(),
            1002
        );
        assert_eq!(
            store
                .batches
                .lock()
                .unwrap()
                .iter()
                .map(Vec::len)
                .collect::<Vec<_>>(),
            vec![997, 5]
        );
        assert_eq!(
            store
                .list(None)
                .try_collect::<Vec<_>>()
                .await
                .unwrap()
                .len(),
            2
        );
        assert_eq!(
            store.get(&changed).await.unwrap().bytes().await.unwrap(),
            "new"
        );
    }

    #[tokio::test]
    async fn vacuum_propagates_head_and_delete_errors() {
        for fail_head in [true, false] {
            let store = Arc::new(VacuumStore {
                fail_head,
                fail_delete: !fail_head,
                ..Default::default()
            });
            store.put(&Path::from("file"), "old".into()).await.unwrap();
            let candidates = store.list(None).try_collect::<Vec<_>>().await.unwrap();
            let error = delete_candidates(store.clone(), &candidates, &HashSet::new(), 4, None)
                .await
                .unwrap_err();
            assert!(matches!(
                error,
                datafusion_common::DataFusionError::ObjectStore(error) if matches!(*error, object_store::Error::PermissionDenied { .. })
            ));
            assert_eq!(store.batches.lock().unwrap().len(), usize::from(!fail_head));
            assert_eq!(
                store
                    .list(None)
                    .try_collect::<Vec<_>>()
                    .await
                    .unwrap()
                    .len(),
                1
            );
        }
    }

    #[test]
    fn vacuum_same_listed_object_handles_cloud_list_vs_head_metadata() {
        let base_time = chrono::DateTime::parse_from_rfc3339("2026-12-04T07:26:20.123456Z")
            .unwrap()
            .with_timezone(&Utc);
        let head_time = chrono::DateTime::parse_from_rfc3339("2026-12-04T07:26:20Z")
            .unwrap()
            .with_timezone(&Utc);
        let listed = ObjectMeta {
            location: Path::from("part-00001.parquet"),
            last_modified: base_time,
            size: 128,
            e_tag: Some("0x8DF5159C72FEB44".to_string()),
            version: None,
        };
        let current = ObjectMeta {
            location: Path::from("part-00001.parquet"),
            last_modified: head_time,
            size: 128,
            e_tag: Some("\"0x8DF5159C72FEB44\"".to_string()),
            version: Some("v1".to_string()),
        };
        assert!(same_listed_object(&listed, &current));

        // Different ETag value must not match.
        let mut different_etag = current.clone();
        different_etag.e_tag = Some("\"0x8DF5159C72FEB45\"".to_string());
        assert!(!same_listed_object(&listed, &different_etag));

        // Different second-precision timestamp must not match.
        let mut different_time = current.clone();
        different_time.last_modified = head_time + chrono::Duration::seconds(1);
        assert!(!same_listed_object(&listed, &different_time));

        // Different size must not match.
        let mut different_size = current.clone();
        different_size.size = 256;
        assert!(!same_listed_object(&listed, &different_size));

        // When LIST carries a version, HEAD must match it.
        let mut versioned_listed = listed.clone();
        versioned_listed.version = Some("v1".to_string());
        assert!(same_listed_object(&versioned_listed, &current));
        let mut different_version = current;
        different_version.version = Some("v2".to_string());
        assert!(!same_listed_object(&versioned_listed, &different_version));
    }

    #[tokio::test]
    async fn vacuum_lite_reconciles_post_end_restore_and_stale_re_remove() {
        use crate::delta_log::{StorageConfig, default_logstore};
        use crate::spec::{DataType, Metadata, Protocol, StructField, StructType, commit_path};

        let store = Arc::new(VacuumStore {
            fail_head: true,
            log_only: true,
            ..Default::default()
        });
        let root = Url::parse("memory:///table/").unwrap();
        let log_store = default_logstore(store.clone(), store.clone(), &root, &StorageConfig);
        let protocol = Protocol::new(1, 7, None, Some(vec![TableFeature::InCommitTimestamp]));
        let metadata = Metadata::try_new(
            None,
            None,
            StructType::try_new([StructField::not_null("id", DataType::LONG)]).unwrap(),
            vec![],
            0,
            HashMap::from([(
                "delta.enableInCommitTimestamps".to_string(),
                "true".to_string(),
            )]),
        )
        .unwrap();

        // v0 (t=1000): add restored, restored_no_ts, and expired_only.
        store
            .put(
                &commit_path(0),
                concat!(
                    r#"{"commitInfo":{"timestamp":1000,"inCommitTimestamp":1000,"operation":"WRITE"}}"#,
                    "\n",
                    r#"{"add":{"path":"restored.parquet","partitionValues":{},"size":10,"modificationTime":1000,"dataChange":true}}"#,
                    "\n",
                    r#"{"add":{"path":"restored_no_ts.parquet","partitionValues":{},"size":15,"modificationTime":1000,"dataChange":true}}"#,
                    "\n",
                    r#"{"add":{"path":"expired_only.parquet","partitionValues":{},"size":20,"modificationTime":1000,"dataChange":true}}"#
                )
                .into(),
            )
            .await
            .unwrap();
        // v1 (t=2000): expired commit removes all three files.
        store
            .put(
                &commit_path(1),
                concat!(
                    r#"{"commitInfo":{"timestamp":2000,"inCommitTimestamp":2000,"operation":"DELETE"}}"#,
                    "\n",
                    r#"{"remove":{"path":"restored.parquet","deletionTimestamp":2000,"size":10,"dataChange":true}}"#,
                    "\n",
                    r#"{"remove":{"path":"restored_no_ts.parquet","deletionTimestamp":2000,"size":15,"dataChange":true}}"#,
                    "\n",
                    r#"{"remove":{"path":"expired_only.parquet","deletionTimestamp":2000,"size":20,"dataChange":true}}"#
                )
                .into(),
            )
            .await
            .unwrap();
        // v2 (t=6000): recent RESTORE re-adds restored.parquet and restored_no_ts.parquet.
        store
            .put(
                &commit_path(2),
                concat!(
                    r#"{"commitInfo":{"timestamp":6000,"inCommitTimestamp":6000,"operation":"RESTORE"}}"#,
                    "\n",
                    r#"{"add":{"path":"restored.parquet","partitionValues":{},"size":10,"modificationTime":1000,"dataChange":true}}"#,
                    "\n",
                    r#"{"add":{"path":"restored_no_ts.parquet","partitionValues":{},"size":15,"modificationTime":1000,"dataChange":true}}"#
                )
                .into(),
            )
            .await
            .unwrap();
        // v3 (t=7000): recent DELETE removes them again with stale/missing deletionTimestamp.
        store
            .put(
                &commit_path(3),
                concat!(
                    r#"{"commitInfo":{"timestamp":7000,"inCommitTimestamp":7000,"operation":"DELETE"}}"#,
                    "\n",
                    r#"{"remove":{"path":"restored.parquet","deletionTimestamp":3000,"size":10,"dataChange":true}}"#,
                    "\n",
                    r#"{"remove":{"path":"restored_no_ts.parquet","size":15,"dataChange":true}}"#
                )
                .into(),
            )
            .await
            .unwrap();

        let snapshot = DeltaSnapshot::from_metadata_only_parts(
            log_store.as_ref(),
            Default::default(),
            3,
            protocol,
            metadata,
            HashMap::new(),
            HashMap::new(),
            BTreeMap::new(),
        )
        .unwrap();

        // At cutoff=5000 (end=1), v2 and v3 are within retention. Even though the snapshot has no
        // active adds or in-retention tombstones for the restored files, post-end reconciliation
        // must protect them while still deleting expired_only.parquet.
        let (files, progress) = lite::discover(&snapshot, &log_store, 5_000, &HashSet::new())
            .await
            .unwrap();
        assert_eq!(
            files,
            HashMap::from([(Path::from("expired_only.parquet"), 20)])
        );
        assert_eq!(progress.latest_version(), Some(1));
        progress.persist(store.as_ref(), &root).await.unwrap();

        // Once cutoff advances past v3 (cutoff=8000, end=3), the next LITE run starts at v2,
        // rediscovers the v3 removals, and deletes both restored files.
        let (files, progress) = lite::discover(&snapshot, &log_store, 8_000, &HashSet::new())
            .await
            .unwrap();
        assert_eq!(
            files,
            HashMap::from([
                (Path::from("restored.parquet"), 10),
                (Path::from("restored_no_ts.parquet"), 15),
            ])
        );
        assert_eq!(progress.latest_version(), Some(3));

        // Verify post-snapshot reconciliation helper also protects concurrent post-snapshot commits.
        let mut post_snapshot_protected = HashSet::new();
        lite::protect_commit_range(&snapshot, &log_store, 2, 3, &mut post_snapshot_protected)
            .await
            .unwrap();
        assert!(post_snapshot_protected.contains(&Path::from("restored.parquet")));
        assert!(post_snapshot_protected.contains(&Path::from("restored_no_ts.parquet")));
        assert!(!post_snapshot_protected.contains(&Path::from("expired_only.parquet")));
    }

    #[tokio::test]
    async fn vacuum_lite_progress_persist_is_atomic_and_monotonic() {
        use std::sync::atomic::{AtomicBool, Ordering};

        use object_store::PutMode;
        use object_store::local::LocalFileSystem;

        #[derive(Debug)]
        struct RacyStore {
            inner: Arc<InMemory>,
            inject_on_put: Mutex<Option<Vec<u8>>>,
            injected: AtomicBool,
        }

        impl fmt::Display for RacyStore {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                write!(f, "RacyStore")
            }
        }

        #[async_trait]
        impl ObjectStore for RacyStore {
            async fn put_opts(
                &self,
                location: &Path,
                payload: PutPayload,
                options: PutOptions,
            ) -> object_store::Result<PutResult> {
                if matches!(options.mode, PutMode::Create | PutMode::Update(_)) {
                    let injected = self.inject_on_put.lock().unwrap().take();
                    if let Some(bytes) = injected {
                        self.injected.store(true, Ordering::SeqCst);
                        self.inner.put(location, bytes.into()).await?;
                    }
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

        let root = Url::parse("memory:///table/").unwrap();
        let inner = Arc::new(InMemory::new());
        let store = Arc::new(RacyStore {
            inner: inner.clone(),
            inject_on_put: Mutex::new(Some(
                br#"{"latestCommitVersionOutsideOfRetentionWindow":100}"#.to_vec(),
            )),
            injected: AtomicBool::new(false),
        });

        // Concurrent Create race: another LITE run commits 100 while this run attempts Create(50).
        // Retry must observe 100 and never regress the marker to 50.
        lite::LastVacuumInfo::with_version(Some(50))
            .persist(store.as_ref(), &root)
            .await
            .unwrap();
        assert!(store.injected.load(Ordering::SeqCst));
        assert_eq!(
            lite::LastVacuumInfo::read(store.as_ref()).await.unwrap(),
            Some(100)
        );

        // Persisting None must not erase 100.
        lite::LastVacuumInfo::with_version(None)
            .persist(store.as_ref(), &root)
            .await
            .unwrap();
        assert_eq!(
            lite::LastVacuumInfo::read(store.as_ref()).await.unwrap(),
            Some(100)
        );

        // Concurrent Update race: another LITE run advances 100 -> 150 while this run attempts Update(120).
        store.injected.store(false, Ordering::SeqCst);
        *store.inject_on_put.lock().unwrap() =
            Some(br#"{"latestCommitVersionOutsideOfRetentionWindow":150}"#.to_vec());
        lite::LastVacuumInfo::with_version(Some(120))
            .persist(store.as_ref(), &root)
            .await
            .unwrap();
        assert!(store.injected.load(Ordering::SeqCst));
        assert_eq!(
            lite::LastVacuumInfo::read(store.as_ref()).await.unwrap(),
            Some(150)
        );

        // Concurrent Update race where our version is higher: 150 -> 180 injected while we write 200.
        store.injected.store(false, Ordering::SeqCst);
        *store.inject_on_put.lock().unwrap() =
            Some(br#"{"latestCommitVersionOutsideOfRetentionWindow":180}"#.to_vec());
        lite::LastVacuumInfo::with_version(Some(200))
            .persist(store.as_ref(), &root)
            .await
            .unwrap();
        assert!(store.injected.load(Ordering::SeqCst));
        assert_eq!(
            lite::LastVacuumInfo::read(store.as_ref()).await.unwrap(),
            Some(200)
        );

        // Local filesystem: concurrent overlapping LITE persists stay monotonic and clear .crc.
        struct TempDir(std::path::PathBuf);
        impl Drop for TempDir {
            fn drop(&mut self) {
                let _ = std::fs::remove_dir_all(&self.0);
            }
        }
        let dir = TempDir(std::env::temp_dir().join(format!(
            "sail-vacuum-lite-persist-test-{}",
            uuid::Uuid::new_v4()
        )));
        let log_dir = dir.0.join("_delta_log");
        std::fs::create_dir_all(&log_dir).unwrap();
        let crc = log_dir.join("._last_vacuum_info.crc");
        std::fs::write(&crc, b"crc\0stale").unwrap();
        let local_root = Url::from_directory_path(&dir.0).unwrap();
        let local_store: Arc<dyn ObjectStore> =
            Arc::new(LocalFileSystem::new_with_prefix(&dir.0).unwrap());

        let handles: Vec<_> = [Some(10), Some(100), Some(50), None, Some(75)]
            .into_iter()
            .map(|version| {
                let store = local_store.clone();
                let root = local_root.clone();
                tokio::spawn(async move {
                    lite::LastVacuumInfo::with_version(version)
                        .persist(store.as_ref(), &root)
                        .await
                        .unwrap();
                })
            })
            .collect();
        for handle in handles {
            handle.await.unwrap();
        }
        assert_eq!(
            lite::LastVacuumInfo::read(local_store.as_ref())
                .await
                .unwrap(),
            Some(100)
        );
        assert!(!crc.exists());

        // VACUUM FULL reset intentionally clears the marker to {}.
        lite::LastVacuumInfo::persist_reset(local_store.as_ref(), &local_root)
            .await
            .unwrap();
        assert_eq!(
            lite::LastVacuumInfo::read(local_store.as_ref())
                .await
                .unwrap(),
            None
        );
    }
}
