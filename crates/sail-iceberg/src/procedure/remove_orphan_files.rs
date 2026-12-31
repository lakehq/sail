// SPDX-License-Identifier: Apache-2.0

use std::collections::{BTreeMap, HashSet};
use std::sync::Arc;

use datafusion::arrow::array::{AsArray, RecordBatch, StringArray};
use datafusion::arrow::datatypes::{DataType, TimeUnit, TimestampMicrosecondType};
use datafusion::common::{DataFusionError, Result, plan_err};
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion_expr::{LogicalPlan, LogicalPlanBuilder, cast, col};
use futures::{StreamExt, TryStreamExt, stream};
use object_store::local::LocalFileSystem;
use object_store::path::Path;
use object_store::{ObjectMeta, ObjectStoreExt};
use sail_common_datafusion::catalog::{CommitAuthority, LakehouseTableBinding};
use sail_common_datafusion::lakeprocedure::{LakeProcedureInvocation, LakeProcedureValue};
use url::Url;

use super::arguments::{optional_bool, optional_i32, optional_string, optional_string_map};
use super::expire_snapshots::{
    MAX_DELETE_CONCURRENCY, MAX_PATHS, OrphanPrefixes, checked_metadata_pointer, checked_path,
    gc_enabled, onelake_orphan_path, referenced_table_paths,
};
use super::table::ProcedureTable;
use crate::catalog_support::commit::IcebergCatalogCommitCoordinator;
use crate::io::StoreContext;
use crate::lake_source::metadata_location_from_properties;
use crate::spec::TableMetadata;
use crate::table::metadata_loader::{
    is_pending_hint, load_registered_metadata, parse_metadata_file_name,
};

// SPDX-SnippetBegin
// SPDX-License-Identifier: Apache-2.0
// SPDX-SnippetComment: Credit: https://github.com/apache/iceberg/blob/212aa894e919ff9fdf89160da4aadcbe6858ac01/spark/v4.1/spark/src/main/java/org/apache/iceberg/spark/actions/DeleteOrphanFilesSparkAction.java#L94-L112
const STREAM_RESULT_SAMPLE_SIZE: usize = 20_000;
const DAY_MS: i64 = 24 * 60 * 60 * 1000;
// SPDX-SnippetEnd

pub(super) fn project_file_list(input: LogicalPlan) -> Result<LogicalPlan> {
    let schema = input.schema();
    let path = schema.field_with_unqualified_name("file_path")?;
    let modified = schema.field_with_unqualified_name("last_modified")?;
    if !matches!(
        path.data_type(),
        DataType::Utf8 | DataType::Utf8View | DataType::LargeUtf8
    ) || !matches!(modified.data_type(), DataType::Timestamp(_, Some(_)))
    {
        return plan_err!("file_list_view requires a string file_path and timestamp last_modified");
    }
    LogicalPlanBuilder::from(input)
        .project([
            cast(col("file_path"), DataType::Utf8).alias("file_path"),
            cast(
                col("last_modified"),
                DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
            )
            .alias("last_modified"),
        ])?
        .build()
}

struct Prefixes {
    schemes: BTreeMap<String, String>,
    authorities: BTreeMap<String, String>,
}

impl Prefixes {
    fn new(invocation: &LakeProcedureInvocation) -> Result<Self> {
        fn aliases(map: BTreeMap<String, String>) -> BTreeMap<String, String> {
            let mut out = BTreeMap::new();
            for (names, target) in map {
                let target = target.trim().to_ascii_lowercase();
                for name in names.split(',') {
                    out.insert(name.trim().to_ascii_lowercase(), target.clone());
                }
            }
            out
        }
        let mut schemes = aliases(BTreeMap::from([("s3a,s3n".into(), "s3".into())]));
        schemes.extend(aliases(
            optional_string_map(invocation, "equal_schemes")?.unwrap_or_default(),
        ));
        Ok(Self {
            schemes,
            authorities: aliases(
                optional_string_map(invocation, "equal_authorities")?.unwrap_or_default(),
            ),
        })
    }

    fn raw_authority(raw: &str) -> &str {
        // URL canonicalization drops localhost from file URIs. Iceberg compares the
        // authority in the original spelling, including explicit equivalence mappings.
        raw.split_once("://")
            .map(|(_, tail)| tail.split('/').next().unwrap_or(""))
            .unwrap_or("")
    }

    fn equivalent(map: &BTreeMap<String, String>, left: &str, right: &str) -> bool {
        let left = left.to_ascii_lowercase();
        let right = right.to_ascii_lowercase();
        map.get(&left).unwrap_or(&left) == map.get(&right).unwrap_or(&right)
    }

    fn same_store(&self, table: &Url, raw: &str, location: &Url) -> bool {
        let authority = Self::raw_authority(raw);
        Self::equivalent(&self.schemes, location.scheme(), table.scheme())
            && Self::equivalent(&self.authorities, authority, table.authority())
    }

    fn matches(&self, table: &Url, raw: &str, location: &Url) -> bool {
        let authority = Self::raw_authority(raw);
        Self::equivalent(&self.schemes, location.scheme(), table.scheme())
            && (authority.is_empty()
                || Self::equivalent(&self.authorities, authority, table.authority()))
    }

    fn store_path(&self, store: &StoreContext, table: &Url, raw: &str) -> Result<Path> {
        if let Some(location) = crate::utils::parse_absolute_url(raw) {
            if !self.same_store(table, raw, &location) {
                return plan_err!(
                    "Iceberg garbage collection cannot access a path outside the table's object store: {raw}"
                );
            }
            return checked_path(store, &location, raw);
        }
        checked_path(store, table, raw)
    }
}

struct Candidate {
    path: Path,
    location: String,
    listed: Option<ObjectMeta>,
}

fn listing_path(prefixes: &Prefixes, store: &StoreContext, url: &Url, raw: &str) -> Result<Path> {
    if url.scheme() == "file"
        && crate::utils::parse_absolute_url(raw).is_none()
        && std::path::Path::new(raw).is_absolute()
    {
        return Ok(Path::from_absolute_path(raw)?);
    }
    prefixes.store_path(store, url, raw)
}

async fn view_candidates(
    mut input: SendableRecordBatchStream,
    prefixes: &Prefixes,
    url: &Url,
    store: &StoreContext,
    prefix: &Path,
    cutoff: i64,
) -> Result<Vec<Candidate>> {
    let mut files = Vec::new();
    let mut seen = HashSet::new();
    while let Some(batch) = input.try_next().await? {
        let [paths, times] = batch.columns() else {
            return plan_err!("Expected file_path and last_modified from file_list_view");
        };
        let paths = paths
            .as_string_opt::<i32>()
            .ok_or_else(|| DataFusionError::Plan("Invalid file_list_view file_path".into()))?;
        let times = times
            .as_primitive_opt::<TimestampMicrosecondType>()
            .ok_or_else(|| DataFusionError::Plan("Invalid file_list_view last_modified".into()))?;
        for (raw, us) in paths.iter().zip(times.iter()) {
            let (Some(raw), Some(us)) = (raw, us) else {
                continue;
            };
            if us.div_euclid(1000) >= cutoff {
                continue;
            }
            let path = match crate::utils::parse_absolute_url(raw) {
                Some(location) if prefixes.same_store(url, raw, &location) => {
                    checked_path(store, &location, raw)?
                }
                Some(_) => continue,
                None if url.scheme() == "file" && std::path::Path::new(raw).is_absolute() => {
                    Path::from_absolute_path(raw)?
                }
                None => continue,
            };
            if path != *prefix && path.prefix_matches(prefix) && seen.insert(path.clone()) {
                if files.len() >= MAX_PATHS {
                    return plan_err!("file_list_view exceeds {MAX_PATHS} candidate paths");
                }
                files.push(Candidate {
                    path,
                    location: raw.to_owned(),
                    listed: None,
                });
            }
        }
    }
    Ok(files)
}

#[derive(PartialEq)]
struct MetadataPointer {
    raw: Option<String>,
    path: Path,
    // HTTPS includes the workspace in the key, while ABFS and WASB bind it in the client.
    alias_read_path: Option<Path>,
}

impl MetadataPointer {
    async fn read(&self, ctx: &TaskContext, store: &StoreContext) -> Result<Vec<u8>> {
        // Prefix aliases govern comparisons only. Read the catalog URI through
        // the same object-store registration as an ordinary table scan.
        load_registered_metadata(
            &ctx.runtime_env(),
            &store.base,
            self.raw.as_deref(),
            self.alias_read_path.as_ref().unwrap_or(&self.path).as_ref(),
        )
        .await
    }
}

async fn current_pointer(
    ctx: &TaskContext,
    table: &ProcedureTable,
    url: &Url,
    store: &StoreContext,
) -> Result<MetadataPointer> {
    let context = table.lakehouse_table().ok_or_else(|| {
        DataFusionError::Plan("remove_orphan_files requires a bound catalog table".into())
    })?;
    let fresh =
        IcebergCatalogCommitCoordinator::load_gc_table(ctx, context.catalog_table()).await?;
    if !LakehouseTableBinding::from_execution(&fresh.execution).matches_access_context(context)
        || !fresh.status.location.as_deref().is_some_and(|location| {
            super::expire_snapshots::same_table_location(location, &table.table_location)
        })
        || !Arc::ptr_eq(
            &ctx.runtime_env().object_store_registry.get_store(url)?,
            &store.base,
        )
    {
        return plan_err!("Iceberg table binding changed during orphan file cleanup");
    }
    if fresh.execution.commit == CommitAuthority::Filesystem {
        let path = crate::table::find_latest_metadata_file(&store.base, url).await?;
        Ok(MetadataPointer {
            raw: None,
            path: Path::parse(path)?,
            alias_read_path: None,
        })
    } else {
        let pointer = metadata_location_from_properties(&fresh.status.display_properties)
            .ok_or_else(|| {
                DataFusionError::Plan("Missing authoritative Iceberg metadata pointer".into())
            })?;
        let file = crate::utils::parse_absolute_url(&pointer);
        let (path, alias_read_path) = if let Some(file) = file
            && let Some(path) = onelake_orphan_path(store, url, &file, &pointer)?
        {
            // Validate literal and registered keys in the pointer's original namespace.
            (
                path,
                Some(checked_metadata_pointer(store, &file, &pointer)?),
            )
        } else {
            (checked_metadata_pointer(store, url, &pointer)?, None)
        };
        Ok(MetadataPointer {
            raw: Some(pointer),
            path,
            alias_read_path,
        })
    }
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

// LocalFileSystem follows directory symlinks when listing. A listed alias must never
// lead deletion outside the scan, or to a referenced file under another spelling.
fn filter_local_aliases(
    candidates: Vec<Candidate>,
    reachable: HashSet<Path>,
    prefix: &Path,
) -> Result<Vec<Candidate>> {
    let fs = LocalFileSystem::new();
    let directory = fs.path_to_filesystem(prefix)?;
    let root = match directory.canonicalize() {
        Ok(root) => root,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
            return Ok(candidates
                .into_iter()
                .filter(|object| object.listed.is_none())
                .collect());
        }
        Err(e) => return Err(e.into()),
    };
    let mut live = HashSet::new();
    for path in reachable {
        // URI-based local readers also resolve percent escapes in metadata paths.
        let decoded = path
            .as_ref()
            .contains('%')
            .then(|| Path::from_url_path(&path).ok())
            .flatten();
        for spelling in std::iter::once(path).chain(decoded) {
            match fs.path_to_filesystem(&spelling)?.canonicalize() {
                Ok(path) => {
                    live.insert(path);
                }
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
                Err(e) => return Err(e.into()),
            }
        }
    }
    let mut files = Vec::new();
    let mut verified_dirs: HashSet<std::path::PathBuf> = HashSet::new();
    'candidates: for object in candidates {
        let path = fs.path_to_filesystem(&object.path)?;
        let relative = path
            .strip_prefix(&directory)
            .map_err(|e| DataFusionError::External(Box::new(e)))?;
        let mut cursor = directory.clone();
        let mut components = relative.components().peekable();
        while let Some(component) = components.next() {
            let is_dir = components.peek().is_some();
            cursor.push(component);
            if is_dir && verified_dirs.contains(&cursor) {
                continue;
            }
            match cursor.symlink_metadata() {
                Ok(meta) if meta.file_type().is_symlink() => continue 'candidates,
                Ok(_) => {
                    if is_dir {
                        verified_dirs.insert(cursor.clone());
                    }
                }
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                    if object.listed.is_none() {
                        files.push(object);
                    }
                    continue 'candidates;
                }
                Err(e) => return Err(e.into()),
            }
        }
        match path.canonicalize() {
            Ok(actual) if actual == root.join(relative) && !live.contains(&actual) => {
                files.push(object)
            }
            Ok(_) => {}
            Err(e) if e.kind() == std::io::ErrorKind::NotFound && object.listed.is_none() => {
                files.push(object)
            }
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
            Err(e) => return Err(e.into()),
        }
    }
    Ok(files)
}

pub(super) async fn execute(
    ctx: &TaskContext,
    table: &ProcedureTable,
    url: &Url,
    invocation: &LakeProcedureInvocation,
    input: Option<SendableRecordBatchStream>,
) -> Result<RecordBatch> {
    let now = chrono::Utc::now().timestamp_millis();
    let cutoff = match invocation.argument("older_than") {
        Some(LakeProcedureValue::TimestampMicros(us)) => us.div_euclid(1000),
        None | Some(LakeProcedureValue::Null) => now - 3 * DAY_MS,
        _ => return plan_err!("older_than must be a timestamp"),
    };
    if cutoff > now - DAY_MS {
        return plan_err!("Cannot remove orphan files with an interval less than 24 hours");
    }
    let dry_run = optional_bool(invocation, "dry_run")?.unwrap_or(false);
    let concurrency = optional_i32(invocation, "max_concurrent_deletes")?.unwrap_or(1);
    if concurrency < 1 {
        return plan_err!("max_concurrent_deletes must be positive");
    }
    let prefixes = Prefixes::new(invocation)?;
    let mismatch = optional_string(invocation, "prefix_mismatch_mode")?
        .unwrap_or_else(|| "ERROR".into())
        .to_ascii_uppercase();
    if !matches!(mismatch.as_str(), "ERROR" | "IGNORE" | "DELETE") {
        return plan_err!("Invalid prefix_mismatch_mode: {mismatch}");
    }
    // ObjectStore::list already performs flat prefix listing rather than hierarchical walks.
    let _prefix_listing = optional_bool(invocation, "prefix_listing")?;
    let stream_results = optional_bool(invocation, "stream_results")?.unwrap_or(false);
    let store = StoreContext::new(ctx.runtime_env().object_store_registry.get_store(url)?, url)?
        .with_registry(Arc::clone(&ctx.runtime_env().object_store_registry));
    let prefix = match optional_string(invocation, "location")? {
        Some(location) => listing_path(&prefixes, &store, url, &location)?,
        None => store.prefix_path.clone(),
    };
    if !prefix.prefix_matches(&store.prefix_path) || prefix.as_ref().is_empty() {
        return plan_err!("Orphan file scan location must be within the table directory");
    }
    let pointer = current_pointer(ctx, table, url, &store).await?;
    let bytes = pointer.read(ctx, &store).await?;
    let metadata =
        TableMetadata::from_json(&bytes).map_err(|e| DataFusionError::External(Box::new(e)))?;
    if !gc_enabled(&metadata) {
        return plan_err!("Cannot delete orphan files: GC is disabled");
    }
    let root = super::expire_snapshots::strip_trailing_slashes(&metadata.location);
    if checked_path(&store, url, root)? != store.prefix_path
        || table
            .lakehouse_table()
            .and_then(|t| t.table_identity.table_id.as_ref())
            .is_some_and(|id| metadata.table_uuid.map(|uuid| uuid.to_string()).as_ref() != Some(id))
    {
        return plan_err!("Iceberg metadata does not match the bound table identity");
    }

    let same_store = |raw: &str, location: &Url| prefixes.same_store(url, raw, location);
    let leaf_matches = |raw: &str, location: &Url| prefixes.matches(url, raw, location);
    let (mut reachable, mut conflicts) = referenced_table_paths(
        &store,
        url,
        &metadata,
        OrphanPrefixes {
            same_store: &same_store,
            matches: &leaf_matches,
        },
    )
    .await?;
    let metadata_dir = store.prefix_path.clone().join("metadata");
    let hint = metadata_dir.clone().join("version-hint.text");
    reachable.insert(hint.clone());
    if pointer.raw.is_none() {
        reachable.insert(pointer.path.clone());
    }
    for raw in pointer.raw.iter().chain(
        metadata
            .metadata_log
            .iter()
            .map(|entry| &entry.metadata_file),
    ) {
        let location = crate::utils::parse_absolute_url(raw);
        if let Some(location) = &location
            && let Some(path) = onelake_orphan_path(&store, url, location, raw)?
        {
            reachable.insert(path);
        } else {
            let path = checked_path(&store, location.as_ref().unwrap_or(url), raw)?;
            if location
                .as_ref()
                .is_none_or(|location| prefixes.matches(url, raw, location))
            {
                reachable.insert(path);
            } else {
                conflicts.insert(path);
            }
        }
        if reachable.len() + conflicts.len() > MAX_PATHS {
            return plan_err!("Orphan file inventory exceeds {MAX_PATHS} physical paths");
        }
    }
    let mut candidates = match input {
        Some(input) => view_candidates(input, &prefixes, url, &store, &prefix, cutoff).await?,
        None => listed_candidates(url, &store, &metadata, &prefix, &reachable, cutoff).await?,
    };
    // An explicit file inventory can include hidden markers of in-flight hint writes.
    candidates.retain(|c| !reachable.contains(&c.path) && !is_pending_hint(&c.path, &metadata_dir));
    protect_hadoop_versions(&store, &metadata_dir, &hint, &pointer.path, &mut candidates).await?;
    if let Some(conflict) = candidates.iter().find(|c| conflicts.contains(&c.path))
        && mismatch == "ERROR"
    {
        return plan_err!("Conflicting authorities/schemes for {}", conflict.location);
    }
    if mismatch == "IGNORE" {
        candidates.retain(|c| !conflicts.contains(&c.path));
    }
    if url.scheme() == "file" && !candidates.is_empty() {
        let root = store.prefix_path.clone();
        candidates =
            tokio::task::spawn_blocking(move || filter_local_aliases(candidates, reachable, &root))
                .await
                .map_err(|e| DataFusionError::External(Box::new(e)))??;
    }

    if !candidates.is_empty() {
        // A filesystem table may be replaced at the same versioned metadata path.
        if current_pointer(ctx, table, url, &store).await? != pointer
            || pointer.read(ctx, &store).await? != bytes
        {
            return plan_err!(
                "Iceberg metadata changed during orphan file scan; retry the procedure"
            );
        }
    }
    let paths = delete_candidates(
        &store.base,
        candidates,
        dry_run,
        concurrency as usize,
        stream_results,
    )
    .await?;
    Ok(RecordBatch::try_new(
        invocation.procedure.schema(),
        vec![Arc::new(StringArray::from(paths))],
    )?)
}

async fn protect_hadoop_versions(
    store: &StoreContext,
    metadata_dir: &Path,
    hint: &Path,
    current: &Path,
    candidates: &mut Vec<Candidate>,
) -> Result<()> {
    let hadoop_version = |path: &Path| {
        let name = path.filename()?;
        if !name.starts_with('v') || path.parent().as_ref() != Some(metadata_dir) {
            return None;
        }
        Some(parse_metadata_file_name(name)?.version)
    };
    // A catalog may point at a UUID file or an earlier version than the
    // highest object in the directory. Only protect paths up to its head.
    let Some(head) = hadoop_version(current) else {
        return Ok(());
    };
    let version = |c: &Candidate| hadoop_version(&c.path).filter(|v| *v <= head);
    if !candidates.iter().any(|c| version(c).is_some()) {
        return Ok(());
    }

    // Check reservations before reading the hint. A delayed Create can publish
    // an older version just before its marker disappears, even when the caller's
    // file_list_view omitted that marker.
    let mut objects = store.base.list(Some(metadata_dir));
    while let Some(object) = objects.try_next().await? {
        if is_pending_hint(&object.location, metadata_dir) {
            candidates.retain(|c| version(c).is_none());
            return Ok(());
        }
    }
    let bytes = match store.base.get(hint).await {
        Ok(object) => object.bytes().await?,
        Err(object_store::Error::NotFound { .. }) => return Ok(()),
        Err(error) => return Err(error.into()),
    };
    // Hadoop follows each consecutive version from a numeric hint, including
    // files that have already left the metadata log.
    if let Some(first) = std::str::from_utf8(&bytes)
        .ok()
        .and_then(|text| text.lines().next())
        .and_then(|line| line.trim().parse::<i32>().ok())
    {
        candidates.retain(|c| version(c).is_none_or(|v| v < first));
    }
    Ok(())
}

async fn delete_candidates(
    base: &Arc<dyn object_store::ObjectStore>,
    candidates: Vec<Candidate>,
    dry_run: bool,
    concurrency: usize,
    stream_results: bool,
) -> Result<Vec<String>> {
    let mut results = stream::iter(candidates)
        .map(|object| async move {
            if !dry_run {
                // An upload may have replaced a listed object while the inventory was built.
                if let Some(listed) = &object.listed {
                    match base.head(&object.path).await {
                        Ok(current) if !same_listed_object(listed, &current) => return Ok(None),
                        Err(object_store::Error::NotFound { .. }) => return Ok(None),
                        Err(e) => return Err(DataFusionError::from(e)),
                        Ok(_) => {}
                    }
                }
                match base.delete(&object.path).await {
                    Ok(()) | Err(object_store::Error::NotFound { .. }) => {}
                    Err(e) => return Err(e.into()),
                }
            }
            Ok(Some(object.location))
        })
        .buffer_unordered(concurrency.min(MAX_DELETE_CONCURRENCY))
        .try_filter_map(futures::future::ok);
    let mut paths = vec![];
    while let Some(path) = results.try_next().await? {
        if !stream_results || paths.len() < STREAM_RESULT_SAMPLE_SIZE {
            paths.push(path);
        }
    }
    Ok(paths)
}

async fn listed_candidates(
    url: &Url,
    store: &StoreContext,
    metadata: &TableMetadata,
    prefix: &Path,
    reachable: &HashSet<Path>,
    cutoff: i64,
) -> Result<Vec<Candidate>> {
    let fields: HashSet<_> = metadata
        .partition_specs
        .iter()
        .flat_map(|spec| spec.fields())
        .map(|field| field.name.as_str())
        .collect();

    let mut candidates = vec![];
    let mut listing = store.base.list(Some(prefix));
    while let Some(object) = listing.try_next().await? {
        let hidden = {
            let Some(mut parts) = object.location.prefix_match(prefix) else {
                return plan_err!("Object store returned a file outside the table directory");
            };
            parts.any(|part| {
                let name = part.as_ref();
                name.starts_with(['.', '_'])
                    && !name
                        .split_once('=')
                        .is_some_and(|(name, _)| fields.contains(name))
            })
        };
        if object.last_modified.timestamp_millis() < cutoff
            && !hidden
            && !reachable.contains(&object.location)
        {
            if candidates.len() >= MAX_PATHS {
                return plan_err!(
                    "Orphan file scan exceeds the coordinator limit of {MAX_PATHS} candidates"
                );
            }
            let location = if url.scheme() == "file" && url.host_str().is_none() {
                format!("file:/{}", object.location)
            } else {
                crate::io::listed_file_uri(url, &object.location)?
            };
            candidates.push(Candidate {
                path: object.location.clone(),
                location,
                listed: Some(object),
            });
        }
    }
    Ok(candidates)
}

#[cfg(test)]
#[expect(clippy::expect_used)]
mod tests {
    use chrono::TimeZone;
    use datafusion::arrow::datatypes::{Field, Schema};
    use datafusion::common::DFSchema;
    use datafusion_expr::EmptyRelation;
    use futures::stream::BoxStream;
    use object_store::memory::InMemory;
    use object_store::{
        CopyOptions, GetOptions, GetResult, ListResult, MultipartUpload, ObjectStore,
        PutMultipartOptions, PutOptions, PutPayload, PutResult,
    };

    use super::*;
    use crate::procedure::descriptor::IcebergProcedureType;
    use crate::procedure::expire_snapshots::ExpireSnapshots;
    use crate::procedure::rewrite_manifests::tests::entry;
    use crate::spec::{
        FormatVersion, ManifestContentType, ManifestListWriteContext, ManifestListWriter,
        ManifestMetadata, ManifestWriter, PartitionSpec, Schema as IcebergSchema,
    };

    fn empty_plan(last_modified: DataType) -> LogicalPlan {
        let schema = Schema::new(vec![
            Field::new("file_path", DataType::Utf8, false),
            Field::new("last_modified", last_modified, false),
        ]);
        LogicalPlan::EmptyRelation(EmptyRelation {
            produce_one_row: false,
            schema: Arc::new(DFSchema::try_from(schema).expect("dfschema")),
        })
    }

    #[test]
    fn project_file_list_rejects_timezone_less_timestamps() {
        assert!(
            project_file_list(empty_plan(
                DataType::Timestamp(TimeUnit::Microsecond, None,)
            ))
            .is_err()
        );

        let projected = project_file_list(empty_plan(DataType::Timestamp(
            TimeUnit::Millisecond,
            Some("America/Los_Angeles".into()),
        )))
        .expect("timezone-aware timestamp should succeed");
        assert_eq!(
            projected
                .schema()
                .field_with_unqualified_name("last_modified")
                .expect("field")
                .data_type(),
            &DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
        );
    }

    #[tokio::test]
    async fn s3a_metadata_dependencies_are_protected_in_orphan_scan_only() {
        let url = Url::parse("s3://bucket/table/").expect("url");
        let store = StoreContext::new(Arc::new(InMemory::new()), &url).expect("store");
        let schema = IcebergSchema::builder().build().expect("schema");
        let spec = PartitionSpec::unpartitioned_spec();
        let mut writer = ManifestWriter::new(
            Some(10),
            None,
            ManifestMetadata::new(
                Arc::new(schema.clone()),
                0,
                spec.clone(),
                FormatVersion::V2,
                ManifestContentType::Data,
            ),
        );
        let mut manifest_entry = entry(1, FormatVersion::V2);
        manifest_entry.data_file.file_path = "s3a://bucket/table/data/1.parquet".into();
        writer.add_entry(manifest_entry);
        let manifest_bytes = writer.to_avro_bytes_v2().expect("manifest");
        let manifest_uri = "s3n://bucket/table/metadata/input-0.avro".to_string();
        let mut descriptor = writer
            .into_manifest_file(manifest_uri, 0, 10)
            .expect("descriptor");
        descriptor.manifest_length = manifest_bytes.len() as i64;
        store
            .prefixed
            .put(&Path::from("metadata/input-0.avro"), manifest_bytes.into())
            .await
            .expect("put manifest");

        let mut list = ManifestListWriter::new();
        list.append(descriptor);
        let list_bytes = list
            .to_bytes_with_context(ManifestListWriteContext {
                version: FormatVersion::V2,
                snapshot_id: 10,
                parent_snapshot_id: None,
                sequence_number: 1,
                first_row_id: None,
            })
            .expect("list");
        store
            .prefixed
            .put(&Path::from("metadata/list.avro"), list_bytes.into())
            .await
            .expect("put list");

        let metadata: TableMetadata = serde_json::from_value(serde_json::json!({
            "format-version": 2,
            "table-uuid": "00000000-0000-0000-0000-000000000001",
            "location": "s3://bucket/table",
            "last-sequence-number": 1,
            "last-updated-ms": 1000,
            "last-column-id": 0,
            "current-schema-id": 0,
            "schemas": [schema],
            "default-spec-id": 0,
            "partition-specs": [spec],
            "last-partition-id": 999,
            "default-sort-order-id": 0,
            "sort-orders": [{"order-id": 0, "fields": []}],
            "current-snapshot-id": 10,
            "snapshots": [{
                "snapshot-id": 10,
                "sequence-number": 1,
                "timestamp-ms": 100,
                "manifest-list": "s3a://bucket/table/metadata/list.avro",
                "summary": {"operation": "append"}
            }]
        }))
        .expect("metadata");

        let procedure = IcebergProcedureType::RemoveOrphanFiles
            .descriptor()
            .expect("descriptor");
        let mut arguments = vec![LakeProcedureValue::Null; procedure.parameters.len()];
        arguments[0] = LakeProcedureValue::Utf8("t".into());
        let invocation = LakeProcedureInvocation {
            procedure,
            arguments,
        };
        let prefixes = Prefixes::new(&invocation).expect("prefixes");
        let same_store = |raw: &str, loc: &Url| prefixes.same_store(&url, raw, loc);
        let leaf_matches = |raw: &str, loc: &Url| prefixes.matches(&url, raw, loc);
        let (reachable, conflicts) = referenced_table_paths(
            &store,
            &url,
            &metadata,
            OrphanPrefixes {
                same_store: &same_store,
                matches: &leaf_matches,
            },
        )
        .await
        .expect("orphan inventory with equivalent s3a/s3n schemes");
        assert!(conflicts.is_empty());
        assert_eq!(
            reachable,
            HashSet::from([
                Path::from("table/metadata/list.avro"),
                Path::from("table/metadata/input-0.avro"),
                Path::from("table/data/1.parquet"),
            ]),
        );

        let exp_procedure = IcebergProcedureType::ExpireSnapshots
            .descriptor()
            .expect("descriptor");
        let mut exp_arguments = vec![LakeProcedureValue::Null; exp_procedure.parameters.len()];
        exp_arguments[0] = LakeProcedureValue::Utf8("t".into());
        let exp_invocation = LakeProcedureInvocation {
            procedure: exp_procedure,
            arguments: exp_arguments,
        };
        let expire = ExpireSnapshots::from_invocation(&exp_invocation).expect("expire");
        assert!(
            expire
                .prepare(&TaskContext::default(), &store, &url, &metadata)
                .await
                .is_err(),
            "expire_snapshots must preserve strict scheme checks"
        );

        // Multiple v1 inline snapshots sharing manifests must read each physical manifest once.
        let counted = Arc::new(crate::io::test_store::TestStore::new(store.base.clone()));
        let counted_store = StoreContext::new(counted.clone(), &url).expect("counted store");
        let mut inline_metadata = metadata.clone();
        inline_metadata.format_version = FormatVersion::V1;
        inline_metadata.current_snapshot_id = Some(20);
        inline_metadata.snapshots = serde_json::from_value(serde_json::json!([
            {
                "snapshot-id": 10,
                "timestamp-ms": 100,
                "manifests": ["s3a://bucket/table/metadata/input-0.avro"],
                "summary": {"operation": "append"}
            },
            {
                "snapshot-id": 20,
                "parent-snapshot-id": 10,
                "timestamp-ms": 200,
                "manifests": ["s3n://bucket/table/metadata/input-0.avro"],
                "summary": {"operation": "append"}
            }
        ]))
        .expect("inline snapshots");
        let (inline_reachable, inline_conflicts) = referenced_table_paths(
            &counted_store,
            &url,
            &inline_metadata,
            OrphanPrefixes {
                same_store: &same_store,
                matches: &leaf_matches,
            },
        )
        .await
        .expect("inline v1 orphan inventory");
        assert!(inline_conflicts.is_empty());
        assert_eq!(
            inline_reachable,
            HashSet::from([
                Path::from("table/metadata/input-0.avro"),
                Path::from("table/data/1.parquet"),
            ]),
        );
        assert_eq!(
            *counted.gets.lock().expect("gets"),
            std::collections::HashMap::from([("table/metadata/input-0.avro".to_string(), 1)]),
        );
    }

    #[derive(Debug)]
    struct VersionedCloudStore {
        inner: InMemory,
    }

    impl std::fmt::Display for VersionedCloudStore {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            write!(f, "VersionedCloudStore")
        }
    }

    #[async_trait::async_trait]
    impl ObjectStore for VersionedCloudStore {
        async fn put_opts(
            &self,
            location: &Path,
            payload: PutPayload,
            opts: PutOptions,
        ) -> object_store::Result<PutResult> {
            self.inner.put_opts(location, payload, opts).await
        }

        async fn put_multipart_opts(
            &self,
            location: &Path,
            opts: PutMultipartOptions,
        ) -> object_store::Result<Box<dyn MultipartUpload>> {
            self.inner.put_multipart_opts(location, opts).await
        }

        async fn get_opts(
            &self,
            location: &Path,
            options: GetOptions,
        ) -> object_store::Result<GetResult> {
            let mut res = self.inner.get_opts(location, options).await?;
            // Simulate HTTP RFC-2822 HEAD precision, quoted ETag, and version header.
            res.meta.last_modified = chrono::Utc
                .timestamp_opt(res.meta.last_modified.timestamp(), 0)
                .single()
                .expect("sec");
            res.meta.version = Some("ver-1".into());
            Ok(res)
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
            self.inner
                .list(prefix)
                .map(|item| {
                    let mut meta = item?;
                    // Simulate XML LIST: unquoted ETag, sub-second timestamp, and unset version.
                    meta.last_modified = chrono::Utc
                        .timestamp_millis_opt(946_684_800_512)
                        .single()
                        .expect("ms");
                    if let Some(etag) = &mut meta.e_tag {
                        *etag = etag.trim_matches('"').to_string();
                    }
                    meta.version = None;
                    Ok(meta)
                })
                .boxed()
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

    #[tokio::test]
    async fn versioned_cloud_orphans_are_deleted_unless_replaced() {
        let raw_store = Arc::new(VersionedCloudStore {
            inner: InMemory::new(),
        });
        let base: Arc<dyn ObjectStore> = raw_store.clone();
        let url = Url::parse("s3://bucket/table/").expect("url");
        let store = StoreContext::new(base.clone(), &url).expect("store");
        let metadata: TableMetadata = serde_json::from_value(serde_json::json!({
            "format-version": 2,
            "table-uuid": "00000000-0000-0000-0000-000000000001",
            "location": "s3://bucket/table",
            "last-sequence-number": 0,
            "last-updated-ms": 1000,
            "last-column-id": 0,
            "current-schema-id": 0,
            "schemas": [{"type": "struct", "schema-id": 0, "fields": []}],
            "default-spec-id": 0,
            "partition-specs": [{"spec-id": 0, "fields": []}],
            "last-partition-id": 999,
            "default-sort-order-id": 0,
            "sort-orders": [{"order-id": 0, "fields": []}]
        }))
        .expect("metadata");

        let orphan = Path::from("table/data/orphan.parquet");
        let replaced = Path::from("table/data/replaced.parquet");
        let wrong_version = Path::from("table/data/wrong-version.parquet");
        base.put(&orphan, "old".into()).await.expect("put orphan");
        base.put(&replaced, "old".into())
            .await
            .expect("put replaced");
        base.put(&wrong_version, "old".into())
            .await
            .expect("put wrong version");

        // Align underlying timestamps with the simulated 2000-01-01 LIST second for unchanged orphan,
        // then overwrite `replaced` after listing so its ETag and timestamp advance.
        let mut candidates = listed_candidates(
            &url,
            &store,
            &metadata,
            &store.prefix_path,
            &HashSet::new(),
            1_000_000_000_000,
        )
        .await
        .expect("listed");
        assert_eq!(candidates.len(), 3);
        let orphan_head = raw_store.inner.head(&orphan).await.expect("head");
        let wrong_head = raw_store
            .inner
            .head(&wrong_version)
            .await
            .expect("wrong head");
        for candidate in &mut candidates {
            if candidate.path == orphan
                && let Some(listed) = &mut candidate.listed
            {
                listed.last_modified = orphan_head.last_modified;
            }
            if candidate.path == wrong_version
                && let Some(listed) = &mut candidate.listed
            {
                listed.last_modified = wrong_head.last_modified;
                listed.version = Some("ver-0".into());
            }
        }
        base.put(&replaced, "new-upload".into())
            .await
            .expect("overwrite replaced");

        let deleted = delete_candidates(&base, candidates, false, 2, false)
            .await
            .expect("delete");
        assert_eq!(deleted, vec!["s3://bucket/table/data/orphan.parquet"]);
        assert!(base.head(&orphan).await.is_err());
        assert!(base.head(&replaced).await.is_ok());
        assert!(base.head(&wrong_version).await.is_ok());
    }

    #[derive(Debug)]
    struct AgedObjectStore {
        inner: InMemory,
        timestamps:
            std::sync::Mutex<std::collections::HashMap<Path, chrono::DateTime<chrono::Utc>>>,
    }

    impl std::fmt::Display for AgedObjectStore {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            write!(f, "AgedObjectStore")
        }
    }

    #[async_trait::async_trait]
    impl ObjectStore for AgedObjectStore {
        async fn put_opts(
            &self,
            location: &Path,
            payload: PutPayload,
            opts: PutOptions,
        ) -> object_store::Result<PutResult> {
            self.inner.put_opts(location, payload, opts).await
        }

        async fn put_multipart_opts(
            &self,
            location: &Path,
            opts: PutMultipartOptions,
        ) -> object_store::Result<Box<dyn MultipartUpload>> {
            self.inner.put_multipart_opts(location, opts).await
        }

        async fn get_opts(
            &self,
            location: &Path,
            options: GetOptions,
        ) -> object_store::Result<GetResult> {
            let mut res = self.inner.get_opts(location, options).await?;
            if let Some(ts) = self.timestamps.lock().expect("timestamps").get(location) {
                res.meta.last_modified = *ts;
            }
            Ok(res)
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
            let overrides = self.timestamps.lock().expect("timestamps").clone();
            self.inner
                .list(prefix)
                .map(move |item| {
                    let mut meta = item?;
                    if let Some(ts) = overrides.get(&meta.location) {
                        meta.last_modified = *ts;
                    }
                    Ok(meta)
                })
                .boxed()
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

    struct PointerOrphanCatalog {
        location: String,
        pointer: std::sync::Mutex<String>,
        marker: &'static str,
        advance_on_get: std::sync::Mutex<Option<String>>,
        get_count: std::sync::atomic::AtomicUsize,
    }

    fn orphan_unsupported<T>() -> sail_catalog::error::CatalogResult<T> {
        Err(sail_catalog::error::CatalogError::NotSupported(
            "unused test catalog operation".into(),
        ))
    }

    #[async_trait::async_trait]
    impl sail_catalog::provider::CatalogProvider for PointerOrphanCatalog {
        fn lakehouse_capabilities(&self) -> Vec<sail_catalog::lakehouse::LakehouseCapability> {
            vec![sail_catalog::lakehouse::LakehouseCapability::IcebergPointerGarbageCollection]
        }

        fn get_name(&self) -> &str {
            "glue_or_hms"
        }

        async fn get_table(
            &self,
            _: &sail_catalog::provider::Namespace,
            _: &str,
        ) -> sail_catalog::error::CatalogResult<sail_common_datafusion::catalog::TableStatus>
        {
            let count = self
                .get_count
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            let mut pointer = self.pointer.lock().expect("pointer");
            // Advance pointer on the second get_table call (pre-delete re-check) if configured.
            if count >= 2
                && let Some(next) = self.advance_on_get.lock().expect("advance").take()
            {
                *pointer = next;
            }
            Ok(sail_common_datafusion::catalog::TableStatus {
                catalog: Some("glue_or_hms".into()),
                database: vec!["default".into()],
                name: "items".into(),
                kind: sail_common_datafusion::catalog::TableKind::Table {
                    columns: vec![],
                    comment: None,
                    constraints: vec![],
                    location: Some(self.location.clone()),
                    format: "iceberg".into(),
                    partition_by: vec![],
                    sort_by: vec![],
                    bucket_by: None,
                    properties: vec![
                        ("table_type".into(), "ICEBERG".into()),
                        (
                            sail_common_datafusion::catalog::managed::METADATA_LOCATION_UNDERSCORE_KEY
                                .into(),
                            pointer.clone(),
                        ),
                    ]
                    .into_iter()
                    .map(|(k, v)| {
                        if k == "table_type" {
                            (self.marker.into(), v)
                        } else {
                            (k, v)
                        }
                    })
                    .collect(),
                    is_external: true,
                },
                catalog_metadata: vec![],
            })
        }

        async fn create_database(
            &self,
            _: &sail_catalog::provider::Namespace,
            _: sail_catalog::provider::CreateDatabaseOptions,
        ) -> sail_catalog::error::CatalogResult<sail_common_datafusion::catalog::DatabaseStatus>
        {
            orphan_unsupported()
        }
        async fn get_database(
            &self,
            _: &sail_catalog::provider::Namespace,
        ) -> sail_catalog::error::CatalogResult<sail_common_datafusion::catalog::DatabaseStatus>
        {
            orphan_unsupported()
        }
        async fn list_databases(
            &self,
            _: Option<&sail_catalog::provider::Namespace>,
        ) -> sail_catalog::error::CatalogResult<Vec<sail_common_datafusion::catalog::DatabaseStatus>>
        {
            orphan_unsupported()
        }
        async fn drop_database(
            &self,
            _: &sail_catalog::provider::Namespace,
            _: sail_catalog::provider::DropDatabaseOptions,
        ) -> sail_catalog::error::CatalogResult<()> {
            orphan_unsupported()
        }
        async fn create_table(
            &self,
            _: &sail_catalog::provider::Namespace,
            _: &str,
            _: sail_catalog::provider::CreateTableOptions,
        ) -> sail_catalog::error::CatalogResult<sail_common_datafusion::catalog::TableStatus>
        {
            orphan_unsupported()
        }
        async fn list_tables(
            &self,
            _: &sail_catalog::provider::Namespace,
        ) -> sail_catalog::error::CatalogResult<Vec<sail_common_datafusion::catalog::TableStatus>>
        {
            orphan_unsupported()
        }
        async fn drop_table(
            &self,
            _: &sail_catalog::provider::Namespace,
            _: &str,
            _: sail_catalog::provider::DropTableOptions,
        ) -> sail_catalog::error::CatalogResult<()> {
            orphan_unsupported()
        }
        async fn alter_table(
            &self,
            _: &sail_catalog::provider::Namespace,
            _: &str,
            _: sail_catalog::provider::AlterTableOptions,
        ) -> sail_catalog::error::CatalogResult<()> {
            orphan_unsupported()
        }
        async fn create_view(
            &self,
            _: &sail_catalog::provider::Namespace,
            _: &str,
            _: sail_catalog::provider::CreateViewOptions,
        ) -> sail_catalog::error::CatalogResult<sail_common_datafusion::catalog::TableStatus>
        {
            orphan_unsupported()
        }
        async fn get_view(
            &self,
            _: &sail_catalog::provider::Namespace,
            _: &str,
        ) -> sail_catalog::error::CatalogResult<sail_common_datafusion::catalog::TableStatus>
        {
            orphan_unsupported()
        }
        async fn list_views(
            &self,
            _: &sail_catalog::provider::Namespace,
        ) -> sail_catalog::error::CatalogResult<Vec<sail_common_datafusion::catalog::TableStatus>>
        {
            orphan_unsupported()
        }
        async fn drop_view(
            &self,
            _: &sail_catalog::provider::Namespace,
            _: &str,
            _: sail_catalog::provider::DropViewOptions,
        ) -> sail_catalog::error::CatalogResult<()> {
            orphan_unsupported()
        }
    }

    const S3_TABLE: &str = "s3://bucket/table";

    async fn setup_pointer_orphan_fixture(
        table_location: &str,
        pointer_location: &str,
        reference_location: &str,
        marker: &'static str,
        advance_on_get: Option<String>,
    ) -> (
        Arc<AgedObjectStore>,
        Arc<TaskContext>,
        ProcedureTable,
        Url,
        i64,
    ) {
        use datafusion::prelude::{SessionConfig, SessionContext};
        use sail_catalog::manager::{CatalogManager, CatalogManagerOptions};

        let url = Url::parse(&format!("{table_location}/")).expect("url");
        let table_location = table_location.to_string();
        let prefix = crate::utils::url_to_object_path(&url).expect("prefix");
        let key = |rel: &str| Path::parse(format!("{prefix}/{rel}")).expect("key");
        let now = chrono::Utc::now();
        let old_ts = now - chrono::Duration::days(5);
        let recent_ts = now - chrono::Duration::hours(2);
        let cutoff_us = (now - chrono::Duration::days(2)).timestamp_micros();

        let aged = Arc::new(AgedObjectStore {
            inner: InMemory::new(),
            timestamps: std::sync::Mutex::new(std::collections::HashMap::from([
                (key("data/live.parquet"), old_ts),
                (key("data/orphan.parquet"), old_ts),
                (key("data/recent-orphan.parquet"), recent_ts),
                (key("metadata/m1.avro"), old_ts),
                (key("metadata/list-1.avro"), old_ts),
                (key("metadata/00000-prev.metadata.json"), old_ts),
                (key("metadata/00001-curr.metadata.json"), old_ts),
                (key("metadata/orphan.metadata.json"), old_ts),
                (key("metadata/v9.metadata.json"), old_ts),
            ])),
        });
        let base: Arc<dyn ObjectStore> = aged.clone();
        let store = StoreContext::new(base.clone(), &url).expect("store");
        let schema = IcebergSchema::builder().build().expect("schema");
        let spec = PartitionSpec::unpartitioned_spec();

        let mut writer = ManifestWriter::new(
            Some(10),
            None,
            ManifestMetadata::new(
                Arc::new(schema.clone()),
                0,
                spec.clone(),
                FormatVersion::V2,
                ManifestContentType::Data,
            ),
        );
        let mut manifest_entry = entry(1, FormatVersion::V2);
        manifest_entry.data_file.file_path = format!("{reference_location}/data/live.parquet");
        writer.add_entry(manifest_entry);
        let manifest_bytes = writer.to_avro_bytes_v2().expect("manifest");
        let mut descriptor = writer
            .into_manifest_file(format!("{reference_location}/metadata/m1.avro"), 0, 10)
            .expect("descriptor");
        descriptor.manifest_length = manifest_bytes.len() as i64;
        store
            .prefixed
            .put(&Path::from("metadata/m1.avro"), manifest_bytes.into())
            .await
            .expect("put manifest");

        let mut list = ManifestListWriter::new();
        list.append(descriptor);
        let list_bytes = list
            .to_bytes_with_context(ManifestListWriteContext {
                version: FormatVersion::V2,
                snapshot_id: 10,
                parent_snapshot_id: None,
                sequence_number: 1,
                first_row_id: None,
            })
            .expect("list");
        store
            .prefixed
            .put(&Path::from("metadata/list-1.avro"), list_bytes.into())
            .await
            .expect("put list");

        for rel in [
            "data/live.parquet",
            "data/orphan.parquet",
            "data/recent-orphan.parquet",
            "metadata/00000-prev.metadata.json",
            "metadata/orphan.metadata.json",
            "metadata/v9.metadata.json",
        ] {
            store
                .prefixed
                .put(&Path::from(rel), b"payload".to_vec().into())
                .await
                .expect("put file");
        }

        let metadata: TableMetadata = serde_json::from_value(serde_json::json!({
            "format-version": 2,
            "table-uuid": "00000000-0000-0000-0000-000000000099",
            "location": table_location,
            "last-sequence-number": 1,
            "last-updated-ms": 1000,
            "last-column-id": 0,
            "current-schema-id": 0,
            "schemas": [schema],
            "default-spec-id": 0,
            "partition-specs": [spec],
            "last-partition-id": 999,
            "default-sort-order-id": 0,
            "sort-orders": [{"order-id": 0, "fields": []}],
            "current-snapshot-id": 10,
            "snapshots": [{
                "snapshot-id": 10,
                "sequence-number": 1,
                "timestamp-ms": 100,
                "manifest-list": format!("{reference_location}/metadata/list-1.avro"),
                "summary": {"operation": "append"}
            }],
            "metadata-log": [{
                "timestamp-ms": 500,
                "metadata-file": format!("{reference_location}/metadata/00000-prev.metadata.json")
            }]
        }))
        .expect("metadata");
        let pointer = format!("{pointer_location}/metadata/00001-curr.metadata.json");
        store
            .prefixed
            .put(
                &Path::from("metadata/00001-curr.metadata.json"),
                metadata.to_json().expect("json").into(),
            )
            .await
            .expect("put curr metadata");

        let catalog = Arc::new(PointerOrphanCatalog {
            location: table_location.clone(),
            pointer: std::sync::Mutex::new(pointer.clone()),
            marker,
            advance_on_get: std::sync::Mutex::new(advance_on_get),
            get_count: std::sync::atomic::AtomicUsize::new(0),
        });
        let manager = Arc::new(
            CatalogManager::try_new(CatalogManagerOptions {
                catalogs: std::collections::HashMap::from([(
                    "glue_or_hms".into(),
                    catalog as Arc<dyn sail_catalog::provider::CatalogProvider>,
                )]),
                default_catalog: "glue_or_hms".into(),
                default_database: vec!["default".into()],
                global_temporary_database: vec!["global_temp".into()],
            })
            .expect("manager"),
        );
        let resolved = manager
            .resolve_lakehouse_table(
                &["glue_or_hms", "default", "items"],
                sail_catalog::lakehouse::ResolveLakehouseTableRequest {
                    catalog_table: vec!["glue_or_hms".into(), "default".into(), "items".into()],
                    operation: sail_common_datafusion::catalog::LakehouseOperation::Maintenance,
                    requested_format: Some(
                        sail_common_datafusion::catalog::LakehouseFormat::Iceberg,
                    ),
                    options: vec![],
                },
            )
            .await
            .expect("resolve");
        let session = SessionContext::new_with_config(SessionConfig::new().with_extension(manager));
        session.runtime_env().register_object_store(&url, base);
        let table = ProcedureTable {
            table_location,
            table_properties: resolved.status.display_properties,
            lakehouse_table: Some(resolved.execution),
        };
        (aged, session.task_ctx(), table, url, cutoff_us)
    }

    fn orphan_invocation(older_than_us: i64, dry_run: bool) -> LakeProcedureInvocation {
        let procedure = IcebergProcedureType::RemoveOrphanFiles
            .descriptor()
            .expect("descriptor");
        let mut arguments = vec![LakeProcedureValue::Null; procedure.parameters.len()];
        arguments[0] = LakeProcedureValue::Utf8("items".into());
        arguments[1] = LakeProcedureValue::TimestampMicros(older_than_us);
        arguments[3] = LakeProcedureValue::Boolean(dry_run);
        LakeProcedureInvocation {
            procedure,
            arguments,
        }
    }

    fn orphan_paths(batch: &RecordBatch) -> Vec<String> {
        let mut paths: Vec<String> = batch
            .column(0)
            .as_string::<i32>()
            .iter()
            .flatten()
            .map(ToString::to_string)
            .collect();
        paths.sort();
        paths
    }

    #[tokio::test]
    async fn remove_orphan_files_reads_configured_aliases_from_the_table_store() {
        for references in [
            "s3://alias/table",
            "s3a://alias/table",
            "custom://bucket/table",
        ] {
            let (store, ctx, table, url, cutoff_us) =
                setup_pointer_orphan_fixture(S3_TABLE, S3_TABLE, references, "table_type", None)
                    .await;
            // Only the table store contains the manifest list and manifest.
            let mut invocation = orphan_invocation(cutoff_us, false);
            invocation.arguments[6] =
                LakeProcedureValue::StringMap(BTreeMap::from([("custom".into(), "s3".into())]));
            invocation.arguments[7] =
                LakeProcedureValue::StringMap(BTreeMap::from([("alias".into(), "bucket".into())]));
            let deleted = execute(&ctx, &table, &url, &invocation, None)
                .await
                .expect("remove only orphans");
            assert_eq!(
                orphan_paths(&deleted),
                vec![
                    "s3://bucket/table/data/orphan.parquet",
                    "s3://bucket/table/metadata/orphan.metadata.json",
                    "s3://bucket/table/metadata/v9.metadata.json",
                ]
            );
            for rel in [
                "data/live.parquet",
                "metadata/list-1.avro",
                "metadata/m1.avro",
            ] {
                store
                    .inner
                    .head(&Path::from(format!("table/{rel}")))
                    .await
                    .expect("live file");
            }
        }
    }

    #[tokio::test]
    async fn remove_orphan_files_preserves_mixed_onelake_references() {
        let abfs = "abfss://My%20Workspace%2520@onelake.dfs.fabric.microsoft.com/lake/table";
        let https = "https://onelake.blob.fabric.microsoft.com/My%20Workspace%2520/lake/table";
        let wasb = "wasbs://My%20Workspace%2520@onelake.blob.fabric.microsoft.com/lake/table";
        let azure_prefix = "lake/table";
        let https_prefix = "My Workspace%20/lake/table";
        let id = "00000000-0000-0000-0000-000000000001";
        let dfs = format!("https://onelake.dfs.fabric.microsoft.com/{id}/lake/table");
        let blob = format!("https://onelake.blob.fabric.microsoft.com/{id}/lake/table");
        let guid_prefix = format!("{id}/lake/table");
        for (root, references, prefix, read_prefix) in [
            (
                dfs.as_str(),
                blob.as_str(),
                guid_prefix.as_str(),
                guid_prefix.as_str(),
            ),
            (abfs, https, azure_prefix, https_prefix),
            (https, abfs, https_prefix, azure_prefix),
            (abfs, wasb, azure_prefix, azure_prefix),
        ] {
            let (store, ctx, table, url, cutoff_us) =
                setup_pointer_orphan_fixture(root, references, references, "table_type", None)
                    .await;
            // The listing and reference clients see the same files under their own keys.
            let reader = Arc::new(crate::io::test_store::TestStore::new(Arc::new(
                InMemory::new(),
            )));
            for rel in [
                "metadata/00001-curr.metadata.json",
                "metadata/list-1.avro",
                "metadata/m1.avro",
            ] {
                let listed = Path::parse(format!("{prefix}/{rel}")).expect("listed key");
                let referenced = Path::parse(format!("{read_prefix}/{rel}")).expect("read key");
                let bytes = store
                    .inner
                    .get(&listed)
                    .await
                    .expect("get")
                    .bytes()
                    .await
                    .expect("bytes");
                reader.put(&referenced, bytes.into()).await.expect("put");
            }
            ctx.runtime_env().register_object_store(
                &Url::parse(references).expect("reference URL"),
                reader.clone(),
            );
            let deleted = execute(
                &ctx,
                &table,
                &url,
                &orphan_invocation(cutoff_us, false),
                None,
            )
            .await
            .expect("remove only orphans");
            assert_eq!(
                *reader.gets.lock().expect("read counts"),
                std::collections::HashMap::from([
                    (
                        format!("{read_prefix}/metadata/00001-curr.metadata.json"),
                        2
                    ),
                    (format!("{read_prefix}/metadata/list-1.avro"), 1),
                    (format!("{read_prefix}/metadata/m1.avro"), 1),
                ])
            );
            assert_eq!(
                orphan_paths(&deleted),
                vec![
                    format!("{root}/data/orphan.parquet"),
                    format!("{root}/metadata/orphan.metadata.json"),
                    format!("{root}/metadata/v9.metadata.json"),
                ]
            );
            for rel in [
                "data/live.parquet",
                "metadata/m1.avro",
                "metadata/list-1.avro",
                "metadata/00000-prev.metadata.json",
                "metadata/00001-curr.metadata.json",
            ] {
                let key = Path::parse(format!("{prefix}/{rel}")).expect("live key");
                store.inner.head(&key).await.expect("live file");
            }
            let orphan = Path::parse(format!("{prefix}/data/orphan.parquet")).expect("orphan key");
            assert!(matches!(
                store.inner.head(&orphan).await,
                Err(object_store::Error::NotFound { .. })
            ));
        }
    }

    #[tokio::test]
    async fn remove_orphan_files_https_onelake_handles_sibling_and_explicit_locations() {
        let root = "https://onelake.blob.fabric.microsoft.com/My%20Workspace%2520/lake/table";
        let (store, ctx, table, url, cutoff_us) =
            setup_pointer_orphan_fixture(root, root, root, "table_type", None).await;
        let old_ts = chrono::Utc::now() - chrono::Duration::days(5);
        let decoded_ws = "My Workspace%20";
        let store_ctx =
            StoreContext::new(Arc::clone(&store) as Arc<dyn ObjectStore>, &url).expect("store");
        let metadata: TableMetadata = serde_json::from_value(serde_json::json!({
            "format-version": 2,
            "table-uuid": "00000000-0000-0000-0000-000000000099",
            "location": root,
            "last-sequence-number": 0,
            "last-updated-ms": 1000,
            "last-column-id": 0,
            "current-schema-id": 0,
            "schemas": [{"type": "struct", "schema-id": 0, "fields": []}],
            "default-spec-id": 0,
            "partition-specs": [{"spec-id": 0, "fields": []}],
            "last-partition-id": 999,
            "default-sort-order-id": 0,
            "sort-orders": [{"order-id": 0, "fields": []}]
        }))
        .expect("metadata");

        // Populate sibling directory (`other_data`), prefix-colliding sibling (`table_data`),
        // and a workspace-prefix-colliding directory (`My Workspace%20_other`).
        for rel in [
            "lake/other_data/live.parquet",
            "lake/other_data/orphan.parquet",
            "lake/table_data/live.parquet",
            "lake/table_data/orphan.parquet",
        ] {
            let key = Path::parse(format!("{decoded_ws}/{rel}")).expect("sibling key");
            store
                .timestamps
                .lock()
                .expect("timestamps")
                .insert(key.clone(), old_ts);
            store
                .inner
                .put(&key, b"payload".to_vec().into())
                .await
                .expect("put sibling");
        }
        let other_ws_key =
            Path::parse("My Workspace%20_other/lake/table/orphan.parquet").expect("other ws key");
        store
            .timestamps
            .lock()
            .expect("timestamps")
            .insert(other_ws_key.clone(), old_ts);
        store
            .inner
            .put(&other_ws_key, b"payload".to_vec().into())
            .await
            .expect("put other ws");

        let cutoff_ms = cutoff_us.div_euclid(1000);
        for (dir, expected_uri) in [
            (
                "lake/other_data",
                "https://onelake.blob.fabric.microsoft.com/My%20Workspace%2520/lake/other_data/orphan.parquet",
            ),
            (
                "lake/table_data",
                "https://onelake.blob.fabric.microsoft.com/My%20Workspace%2520/lake/table_data/orphan.parquet",
            ),
        ] {
            let prefix = Path::parse(format!("{decoded_ws}/{dir}")).expect("prefix");
            let reachable =
                HashSet::from([
                    Path::parse(format!("{decoded_ws}/{dir}/live.parquet")).expect("live")
                ]);
            let candidates =
                listed_candidates(&url, &store_ctx, &metadata, &prefix, &reachable, cutoff_ms)
                    .await
                    .expect("sibling listing");
            let locations: Vec<&str> = candidates.iter().map(|c| c.location.as_str()).collect();
            assert_eq!(locations, vec![expected_uri]);
        }

        // Segment-boundary check rejects workspace-prefix collisions.
        let colliding_ws_prefix =
            Path::parse("My Workspace%20_other/lake/table").expect("colliding prefix");
        let err = listed_candidates(
            &url,
            &store_ctx,
            &metadata,
            &colliding_ws_prefix,
            &HashSet::new(),
            cutoff_ms,
        )
        .await
        .err()
        .expect("workspace prefix collision must fail");
        assert!(
            matches!(err, DataFusionError::Plan(ref msg) if msg.contains("workspace")),
            "{err}"
        );

        // Explicit `location` inside the table directory deletes only matching orphans,
        // preserves original workspace encoding, and leaves live files and other dirs intact.
        let mut invocation = orphan_invocation(cutoff_us, false);
        invocation.arguments[2] = LakeProcedureValue::Utf8(format!("{root}/data"));
        let deleted = execute(&ctx, &table, &url, &invocation, None)
            .await
            .expect("explicit location orphan cleanup");
        assert_eq!(
            orphan_paths(&deleted),
            vec![format!("{root}/data/orphan.parquet")]
        );
        assert!(matches!(
            store
                .inner
                .head(
                    &Path::parse(format!("{decoded_ws}/lake/table/data/orphan.parquet"))
                        .expect("orphan key")
                )
                .await,
            Err(object_store::Error::NotFound { .. })
        ));
        for kept in [
            "lake/table/data/live.parquet",
            "lake/table/metadata/orphan.metadata.json",
            "lake/other_data/live.parquet",
            "lake/table_data/live.parquet",
        ] {
            store
                .inner
                .head(&Path::parse(format!("{decoded_ws}/{kept}")).expect("kept key"))
                .await
                .expect("kept file");
        }
    }

    #[tokio::test]
    async fn remove_orphan_files_rejects_same_host_onelake_workspace_aliases() {
        let root = "https://onelake.blob.fabric.microsoft.com/My%20Workspace/lake/table";
        let id = "00000000-0000-0000-0000-000000000001";
        let references = format!("https://onelake.blob.fabric.microsoft.com/{id}/lake/table");
        let (store, ctx, table, url, cutoff_us) =
            setup_pointer_orphan_fixture(root, root, &references, "table_type", None).await;
        // Both spellings can be readable even though listing uses only the friendly name.
        for rel in [
            "metadata/list-1.avro",
            "metadata/m1.avro",
            "data/live.parquet",
        ] {
            let source = Path::parse(format!("My Workspace/lake/table/{rel}")).expect("source");
            let alias = Path::parse(format!("{id}/lake/table/{rel}")).expect("alias");
            store.inner.copy(&source, &alias).await.expect("copy");
        }
        let error = execute(
            &ctx,
            &table,
            &url,
            &orphan_invocation(cutoff_us, false),
            None,
        )
        .await
        .expect_err("workspace equivalence is unknown");
        assert!(
            matches!(error, DataFusionError::Plan(ref msg) if msg.contains("workspace")),
            "{error}"
        );
        for rel in [
            "metadata/list-1.avro",
            "metadata/m1.avro",
            "data/live.parquet",
            "data/orphan.parquet",
        ] {
            let key = Path::parse(format!("My Workspace/lake/table/{rel}")).expect("key");
            store.inner.head(&key).await.expect("no files removed");
        }
    }

    #[tokio::test]
    async fn remove_orphan_files_rejects_ambiguous_onelake_pointers() {
        let root = "abfss://ws@onelake.dfs.fabric.microsoft.com/lake/table";
        for pointer in [
            "abfss://ws@onelake.dfs.fabric.microsoft.com/00000000-0000-0000-0000-000000000002/table",
            "https://onelake.blob.fabric.microsoft.com/ws/00000000-0000-0000-0000-000000000002/table",
            "abfss://00000000-0000-0000-0000-000000000001@onelake.dfs.fabric.microsoft.com/lake/table",
            "https://onelake.blob.fabric.microsoft.com/other/lake/table",
            "https://onelake.blob.fabric.microsoft.com/ws/lake/new metadata",
        ] {
            let (store, ctx, table, url, cutoff_us) =
                setup_pointer_orphan_fixture(root, pointer, root, "table_type", None).await;
            let error = execute(
                &ctx,
                &table,
                &url,
                &orphan_invocation(cutoff_us, false),
                None,
            )
            .await
            .expect_err("reject ambiguous pointer before reading");
            assert!(
                matches!(error, DataFusionError::Plan(ref message)
                    if message.contains("workspace") || message.contains("Ambiguous Iceberg metadata pointer")),
                "{error}"
            );
            store
                .inner
                .head(&Path::from("lake/table/data/orphan.parquet"))
                .await
                .expect("no files removed");
        }
    }

    #[tokio::test]
    async fn remove_orphan_files_aborts_on_ambiguous_onelake_workspace() {
        let root = "abfss://ws@onelake.dfs.fabric.microsoft.com/lake/table";
        for references in [
            "abfss://ws@onelake.dfs.fabric.microsoft.com/00000000-0000-0000-0000-000000000002/table",
            "https://onelake.blob.fabric.microsoft.com/ws/00000000-0000-0000-0000-000000000002/table",
            "https://onelake.blob.fabric.microsoft.com/other/lake/table",
            "https://other.blob.fabric.microsoft.com/ws/lake/table",
        ] {
            let (store, ctx, table, url, cutoff_us) =
                setup_pointer_orphan_fixture(root, root, references, "table_type", None).await;
            let error = execute(
                &ctx,
                &table,
                &url,
                &orphan_invocation(cutoff_us, false),
                None,
            )
            .await
            .expect_err("ambiguous workspace must abort cleanup");
            assert!(matches!(error, DataFusionError::Plan(_)));
            for rel in ["live.parquet", "orphan.parquet"] {
                let key = Path::from(format!("lake/table/data/{rel}"));
                store.inner.head(&key).await.expect("no files removed");
            }
        }
    }

    #[tokio::test]
    async fn remove_orphan_files_succeeds_on_pointer_authoritative_catalog() {
        let (store, ctx, table, url, cutoff_us) =
            setup_pointer_orphan_fixture(S3_TABLE, S3_TABLE, S3_TABLE, "table_type", None).await;
        assert_eq!(
            table.lakehouse_table().expect("ctx").commit,
            CommitAuthority::IcebergMetadataLocationCas
        );

        // A leftover numeric hint cannot make a higher, uncommitted version live.
        store
            .inner
            .put(&Path::from("table/metadata/version-hint.text"), "1".into())
            .await
            .expect("put stale hint");
        // dry_run = true identifies orphan data + orphan metadata files without deleting them.
        let dry = execute(
            &ctx,
            &table,
            &url,
            &orphan_invocation(cutoff_us, true),
            None,
        )
        .await
        .expect("dry run");
        assert_eq!(
            orphan_paths(&dry),
            vec![
                "s3://bucket/table/data/orphan.parquet",
                "s3://bucket/table/metadata/orphan.metadata.json",
                "s3://bucket/table/metadata/v9.metadata.json",
            ]
        );
        assert!(
            store
                .inner
                .head(&Path::from("table/data/orphan.parquet"))
                .await
                .is_ok()
        );
        assert!(
            store
                .inner
                .head(&Path::from("table/metadata/orphan.metadata.json"))
                .await
                .is_ok()
        );

        // dry_run = false deletes only the old orphan files and preserves everything live/recent.
        let deleted = execute(
            &ctx,
            &table,
            &url,
            &orphan_invocation(cutoff_us, false),
            None,
        )
        .await
        .expect("delete orphans");
        assert_eq!(
            orphan_paths(&deleted),
            vec![
                "s3://bucket/table/data/orphan.parquet",
                "s3://bucket/table/metadata/orphan.metadata.json",
                "s3://bucket/table/metadata/v9.metadata.json",
            ]
        );
        assert!(
            store
                .inner
                .head(&Path::from("table/data/orphan.parquet"))
                .await
                .is_err()
        );
        assert!(
            store
                .inner
                .head(&Path::from("table/metadata/orphan.metadata.json"))
                .await
                .is_err()
        );
        assert!(
            store
                .inner
                .head(&Path::from("table/data/live.parquet"))
                .await
                .is_ok()
        );
        assert!(
            store
                .inner
                .head(&Path::from("table/data/recent-orphan.parquet"))
                .await
                .is_ok()
        );
        assert!(
            store
                .inner
                .head(&Path::from("table/metadata/m1.avro"))
                .await
                .is_ok()
        );
        assert!(
            store
                .inner
                .head(&Path::from("table/metadata/list-1.avro"))
                .await
                .is_ok()
        );
        assert!(
            store
                .inner
                .head(&Path::from("table/metadata/00000-prev.metadata.json"))
                .await
                .is_ok()
        );
        assert!(
            store
                .inner
                .head(&Path::from("table/metadata/00001-curr.metadata.json"))
                .await
                .is_ok()
        );
    }

    #[tokio::test]
    async fn remove_orphan_files_aborts_on_concurrent_pointer_update() {
        let (store, ctx, table, url, cutoff_us) = setup_pointer_orphan_fixture(
            S3_TABLE,
            S3_TABLE,
            S3_TABLE,
            "table_type",
            Some("s3://bucket/table/metadata/00002-concurrent.metadata.json".into()),
        )
        .await;
        let error = execute(
            &ctx,
            &table,
            &url,
            &orphan_invocation(cutoff_us, false),
            None,
        )
        .await
        .expect_err("concurrent pointer update must abort orphan deletion");
        assert!(
            error
                .to_string()
                .contains("Iceberg metadata changed during orphan file scan"),
            "{error}"
        );
        // Nothing deleted on concurrent modification.
        assert!(
            store
                .inner
                .head(&Path::from("table/data/orphan.parquet"))
                .await
                .is_ok()
        );
        assert!(
            store
                .inner
                .head(&Path::from("table/metadata/orphan.metadata.json"))
                .await
                .is_ok()
        );
    }

    #[tokio::test]
    async fn remove_orphan_files_rejects_classification_only_registration() {
        let (store, ctx, table, url, cutoff_us) =
            setup_pointer_orphan_fixture(S3_TABLE, S3_TABLE, S3_TABLE, "classification", None)
                .await;
        let error = execute(
            &ctx,
            &table,
            &url,
            &orphan_invocation(cutoff_us, false),
            None,
        )
        .await
        .expect_err("classification-only registration must be rejected");
        assert!(
            error
                .to_string()
                .contains("Iceberg garbage collection supports only"),
            "{error}"
        );
        assert!(
            store
                .inner
                .head(&Path::from("table/data/orphan.parquet"))
                .await
                .is_ok()
        );
    }
}
