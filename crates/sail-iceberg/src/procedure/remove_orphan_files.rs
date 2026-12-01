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
    MAX_DELETE_CONCURRENCY, MAX_PATHS, checked_metadata_path, checked_path, gc_enabled,
    referenced_table_paths,
};
use super::table::ProcedureTable;
use crate::catalog_support::commit::IcebergCatalogCommitCoordinator;
use crate::io::StoreContext;
use crate::lake_source::metadata_location_from_properties;
use crate::spec::TableMetadata;
use crate::table::metadata_loader::load_registered_metadata;

// [CREDIT]: https://github.com/apache/iceberg/blob/212aa894e919ff9fdf89160da4aadcbe6858ac01/spark/v4.1/spark/src/main/java/org/apache/iceberg/spark/actions/DeleteOrphanFilesSparkAction.java#L94-L112
const STREAM_RESULT_SAMPLE_SIZE: usize = 20_000;
const DAY_MS: i64 = 24 * 60 * 60 * 1000;

pub(super) fn project_file_list(input: LogicalPlan) -> Result<LogicalPlan> {
    let schema = input.schema();
    let path = schema.field_with_unqualified_name("file_path")?;
    let modified = schema.field_with_unqualified_name("last_modified")?;
    if !matches!(
        path.data_type(),
        DataType::Utf8 | DataType::Utf8View | DataType::LargeUtf8
    ) || !matches!(modified.data_type(), DataType::Timestamp(_, _))
    {
        return plan_err!("file_list_view requires a string file_path and timestamp last_modified");
    }
    LogicalPlanBuilder::from(input)
        .project([
            cast(col("file_path"), DataType::Utf8).alias("file_path"),
            cast(
                col("last_modified"),
                DataType::Timestamp(TimeUnit::Microsecond, None),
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
                for name in names.split(',') {
                    out.insert(
                        name.trim().to_ascii_lowercase(),
                        target.to_ascii_lowercase(),
                    );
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

    fn matches(&self, table: &Url, raw: &str, location: &Url) -> bool {
        fn equivalent(map: &BTreeMap<String, String>, left: &str, right: &str) -> bool {
            let left = left.to_ascii_lowercase();
            let right = right.to_ascii_lowercase();
            map.get(&left).unwrap_or(&left) == map.get(&right).unwrap_or(&right)
        }
        // URL canonicalization drops localhost from file URIs. Iceberg compares the
        // authority in the original spelling, including explicit equivalence mappings.
        let authority = raw
            .split_once("://")
            .map(|(_, tail)| tail.split('/').next().unwrap_or(""))
            .unwrap_or("");
        equivalent(&self.schemes, location.scheme(), table.scheme())
            && (authority.is_empty() || equivalent(&self.authorities, authority, table.authority()))
    }
}

struct Candidate {
    path: Path,
    location: String,
    listed: Option<ObjectMeta>,
}

fn listing_path(store: &StoreContext, url: &Url, raw: &str) -> Result<Path> {
    if url.scheme() == "file" && std::path::Path::new(raw).is_absolute() {
        return Ok(Path::from_absolute_path(raw)?);
    }
    checked_path(store, url, raw)
}

async fn view_candidates(
    mut input: SendableRecordBatchStream,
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
            match crate::utils::parse_absolute_url(raw) {
                Some(location)
                    if location.scheme() != url.scheme()
                        || location.authority() != url.authority() =>
                {
                    continue;
                }
                None if url.scheme() != "file" || !std::path::Path::new(raw).is_absolute() => {
                    continue;
                }
                _ => {}
            }
            let path = listing_path(store, url, raw)?;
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
    location: Option<String>,
    path: Path,
}

impl MetadataPointer {
    async fn read(&self, ctx: &TaskContext, store: &StoreContext) -> Result<Vec<u8>> {
        load_registered_metadata(
            &ctx.runtime_env(),
            &store.base,
            self.location.as_deref(),
            self.path.as_ref(),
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
        || fresh.status.location.as_deref() != Some(&table.table_location)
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
            location: None,
            path: Path::parse(path)?,
        })
    } else {
        let pointer = metadata_location_from_properties(&fresh.status.display_properties)
            .ok_or_else(|| {
                DataFusionError::Plan("Missing authoritative Iceberg metadata pointer".into())
            })?;
        let path = checked_metadata_path(store, url, &pointer)?;
        Ok(MetadataPointer {
            location: Some(pointer),
            path,
        })
    }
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
    let root = directory.canonicalize()?;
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
    for object in candidates {
        let path = fs.path_to_filesystem(&object.path)?;
        let relative = path
            .strip_prefix(&directory)
            .map_err(|e| DataFusionError::External(Box::new(e)))?;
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
    let stream_results = optional_bool(invocation, "stream_results")?.unwrap_or(false);
    let store = StoreContext::new(ctx.runtime_env().object_store_registry.get_store(url)?, url)?;
    let prefix = match optional_string(invocation, "location")? {
        Some(location) => listing_path(&store, url, &location)?,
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
    if checked_path(&store, url, &metadata.location)? != store.prefix_path
        || table
            .lakehouse_table()
            .and_then(|t| t.table_identity.table_id.as_ref())
            .is_some_and(|id| metadata.table_uuid.map(|uuid| uuid.to_string()).as_ref() != Some(id))
    {
        return plan_err!("Iceberg metadata does not match the bound table identity");
    }

    let (mut reachable, mut conflicts) =
        referenced_table_paths(&store, url, &metadata, |raw, location| {
            prefixes.matches(url, raw, location)
        })
        .await?;
    reachable.insert(
        store
            .prefix_path
            .clone()
            .join("metadata")
            .join("version-hint.text"),
    );
    if pointer.location.is_none() {
        reachable.insert(pointer.path.clone());
    }
    for raw in pointer.location.iter().chain(
        metadata
            .metadata_log
            .iter()
            .map(|entry| &entry.metadata_file),
    ) {
        let location = crate::utils::parse_absolute_url(raw);
        let path = checked_path(&store, location.as_ref().unwrap_or(url), raw)?;
        if location
            .as_ref()
            .is_none_or(|location| prefixes.matches(url, raw, location))
        {
            reachable.insert(path);
        } else {
            conflicts.insert(path);
        }
        if reachable.len() + conflicts.len() > MAX_PATHS {
            return plan_err!("Orphan file inventory exceeds {MAX_PATHS} physical paths");
        }
    }
    let mut candidates = match input {
        Some(input) => view_candidates(input, url, &store, &prefix, cutoff).await?,
        None => listed_candidates(url, &store, &metadata, &prefix, &reachable, cutoff).await?,
    };
    candidates.retain(|c| !reachable.contains(&c.path));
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
    let base = &store.base;
    let mut results = stream::iter(candidates)
        .map(|object| async move {
            if !dry_run {
                // An upload may have replaced a listed object while the inventory was built.
                if let Some(listed) = &object.listed {
                    match base.head(&object.path).await {
                        Ok(current) if &current != listed => return Ok(None),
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
        .buffer_unordered((concurrency as usize).min(MAX_DELETE_CONCURRENCY))
        .try_filter_map(futures::future::ok);
    let mut paths = vec![];
    while let Some(path) = results.try_next().await? {
        if !stream_results || paths.len() < STREAM_RESULT_SAMPLE_SIZE {
            paths.push(path);
        }
    }
    Ok(RecordBatch::try_new(
        invocation.procedure.schema(),
        vec![Arc::new(StringArray::from(paths))],
    )?)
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
            let authority = if url.scheme() == "file" && url.host_str().is_none() {
                "file:"
            } else {
                &url[..url::Position::BeforePath]
            };
            candidates.push(Candidate {
                path: object.location.clone(),
                location: format!("{authority}/{}", object.location),
                listed: Some(object),
            });
        }
    }
    Ok(candidates)
}
