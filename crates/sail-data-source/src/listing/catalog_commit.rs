// SPDX-License-Identifier: Apache-2.0

use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::Arc;

use datafusion::datasource::file_format::file_compression_type::FileCompressionType;
use datafusion::datasource::listing::ListingTableUrl;
use datafusion::execution::TaskContext;
use datafusion::execution::object_store::ObjectStoreUrl;
use datafusion_common::parsers::CompressionTypeVariant;
use datafusion_common::{
    DataFusionError, GetExt, Result, exec_datafusion_err, exec_err, internal_err,
};
use futures::{StreamExt, TryStreamExt, stream};
use object_store::buffered::BufWriter;
use object_store::path::Path;
use object_store::{ObjectStore, ObjectStoreExt};
use regex::Regex;
use sail_cache::scope::ListingCacheInvalidation;
use sail_catalog::error::CatalogError;
use sail_catalog::manager::CatalogManager;
use sail_catalog::provider::{CreateFilePartitionOptions, CreateTableOptions};
use sail_common::utils::hive_partition::escape_path_name;
use sail_common_datafusion::catalog::TableKind;
use sail_common_datafusion::datasource::CatalogFileCommit;
use sail_common_datafusion::error::CommitStateUnknownError;
use sail_common_datafusion::extension::SessionExtensionAccessor;
use tokio::io::AsyncWriteExt;
use url::{Position, Url};
use uuid::Uuid;

use crate::listing::commit::FileWriteOverwriteMode;
use crate::listing::partition_write::append_partition_directory;
use crate::listing::staging::{is_staged_name, staged_file_path};
use crate::listing::utils::{
    has_hidden_path_component, is_metadata_file, matches_path_glob_filter,
};
use crate::url::PathGlobFilter;

/// Chunk size used when streaming an object between two different object stores.
const CROSS_STORE_COPY_CHUNK_BYTES: usize = 8 * 1024 * 1024;

/// Maximum concurrent multipart uploads for a single cross-store object transfer.
const CROSS_STORE_COPY_CONCURRENCY: usize = 2;

/// Outcome of publishing a staged object to its destination location.
#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub(crate) enum PublishMoveOutcome {
    /// The object was atomically renamed on the same store (source no longer exists).
    Renamed,
    /// The object was copied or streamed to the destination (source still exists).
    Copied,
}

#[derive(Debug, Clone)]
pub(crate) struct DeferredTable {
    options: CreateTableOptions,
    existed: bool,
}

/// The resolved file destinations, pre-resolved object stores, cleanup targets,
/// and catalog metadata mutations computed before publishing or deleting any objects.
#[derive(Debug, Clone)]
pub(crate) struct PreparedCatalogCommit {
    /// Final `(store_url, object_path)` for each staged file, aligned 1-to-1 with input `rel_files`.
    pub destinations: Vec<(ObjectStoreUrl, Path)>,
    /// Pre-resolved object stores for every destination and cleanup target.
    pub stores: BTreeMap<ObjectStoreUrl, Arc<dyn ObjectStore>>,
    /// Existing objects to delete after all new files are published and catalog updates succeed.
    pub old_files: BTreeMap<ObjectStoreUrl, Vec<Path>>,
    /// Whether `table_path/_SUCCESS` existed prior to a full overwrite.
    pub has_success_file: bool,
    /// Hive-style table creation or replacement after publishing and before deleting old files.
    pub replace_table: Option<DeferredTable>,
    /// New partitions to register in the catalog.
    pub to_create: Vec<CreateFilePartitionOptions>,
    /// Existing partitions to drop from the catalog.
    pub to_drop: Vec<Vec<String>>,
    pub catalog_table: Vec<String>,
}

impl PreparedCatalogCommit {
    /// Empty partition directories left by a failed create block managed-location reuse.
    pub(crate) async fn cleanup_rolled_back_partitions(
        &self,
        table_store_url: &ObjectStoreUrl,
        table_path: &Path,
    ) {
        if table_store_url.as_str() == "file:///"
            && let Some(table) = &self.replace_table
            && !table.existed
            && !table.options.is_external
            && !table.options.partition_by.is_empty()
        {
            remove_empty_local_dirs_for_paths(
                &self.destinations,
                table_store_url,
                table_path,
                false,
            )
            .await;
        }
    }
}

pub(crate) fn catalog_commit_cache_invalidation(
    context: &TaskContext,
    table_store_url: &ObjectStoreUrl,
    table_path: &Path,
    prepared: &PreparedCatalogCommit,
) -> Option<ListingCacheInvalidation> {
    let mut targets = Vec::with_capacity(
        1 + prepared.destinations.len() + prepared.old_files.values().map(Vec::len).sum::<usize>(),
    );
    targets.push((table_store_url.clone(), table_path.clone()));
    targets.extend(prepared.destinations.iter().cloned());
    for (store_url, paths) in &prepared.old_files {
        for path in paths {
            targets.push((store_url.clone(), path.clone()));
        }
    }
    ListingCacheInvalidation::from_targets(context, targets)
}

pub(crate) fn canonical_compression_name(compression: CompressionTypeVariant) -> String {
    match compression {
        CompressionTypeVariant::UNCOMPRESSED => "UNCOMPRESSED".to_string(),
        other => other.to_string(),
    }
}

pub(crate) fn normalize_compression_option(value: &str) -> String {
    let trimmed = value.trim();
    match trimmed.to_ascii_lowercase().as_str() {
        "" | "none" | "uncompressed" => "UNCOMPRESSED".to_string(),
        "gz" | "gzip" => "GZIP".to_string(),
        "bz2" | "bzip2" => "BZIP2".to_string(),
        "zst" | "zstd" => "ZSTD".to_string(),
        "xz" => "XZ".to_string(),
        _ => trimmed.to_ascii_uppercase(),
    }
}

pub(crate) fn resolve_write_compression<E>(
    parsed: std::result::Result<CompressionTypeVariant, E>,
    raw: &str,
) -> String {
    parsed
        .map(canonical_compression_name)
        .unwrap_or_else(|_| normalize_compression_option(raw))
}

pub(crate) fn is_staged_object(location: &Path) -> bool {
    location.filename().is_some_and(is_staged_name)
        || location
            .parts()
            .any(|part| part.as_ref().starts_with("._sail_staging_"))
}

pub(crate) fn is_commit_state_unknown(error: &DataFusionError) -> bool {
    match error {
        DataFusionError::External(e) => e.is::<CommitStateUnknownError>(),
        DataFusionError::Context(_, inner) => is_commit_state_unknown(inner),
        DataFusionError::Shared(inner) => is_commit_state_unknown(inner),
        _ => false,
    }
}

pub(crate) fn has_distinct_vended_routing_store(
    context: &TaskContext,
    existing_url: &ObjectStoreUrl,
    target_url: &ObjectStoreUrl,
) -> bool {
    sail_common_datafusion::catalog::canonical_storage_key(existing_url.as_ref())
        != sail_common_datafusion::catalog::canonical_storage_key(target_url.as_ref())
        && context
            .session_config()
            .get_extension::<sail_object_store::VendedObjectStores>()
            .is_some_and(|v| v.has_routing_store(target_url.as_ref()))
}

fn lookup_or_open_store(
    stores: &BTreeMap<ObjectStoreUrl, Arc<dyn ObjectStore>>,
    context: &TaskContext,
    store_url: &ObjectStoreUrl,
) -> Result<Arc<dyn ObjectStore>> {
    if let Some(store) = stores.get(store_url) {
        return Ok(Arc::clone(store));
    }
    if let Some((_, existing)) = stores.iter().find(|(registered_url, _)| {
        same_physical_store(registered_url, store_url)
            && !has_distinct_vended_routing_store(context, registered_url, store_url)
    }) {
        return Ok(Arc::clone(existing));
    }
    context.runtime_env().object_store(store_url)
}

fn ensure_store(
    context: &TaskContext,
    stores: &mut BTreeMap<ObjectStoreUrl, Arc<dyn ObjectStore>>,
    store_url: &ObjectStoreUrl,
) -> Result<Arc<dyn ObjectStore>> {
    if let Some(store) = stores.get(store_url) {
        return Ok(Arc::clone(store));
    }
    let store = lookup_or_open_store(stores, context, store_url)?;
    stores.insert(store_url.clone(), Arc::clone(&store));
    Ok(store)
}

/// Canonical `(scheme, authority)` identity for comparing whether two object store URLs
/// target the same physical bucket/container (for example `s3://bucket` and `s3n://BUCKET`).
pub(crate) fn canonical_store_identity(url: &ObjectStoreUrl) -> (String, String) {
    let parsed: &Url = url.as_ref();
    let scheme = parsed.scheme().to_ascii_lowercase();
    if scheme == "memory" {
        return (scheme, parsed.authority().to_string());
    }
    let canonical_scheme = match scheme.as_str() {
        "s3" | "s3a" | "s3n" => "s3".to_string(),
        "gs" | "gcs" => "gs".to_string(),
        "azure" | "adl" if parsed.username().is_empty() => "az".to_string(),
        "abfs" | "abfss" | "wasb" | "wasbs" => "az".to_string(),
        _ => scheme,
    };
    let mut authority = parsed.authority().to_ascii_lowercase();
    // The Azure builder maps both public blob and DFS hostnames to the same account.
    // Fabric private links keep their explicit endpoint.
    if (canonical_scheme == "https" || (canonical_scheme == "az" && !parsed.username().is_empty()))
        && let Some(lower_host) = parsed.host_str().map(str::to_ascii_lowercase)
        && let Some((account, domain)) = lower_host.split_once('.')
        && let Some(service) = domain.strip_prefix("dfs.")
        && matches!(service, "core.windows.net" | "fabric.microsoft.com")
    {
        let host = format!("{account}.blob.{service}");
        let mut url = parsed.clone();
        if url.set_host(Some(&host)).is_ok() {
            authority = url.authority().to_ascii_lowercase();
        }
    }
    (canonical_scheme, authority)
}

/// Returns whether two object store URLs refer to the same physical store/bucket.
pub(crate) fn same_physical_store(a: &ObjectStoreUrl, b: &ObjectStoreUrl) -> bool {
    a == b || canonical_store_identity(a) == canonical_store_identity(b)
}

/// Compare catalog write destinations using the store and directory prefix used by the writer.
pub fn same_catalog_write_location(left: &str, right: &str) -> Result<bool> {
    let directory = |path: &str| {
        ListingTableUrl::try_new(crate::resolve_catalog_writer_url(path.to_string())?, None)
    };
    let left = directory(left)?;
    let right = directory(right)?;
    if !same_physical_store(&left.object_store(), &right.object_store())
        || left.get_url().query() != right.get_url().query()
        || left.get_url().fragment() != right.get_url().fragment()
    {
        return Ok(false);
    }
    if left.prefix() == right.prefix() {
        return Ok(true);
    }
    Ok(left.scheme() == "file"
        && crate::canonical_local_path(left.get_url())?
            == crate::canonical_local_path(right.get_url())?)
}

/// Returns the effective `(store, store_url)` to use when publishing/probing `dest_store_url`,
/// normalizing alias URLs (such as `s3a://` vs `s3://`) onto `table_store` when they target
/// the same physical store.
pub(crate) fn resolve_effective_store(
    table_store: &Arc<dyn ObjectStore>,
    table_store_url: &ObjectStoreUrl,
    stores: &BTreeMap<ObjectStoreUrl, Arc<dyn ObjectStore>>,
    context: &TaskContext,
    dest_store_url: ObjectStoreUrl,
) -> Result<(Arc<dyn ObjectStore>, ObjectStoreUrl)> {
    if same_physical_store(table_store_url, &dest_store_url)
        && !has_distinct_vended_routing_store(context, table_store_url, &dest_store_url)
    {
        return Ok((Arc::clone(table_store), table_store_url.clone()));
    }
    let store = lookup_or_open_store(stores, context, &dest_store_url)?;
    Ok((store, dest_store_url))
}

/// Probes every destination whose publish outcome is uncertain, adding confirmed objects
/// to `published` (skipping any already recorded) and returning the first probe error.
pub(crate) async fn probe_uncertain_destinations(
    uncertain_dests: Vec<(Arc<dyn ObjectStore>, ObjectStoreUrl, Path)>,
    published: &mut BTreeMap<ObjectStoreUrl, Vec<Path>>,
) -> Option<DataFusionError> {
    let mut probe_error: Option<DataFusionError> = None;
    for (dest_store, dest_store_url, dest_path) in uncertain_dests {
        if published
            .get(&dest_store_url)
            .is_some_and(|paths| paths.contains(&dest_path))
        {
            continue;
        }
        match probe_destination_exists(&dest_store, &dest_path).await {
            Ok(true) => {
                published.entry(dest_store_url).or_default().push(dest_path);
            }
            Ok(false) => {}
            Err(err) => {
                if probe_error.is_none() {
                    probe_error = Some(err);
                }
            }
        }
    }
    probe_error
}

async fn list_table_root_old_files(
    table_store: &Arc<dyn ObjectStore>,
    table_store_url: &ObjectStoreUrl,
    table_path: &Path,
    overwrite: &FileWriteOverwriteMode,
    own_paths: &HashSet<Path>,
    success_file: Option<&Path>,
) -> Result<(BTreeMap<ObjectStoreUrl, Vec<Path>>, bool)> {
    let mut old_files = BTreeMap::new();
    let mut has_success_file = false;
    if overwrite.is_overwrite() {
        let mut objects = table_store.list(Some(table_path));
        let mut table_old = Vec::new();
        while let Some(object) = objects.try_next().await? {
            if success_file == Some(&object.location) {
                has_success_file = true;
            } else if !is_staged_object(&object.location) && !own_paths.contains(&object.location) {
                table_old.push(object.location);
            }
        }
        if !table_old.is_empty() {
            old_files.insert(table_store_url.clone(), table_old);
        }
    }
    Ok((old_files, has_success_file))
}

/// Resolves registered partition destinations, validates existing partition formats,
/// options, locations, and ownership, resolves all target object stores, and computes
/// overwrite cleanup targets before any files are published or deleted.
pub(crate) async fn prepare_catalog_commit(
    context: &TaskContext,
    config: &CatalogFileCommit,
    table_store_url: &ObjectStoreUrl,
    table_path: &Path,
    overwrite: &FileWriteOverwriteMode,
    rel_files: &[String],
    success_file_name: Option<&str>,
    is_multipart_publisher: bool,
) -> Result<PreparedCatalogCommit> {
    let parsed_table_url = Url::parse(&config.table_url)
        .map_err(|e| exec_datafusion_err!("invalid table URL {}: {e}", config.table_url))?;
    let table_origin = &parsed_table_url[..Position::BeforePath];
    let table_store_id = canonical_store_identity(table_store_url);
    let path_glob_filter = config
        .path_glob_filter
        .as_deref()
        .map(PathGlobFilter::parse)
        .transpose()?
        .map(Arc::new);
    let success_file = success_file_name.map(|name| table_path.clone().join(name));
    let mut stores: BTreeMap<ObjectStoreUrl, Arc<dyn ObjectStore>> = BTreeMap::new();
    let table_store = ensure_store(context, &mut stores, table_store_url)?;
    let expected_partition_options = if config.write_format.eq_ignore_ascii_case("csv") {
        config.write_options.clone()
    } else {
        vec![]
    };

    if let Some(replace_json) = &config.replace_table_json {
        if !config.table_options.is_empty() {
            validate_format_partition_options(
                &config.write_format,
                &[],
                &config.table_options,
                &config.write_options,
            )?;
        }
        let create_options: CreateTableOptions = serde_json::from_str(replace_json)
            .map_err(|e| exec_datafusion_err!("invalid table creation options: {e}"))?;
        let mut destinations = Vec::with_capacity(rel_files.len());
        let mut own_paths: HashSet<Path> = HashSet::with_capacity(rel_files.len());
        let mut written_partitions: BTreeMap<Vec<String>, String> = BTreeMap::new();
        for rel_file in rel_files {
            let dst = join_raw_path(table_path, rel_file)?;
            own_paths.insert(dst.clone());
            destinations.push((table_store_url.clone(), dst));
            if !config.partition_columns.is_empty() {
                let partition_path = rel_file.rsplit_once('/').map_or("", |(dir, _)| dir);
                let values = parse_partition_values(partition_path, &config.partition_columns)?;
                if let std::collections::btree_map::Entry::Vacant(entry) =
                    written_partitions.entry(values)
                {
                    let dir_path = join_raw_path(table_path, partition_path)?;
                    entry.insert(format_hadoop_location(table_origin, &dir_path));
                }
            }
        }
        let (old_files, has_success_file) = list_table_root_old_files(
            &table_store,
            table_store_url,
            table_path,
            overwrite,
            &own_paths,
            success_file.as_ref(),
        )
        .await?;
        let to_create = written_partitions
            .into_iter()
            .map(|(values, location)| CreateFilePartitionOptions {
                values,
                location: Some(location),
                expected_options: expected_partition_options.clone(),
            })
            .collect();
        return Ok(PreparedCatalogCommit {
            destinations,
            stores,
            old_files,
            has_success_file,
            replace_table: Some(DeferredTable {
                options: create_options,
                existed: config.is_existing_table,
            }),
            to_create,
            to_drop: vec![],
            catalog_table: config.catalog_table.clone(),
        });
    }

    if config.partition_columns.is_empty() {
        if !config.table_options.is_empty() {
            validate_format_partition_options(
                &config.write_format,
                &[],
                &config.table_options,
                &config.write_options,
            )?;
        }
        if !rel_files.is_empty()
            && matches!(overwrite, FileWriteOverwriteMode::None)
            && !pins_read_compression(&config.write_format, &config.table_options)
            && let Some(writer_compression) =
                find_compression_option(&config.write_format, &config.write_options)
        {
            let table_listing_url = ListingTableUrl::try_new(parsed_table_url.clone(), None)?;
            let ignore_subdirectory = context
                .session_config()
                .options()
                .execution
                .listing_table_ignore_subdirectory;
            if let Some(existing_compression) = infer_unpartitioned_compression(
                &table_store,
                &table_listing_url,
                table_path,
                &config.write_format,
                path_glob_filter.as_deref(),
                ignore_subdirectory,
            )
            .await?
            {
                let expected = canonical_compression_name(existing_compression);
                let actual = normalize_compression_option(writer_compression);
                if expected != actual {
                    return exec_err!(
                        "cannot write {} data into table with incompatible option 'compression' \
                        (table expects '{expected}', writer uses '{actual}')",
                        config.write_format
                    );
                }
            }
        }
        let mut destinations = Vec::with_capacity(rel_files.len());
        let mut own_paths: HashSet<Path> = HashSet::with_capacity(rel_files.len());
        for rel in rel_files {
            let dst = join_raw_path(table_path, rel)?;
            own_paths.insert(dst.clone());
            destinations.push((table_store_url.clone(), dst));
        }
        let (old_files, has_success_file) = list_table_root_old_files(
            &table_store,
            table_store_url,
            table_path,
            overwrite,
            &own_paths,
            success_file.as_ref(),
        )
        .await?;
        return Ok(PreparedCatalogCommit {
            destinations,
            stores,
            old_files,
            has_success_file,
            replace_table: None,
            to_create: vec![],
            to_drop: vec![],
            catalog_table: config.catalog_table.clone(),
        });
    }

    let mut file_partition_values: Vec<(Vec<String>, &str)> = Vec::with_capacity(rel_files.len());
    let mut written_partitions: BTreeMap<Vec<String>, (Path, String)> = BTreeMap::new();
    for rel_file in rel_files {
        let (partition_path, filename) = match rel_file.rsplit_once('/') {
            Some((dir, file)) => (dir, file),
            None => ("", rel_file.as_str()),
        };
        let values = parse_partition_values(partition_path, &config.partition_columns)?;
        if let std::collections::btree_map::Entry::Vacant(entry) =
            written_partitions.entry(values.clone())
        {
            let dir_path = join_raw_path(table_path, partition_path)?;
            let hadoop_location = format_hadoop_location(table_origin, &dir_path);
            entry.insert((dir_path, hadoop_location));
        }
        file_partition_values.push((values, filename));
    }

    // Preserve empty full-static writes (both Append and Overwrite) in catalog metadata,
    // matching Spark InsertIntoHadoopFsRelationCommand behavior.
    let is_full_static = config.static_partition.len() == config.partition_columns.len()
        && config.static_partition.iter().all(Option::is_some);
    if written_partitions.is_empty()
        && is_full_static
        && !matches!(overwrite, FileWriteOverwriteMode::Dynamic)
    {
        let values: Vec<String> = config
            .static_partition
            .iter()
            .filter_map(|value| value.clone())
            .collect();
        let dir_path = config.partition_columns.iter().zip(&values).try_fold(
            table_path.clone(),
            |acc, (col, val)| {
                let escaped = escape_path_name(val);
                append_partition_directory(acc, col, &escaped)
            },
        )?;
        let hadoop_location = format_hadoop_location(table_origin, &dir_path);
        written_partitions.insert(values, (dir_path, hadoop_location));
    }

    if written_partitions.is_empty()
        && !matches!(
            overwrite,
            FileWriteOverwriteMode::Full | FileWriteOverwriteMode::Static { .. }
        )
    {
        return Ok(PreparedCatalogCommit {
            destinations: vec![],
            stores,
            old_files: BTreeMap::new(),
            has_success_file: false,
            replace_table: None,
            to_create: vec![],
            to_drop: vec![],
            catalog_table: config.catalog_table.clone(),
        });
    }

    let manager = context.extension::<CatalogManager>()?;
    let all_filter = vec![None; config.partition_columns.len()];
    let existing_partitions = manager
        .list_file_partitions(&config.catalog_table, &all_filter)
        .await
        .map_err(|e| exec_datafusion_err!("{e}"))?
        .unwrap_or_default();
    // Spark identifies a catalog partition by its exact string spec, even for typed columns.
    let existing_by_values: HashMap<_, _> = existing_partitions
        .iter()
        .enumerate()
        .map(|(index, partition)| (partition.values.as_slice(), index))
        .collect();

    // Validate format, options, and locations before resolving stores or mutating storage.
    let mut resolved_written_dirs: BTreeMap<Vec<String>, (ObjectStoreUrl, Path)> = BTreeMap::new();
    let mut matched_existing_indices: HashSet<usize> = HashSet::new();
    let mut to_create = Vec::new();
    let mut to_drop = Vec::new();
    let mut to_drop_indices: HashSet<usize> = HashSet::new();
    let mut new_partition_compression_checks: Vec<(Path, Vec<String>)> = Vec::new();
    let replaces_written_partition = |values: &[String]| match overwrite {
        FileWriteOverwriteMode::None => false,
        FileWriteOverwriteMode::Static { .. } => {
            matches_static_filter(values, &config.static_partition)
        }
        FileWriteOverwriteMode::Dynamic | FileWriteOverwriteMode::Full => true,
    };
    let check_new_partition_compression = !rel_files.is_empty()
        && !pins_read_compression(&config.write_format, &config.table_options)
        && find_compression_option(&config.write_format, &config.write_options).is_some();
    for (values, (default_dir, default_hadoop_location)) in &written_partitions {
        let existing = existing_by_values.get(values.as_slice()).copied();
        // Spark only consults custom locations for catalog specs selected by the SQL
        // partition clause. A different writer time zone can emit a spec outside it.
        let mut destination_index = existing;
        if let Some(index) = existing
            && config.static_partition.iter().any(Option::is_some)
            && !matches_static_filter(values, &config.static_partition)
            && let Some(location) = &existing_partitions[index].location
        {
            let (store_url, dir) = parse_store_and_path(location)?;
            if !same_physical_store(&store_url, table_store_url)
                || canonicalize_store_path(&store_url, &dir)?
                    != canonicalize_store_path(table_store_url, default_dir)?
            {
                destination_index = None;
            }
        }
        match destination_index {
            None => {
                if !config.table_options.is_empty() {
                    validate_format_partition_options(
                        &config.write_format,
                        values,
                        &config.table_options,
                        &config.write_options,
                    )?;
                }
                if check_new_partition_compression && !replaces_written_partition(values) {
                    new_partition_compression_checks.push((default_dir.clone(), values.clone()));
                }
                resolved_written_dirs.insert(
                    values.clone(),
                    (table_store_url.clone(), default_dir.clone()),
                );
                if existing.is_none() {
                    to_create.push(CreateFilePartitionOptions {
                        values: values.clone(),
                        location: Some(default_hadoop_location.clone()),
                        expected_options: expected_partition_options.clone(),
                    });
                }
            }
            Some(index) => {
                let existing_partition = &existing_partitions[index];
                let existing_format = existing_partition.format.resolve(&config.write_format);
                if !existing_format.eq_ignore_ascii_case(&config.write_format) {
                    return exec_err!(
                        "cannot write {} data into existing partition {:?} with incompatible format '{}'",
                        config.write_format,
                        existing_partition.values,
                        existing_format
                    );
                }
                let effective_options = if existing_format.eq_ignore_ascii_case("csv") {
                    let opts = effective_csv_partition_options(
                        &config.table_options,
                        &existing_partition.read_options,
                    );
                    validate_format_partition_options(
                        &config.write_format,
                        &existing_partition.values,
                        &opts,
                        &config.write_options,
                    )?;
                    opts
                } else {
                    if !config.table_options.is_empty() {
                        validate_format_partition_options(
                            &config.write_format,
                            &existing_partition.values,
                            &config.table_options,
                            &config.write_options,
                        )?;
                    }
                    config.table_options.clone()
                };
                let Some(location) = &existing_partition.location else {
                    return exec_err!(
                        "cannot write into existing partition {:?} because its catalog storage location is missing",
                        existing_partition.values
                    );
                };
                let resolved_dir = parse_store_and_path(location)?;
                let dest_store = ensure_store(context, &mut stores, &resolved_dir.0)?;
                // On append, when table/partition metadata does not explicitly pin compression,
                // validate against the compression of existing files in the partition directory
                // so mixed compression types are never written into the same partition.
                if !rel_files.is_empty()
                    && !replaces_written_partition(values)
                    && !pins_read_compression(&config.write_format, &effective_options)
                    && let Some(writer_compression) =
                        find_compression_option(&config.write_format, &config.write_options)
                    && let Some(existing_compression) = infer_partition_compression(
                        &dest_store,
                        &resolved_dir.1,
                        &config.write_format,
                        &existing_partition.values,
                        path_glob_filter.as_deref(),
                    )
                    .await?
                {
                    let expected = canonical_compression_name(existing_compression);
                    let actual = normalize_compression_option(writer_compression);
                    if expected != actual {
                        return exec_err!(
                            "cannot write {} data into partition {:?} with incompatible option 'compression' \
                            (partition expects '{}', writer uses '{}')",
                            config.write_format,
                            existing_partition.values,
                            expected,
                            actual
                        );
                    }
                }
                matched_existing_indices.insert(index);
                resolved_written_dirs.insert(values.clone(), resolved_dir);
            }
        }
    }

    if !new_partition_compression_checks.is_empty()
        && let Some(writer_compression) =
            find_compression_option(&config.write_format, &config.write_options)
    {
        let actual = normalize_compression_option(writer_compression);
        let format = config.write_format.clone();
        let checks: Vec<_> = new_partition_compression_checks
            .into_iter()
            .map(|(dir_path, values)| {
                let store = Arc::clone(&table_store);
                let format = format.clone();
                let actual = actual.clone();
                let path_glob_filter = path_glob_filter.clone();
                async move {
                    if let Some(existing_compression) = infer_partition_compression(
                        &store,
                        &dir_path,
                        &format,
                        &values,
                        path_glob_filter.as_deref(),
                    )
                    .await?
                    {
                        let expected = canonical_compression_name(existing_compression);
                        if expected != actual {
                            return exec_err!(
                                "cannot write {format} data into partition {:?} with incompatible option 'compression' \
                                (partition expects '{expected}', writer uses '{actual}')",
                                values
                            );
                        }
                    }
                    Ok(())
                }
            })
            .collect();
        stream::iter(checks)
            .buffer_unordered(16)
            .try_collect::<Vec<()>>()
            .await?;
    }

    if matches!(
        overwrite,
        FileWriteOverwriteMode::Full | FileWriteOverwriteMode::Static { .. }
    ) {
        for (idx, existing_partition) in existing_partitions.iter().enumerate() {
            if matched_existing_indices.contains(&idx) {
                continue;
            }
            if matches_static_filter(&existing_partition.values, &config.static_partition) {
                to_drop.push(existing_partition.values.clone());
                to_drop_indices.insert(idx);
            }
        }
    }

    // When table metadata does not pin a compression codec, ensure writing files
    // with `writer_compression` will not leave untouched partitions in the same
    // scan group with a different codec, which would fail read-time compression
    // inference with mixed compression types.
    //
    // NOTE (out of scope): Persisting per-partition compression codecs in catalog
    // descriptors and grouping readers by per-partition codec (or supporting per-file
    // compression in listing scans) requires substantial reader and catalog changes.
    // Incompatible codec changes across shared scan groups are rejected here instead.
    let is_csv = config.write_format.eq_ignore_ascii_case("csv");
    let table_pins_compression = pins_read_compression(&config.write_format, &config.table_options);
    if !rel_files.is_empty()
        && (is_csv || !table_pins_compression)
        && let Some(writer_compression) =
            find_compression_option(&config.write_format, &config.write_options)
    {
        let actual = normalize_compression_option(writer_compression);
        let mut has_unpinned_new_partition = false;
        type WrittenPartitionGroup<'a> = ((String, String), &'a [(String, String)]);
        let mut unpinned_existing_written: Vec<WrittenPartitionGroup<'_>> = Vec::new();
        for values in written_partitions.keys() {
            match existing_by_values
                .get(values.as_slice())
                .filter(|idx| matched_existing_indices.contains(*idx))
                .map(|&idx| &existing_partitions[idx])
            {
                None => {
                    if !table_pins_compression {
                        has_unpinned_new_partition = true;
                    }
                }
                Some(existing_partition) => {
                    let effective_pins_compression = if is_csv {
                        let effective = effective_csv_partition_options(
                            &config.table_options,
                            &existing_partition.read_options,
                        );
                        pins_read_compression(&config.write_format, &effective)
                    } else {
                        table_pins_compression
                    };
                    if !effective_pins_compression
                        && let Some((dest_store_url, _)) = resolved_written_dirs.get(values)
                    {
                        unpinned_existing_written.push((
                            canonical_store_identity(dest_store_url),
                            existing_partition.read_options.as_slice(),
                        ));
                    }
                }
            }
        }

        if has_unpinned_new_partition || !unpinned_existing_written.is_empty() {
            let mut untouched_checks: Vec<(Arc<dyn ObjectStore>, Path, Vec<String>)> = Vec::new();
            for (idx, existing_partition) in existing_partitions.iter().enumerate() {
                if matched_existing_indices.contains(&idx) || to_drop_indices.contains(&idx) {
                    continue;
                }
                let existing_format = existing_partition.format.resolve(&config.write_format);
                if !existing_format.eq_ignore_ascii_case(&config.write_format) {
                    continue;
                }
                let untouched_pins_compression = if is_csv {
                    let effective = effective_csv_partition_options(
                        &config.table_options,
                        &existing_partition.read_options,
                    );
                    pins_read_compression(&config.write_format, &effective)
                } else {
                    table_pins_compression
                };
                if untouched_pins_compression {
                    continue;
                }
                let Some(location) = &existing_partition.location else {
                    continue;
                };
                let (store_url, dir_path) = parse_store_and_path(location)?;
                let store_id = canonical_store_identity(&store_url);
                // For newly created CSV partitions, we conservatively match untouched partitions
                // whose writer-compatible non-compression options match the write, since read-only
                // options (such as `multiLine`) are not carried in `CatalogFileCommit`.
                let shares_scan_group = if is_csv {
                    unpinned_existing_written.iter().any(|(ws, w_opts)| {
                        *ws == store_id && *w_opts == existing_partition.read_options.as_slice()
                    }) || (has_unpinned_new_partition
                        && store_id == table_store_id
                        && csv_options_compatible_ignoring_compression(
                            &config.table_options,
                            &existing_partition.read_options,
                            &config.write_options,
                        ))
                } else {
                    (has_unpinned_new_partition && store_id == table_store_id)
                        || unpinned_existing_written
                            .iter()
                            .any(|(ws, _)| *ws == store_id)
                };
                if !shares_scan_group {
                    continue;
                }
                let store = ensure_store(context, &mut stores, &store_url)?;
                untouched_checks.push((store, dir_path, existing_partition.values.clone()));
            }

            let format = config.write_format.clone();
            let checks: Vec<_> = untouched_checks
                .into_iter()
                .map(|(store, dir_path, values)| {
                    let format = format.clone();
                    let actual = actual.clone();
                    let path_glob_filter = path_glob_filter.clone();
                    async move {
                        validate_untouched_partition_compression(
                            &store,
                            &dir_path,
                            &format,
                            &values,
                            &actual,
                            path_glob_filter.as_deref(),
                        )
                        .await
                    }
                })
                .collect();
            stream::iter(checks)
                .buffer_unordered(16)
                .try_collect::<Vec<()>>()
                .await?;
        }
    }

    // Locations of existing partitions untouched by this write must not be overwritten,
    // shared, or nested inside/outside a written partition location.
    type StorePathTries = HashMap<(String, String), PathTrie<Vec<String>>>;
    let mut protected_dirs: StorePathTries = HashMap::new();
    for (idx, existing_partition) in existing_partitions.iter().enumerate() {
        if matched_existing_indices.contains(&idx) || to_drop_indices.contains(&idx) {
            continue;
        }
        let Some(location) = &existing_partition.location else {
            continue;
        };
        let (store_url, dir_path) = parse_store_and_path(location)?;
        let canonical_dir = canonicalize_store_path(&store_url, &dir_path)?;
        let store_id = canonical_store_identity(&store_url);
        protected_dirs
            .entry(store_id)
            .or_default()
            .insert(&canonical_dir, existing_partition.values.clone());
    }

    // Reject writes whose resolved destination directory equals or overlaps with an untouched
    // partition location or another partition written in the same commit.
    let mut claimed_destinations: StorePathTries = HashMap::new();
    for (values, (dest_store_url, dest_dir)) in &resolved_written_dirs {
        let canonical_dest_dir = canonicalize_store_path(dest_store_url, dest_dir)?;
        let store_id = canonical_store_identity(dest_store_url);
        if let Some(owner) = protected_dirs
            .get(&store_id)
            .and_then(|trie| trie.find_overlapping(&canonical_dest_dir))
        {
            return exec_err!(
                "cannot write partition {:?} to location '{}/{}' because it is already owned by partition {:?}",
                values,
                dest_store_url.as_str().trim_end_matches('/'),
                dest_dir,
                owner
            );
        }
        let claimed = claimed_destinations.entry(store_id).or_default();
        if let Some(other) = claimed.find_overlapping(&canonical_dest_dir) {
            return exec_err!(
                "cannot write partitions {:?} and {:?} to overlapping location '{}/{}'",
                other,
                values,
                dest_store_url.as_str().trim_end_matches('/'),
                dest_dir
            );
        }
        claimed.insert(&canonical_dest_dir, values.clone());
    }

    // On multipart object stores, relocating a partition to a custom location completes the
    // upload at the default table path before copying and deleting it. Reject relocation if
    // that temporary path falls inside a directory owned by another partition.
    if is_multipart_publisher {
        for (values, (default_dir, _)) in &written_partitions {
            let Some((dest_store_url, dest_dir)) = resolved_written_dirs.get(values) else {
                continue;
            };
            if same_physical_store(dest_store_url, table_store_url)
                && !has_distinct_vended_routing_store(context, table_store_url, dest_store_url)
                && dest_dir == default_dir
            {
                continue;
            }
            let canonical_default_dir = canonicalize_store_path(table_store_url, default_dir)?;
            if protected_dirs
                .get(&table_store_id)
                .is_some_and(|trie| trie.find_ancestor_or_eq(&canonical_default_dir).is_some())
            {
                return exec_err!(
                    "cannot relocate multipart upload for partition {:?} because its default path \
                    '{}/{}' falls inside another partition location",
                    values,
                    table_store_url.as_str().trim_end_matches('/'),
                    default_dir
                );
            }
            if let Some(other_values) = claimed_destinations
                .get(&table_store_id)
                .and_then(|trie| trie.find_ancestor_or_eq(&canonical_default_dir))
                && other_values != values
            {
                return exec_err!(
                    "cannot relocate multipart upload for partition {:?} because its default path \
                    '{}/{}' falls inside partition {:?} location",
                    values,
                    table_store_url.as_str().trim_end_matches('/'),
                    default_dir,
                    other_values
                );
            }
        }
    }

    let mut destinations = Vec::with_capacity(file_partition_values.len());
    let mut own_by_store: HashMap<(String, String), HashSet<Path>> = HashMap::new();
    for (values, filename) in file_partition_values {
        let Some((dest_store_url, dest_dir)) = resolved_written_dirs.get(&values) else {
            return internal_err!("missing resolved destination for partition {:?}", values);
        };
        let dest_path = join_raw_path(dest_dir, filename)?;
        let canonical_dest_path = canonicalize_store_path(dest_store_url, &dest_path)?;
        own_by_store
            .entry(canonical_store_identity(dest_store_url))
            .or_default()
            .insert(canonical_dest_path);
        destinations.push((dest_store_url.clone(), dest_path));
    }

    let mut old_files: BTreeMap<ObjectStoreUrl, Vec<Path>> = BTreeMap::new();
    let mut has_success_file = false;
    if overwrite.is_overwrite() {
        let canonical_table_path = canonicalize_store_path(table_store_url, table_path)?;
        let canonical_success_file =
            success_file_name.map(|name| canonical_table_path.clone().join(name));
        let mut dirs_to_clear: BTreeMap<((String, String), Path), ObjectStoreUrl> = BTreeMap::new();
        let mut insert_clear_dir = |store_url: ObjectStoreUrl, dir: Path| -> Result<()> {
            let canonical_dir = canonicalize_store_path(&store_url, &dir)?;
            let key = (canonical_store_identity(&store_url), canonical_dir);
            dirs_to_clear.entry(key).or_insert(store_url);
            Ok(())
        };
        match overwrite {
            FileWriteOverwriteMode::None => {}
            FileWriteOverwriteMode::Dynamic => {
                for (store_url, dir) in resolved_written_dirs.values() {
                    insert_clear_dir(store_url.clone(), dir.clone())?;
                }
                for &dropped_idx in &to_drop_indices {
                    if let Some(location) = &existing_partitions[dropped_idx].location {
                        let (store_url, dir) = parse_store_and_path(location)?;
                        insert_clear_dir(store_url, dir)?;
                    }
                }
            }
            FileWriteOverwriteMode::Static { prefix } => {
                for (values, (store_url, dir)) in &resolved_written_dirs {
                    if replaces_written_partition(values) {
                        insert_clear_dir(store_url.clone(), dir.clone())?;
                    }
                }
                for &dropped_idx in &to_drop_indices {
                    if let Some(location) = &existing_partitions[dropped_idx].location {
                        let (store_url, dir) = parse_store_and_path(location)?;
                        insert_clear_dir(store_url, dir)?;
                    }
                }
                // Clear the default static partition directory as well as any custom location
                // so stale files under the table root do not remain visible to path readers.
                // Untouched partitions owning the default path are still protected below.
                let static_target = if prefix.as_ref().is_empty() {
                    table_path.clone()
                } else {
                    join_raw_path(table_path, prefix.as_ref())?
                };
                insert_clear_dir(table_store_url.clone(), static_target)?;
            }
            FileWriteOverwriteMode::Full => {
                insert_clear_dir(table_store_url.clone(), table_path.clone())?;
                for (store_url, dir) in resolved_written_dirs.values() {
                    insert_clear_dir(store_url.clone(), dir.clone())?;
                }
                for &dropped_idx in &to_drop_indices {
                    if let Some(location) = &existing_partitions[dropped_idx].location {
                        let (store_url, dir) = parse_store_and_path(location)?;
                        insert_clear_dir(store_url, dir)?;
                    }
                }
            }
        }

        let mut seen_old: HashMap<(String, String), HashSet<Path>> = HashMap::new();
        for ((store_id, dir), store_url) in dirs_to_clear {
            let protected = protected_dirs.get(&store_id);
            if protected.is_some_and(|trie| trie.find_ancestor_or_eq(&dir).is_some()) {
                continue;
            }
            let store = ensure_store(context, &mut stores, &store_url)?;
            let own = own_by_store.get(&store_id);
            let seen = seen_old.entry(store_id.clone()).or_default();
            let is_table_root_full = matches!(overwrite, FileWriteOverwriteMode::Full)
                && same_physical_store(&store_url, table_store_url)
                && dir == canonical_table_path;

            let mut objects = store.list(Some(&dir));
            while let Some(object) = objects.try_next().await? {
                let canonical_location = canonicalize_store_path(&store_url, &object.location)?;
                if is_table_root_full
                    && canonical_success_file.as_ref() == Some(&canonical_location)
                {
                    has_success_file = true;
                    continue;
                }
                if is_staged_object(&object.location) {
                    continue;
                }
                if own.is_some_and(|set| set.contains(&canonical_location)) {
                    continue;
                }
                if protected
                    .is_some_and(|trie| trie.find_ancestor_or_eq(&canonical_location).is_some())
                {
                    continue;
                }
                if seen.insert(canonical_location) {
                    old_files
                        .entry(store_url.clone())
                        .or_default()
                        .push(object.location);
                }
            }
        }
    }

    Ok(PreparedCatalogCommit {
        destinations,
        stores,
        old_files,
        has_success_file,
        replace_table: None,
        to_create,
        to_drop,
        catalog_table: config.catalog_table.clone(),
    })
}

pub(crate) async fn execute_catalog_table_replace(
    context: &TaskContext,
    prepared: &mut PreparedCatalogCommit,
) -> Result<()> {
    if let Some(DeferredTable { options, .. }) = &mut prepared.replace_table {
        let manager = context.extension::<CatalogManager>()?;
        let status = manager
            .create_table(&prepared.catalog_table, options.clone())
            .await
            .map_err(|e| match e {
                CatalogError::CommitStateUnknown(err) => DataFusionError::External(Box::new(err)),
                other => exec_datafusion_err!("{other}"),
            })?;
        // A replacement can retain the prior table's ownership. Use the committed
        // type for the partition check while keeping the planned schema and options.
        if options.mode.is_replace()
            && let TableKind::Table { is_external, .. } = status.kind
        {
            options.is_external = is_external;
        }
    }
    Ok(())
}

pub(crate) async fn finalize_catalog_partitions(
    context: &TaskContext,
    prepared: &PreparedCatalogCommit,
) -> Result<()> {
    if prepared.to_create.is_empty() && prepared.to_drop.is_empty() {
        return Ok(());
    }
    let manager = context.extension::<CatalogManager>()?;
    if !prepared.to_create.is_empty() {
        manager
            .create_file_partitions(
                &prepared.catalog_table,
                prepared.to_create.clone(),
                true,
                prepared
                    .replace_table
                    .as_ref()
                    .map(|table| table.options.clone()),
            )
            .await
            .map_err(|e| exec_datafusion_err!("{e}"))?;
    }
    if !prepared.to_drop.is_empty() {
        manager
            .drop_file_partitions(&prepared.catalog_table, prepared.to_drop.clone(), true)
            .await
            .map_err(|e| exec_datafusion_err!("{e}"))?;
    }
    Ok(())
}

pub(crate) fn has_io_error_kind(e: &object_store::Error, kind: std::io::ErrorKind) -> bool {
    let mut source: Option<&(dyn std::error::Error + 'static)> = Some(e);
    while let Some(err) = source {
        if let Some(io) = err.downcast_ref::<std::io::Error>()
            && io.kind() == kind
        {
            return true;
        }
        source = err.source();
    }
    false
}

pub(crate) fn is_not_found_or_not_dir_error(e: &object_store::Error) -> bool {
    matches!(e, object_store::Error::NotFound { .. })
        || has_io_error_kind(e, std::io::ErrorKind::NotADirectory)
}

pub(crate) async fn delete_objects_by_store(
    stores: &BTreeMap<ObjectStoreUrl, Arc<dyn ObjectStore>>,
    context: &TaskContext,
    objects: &BTreeMap<ObjectStoreUrl, Vec<Path>>,
) -> Result<()> {
    let mut first_error: Option<DataFusionError> = None;
    for (store_url, paths) in objects {
        if paths.is_empty() {
            continue;
        }
        let store = match lookup_or_open_store(stores, context, store_url) {
            Ok(store) => store,
            Err(err) => {
                if first_error.is_none() {
                    first_error = Some(err);
                }
                continue;
            }
        };
        if let Err(err) = delete_store_paths(&store, paths.clone()).await
            && first_error.is_none()
        {
            first_error = Some(err);
        }
    }
    match first_error {
        Some(err) => Err(err),
        None => Ok(()),
    }
}

pub(crate) async fn delete_store_paths(
    store: &Arc<dyn ObjectStore>,
    paths: Vec<Path>,
) -> Result<()> {
    if paths.is_empty() {
        return Ok(());
    }
    let delete_stream = stream::iter(paths.into_iter().map(Ok));
    let mut results = store.delete_stream(Box::pin(delete_stream));
    let mut first_error: Option<DataFusionError> = None;
    while let Some(result) = results.next().await {
        if let Err(err) = result
            && !is_not_found_or_not_dir_error(&err)
            && first_error.is_none()
        {
            first_error = Some(err.into());
        }
    }
    match first_error {
        Some(err) => Err(err),
        None => Ok(()),
    }
}

/// Moves aside any existing object in `old_files` on rename-based stores whose path
/// is a parent directory of any destination path, replacing its entry in `old_files`
/// with the hidden aside path so post-publish cleanup deletes the moved file rather
/// than the new directory.
pub(crate) async fn stage_aside_blockers_by_store(
    stores: &BTreeMap<ObjectStoreUrl, Arc<dyn ObjectStore>>,
    context: &TaskContext,
    table_store_url: &ObjectStoreUrl,
    table_path: &Path,
    write_id: &Uuid,
    table_use_atomic_rename: bool,
    destinations: &[(ObjectStoreUrl, Path)],
    old_files: &mut BTreeMap<ObjectStoreUrl, Vec<Path>>,
) -> std::result::Result<
    BTreeMap<ObjectStoreUrl, Vec<(Path, Path)>>,
    (DataFusionError, BTreeMap<ObjectStoreUrl, Vec<(Path, Path)>>),
> {
    if old_files.is_empty() || destinations.is_empty() {
        return Ok(BTreeMap::new());
    }
    let mut ancestors_by_store: HashMap<(String, String), HashSet<String>> = HashMap::new();
    for (dest_store_url, dest_path) in destinations {
        let store_id = canonical_store_identity(dest_store_url);
        let entry = ancestors_by_store.entry(store_id).or_default();
        let mut path = dest_path.as_ref();
        while let Some((parent, _)) = path.rsplit_once('/') {
            if parent.is_empty() || !entry.insert(parent.to_string()) {
                break;
            }
            path = parent;
        }
    }
    let mut moved_by_store: BTreeMap<ObjectStoreUrl, Vec<(Path, Path)>> = BTreeMap::new();
    for (store_url, paths) in old_files.iter_mut() {
        let is_table_store = same_physical_store(store_url, table_store_url)
            && !has_distinct_vended_routing_store(context, table_store_url, store_url);
        let is_rename_store = if is_table_store {
            table_use_atomic_rename
        } else {
            store_url.as_str() == "file:///"
        };
        if !is_rename_store || paths.is_empty() {
            continue;
        }
        let store_id = canonical_store_identity(store_url);
        let Some(ancestors) = ancestors_by_store.get(&store_id) else {
            continue;
        };
        let store = match lookup_or_open_store(stores, context, store_url) {
            Ok(store) => store,
            Err(err) => return Err((err, moved_by_store)),
        };
        for old in paths.iter_mut() {
            if !ancestors.contains(old.as_ref()) {
                continue;
            }
            let old_parent = old.parent().unwrap_or_default();
            let aside_parent = if is_table_store {
                table_path.clone()
            } else {
                old_parent.clone()
            };
            let mut aside = staged_file_path(&aside_parent, write_id, &Uuid::new_v4());
            match store.rename(old, &aside).await {
                Ok(()) => {}
                Err(
                    object_store::Error::NotSupported { .. }
                    | object_store::Error::NotImplemented { .. },
                ) => {
                    if aside_parent != old_parent {
                        let same_dir_aside =
                            staged_file_path(&old_parent, write_id, &Uuid::new_v4());
                        match store.rename(old, &same_dir_aside).await {
                            Ok(()) => aside = same_dir_aside,
                            Err(
                                object_store::Error::NotSupported { .. }
                                | object_store::Error::NotImplemented { .. },
                            ) => continue,
                            Err(err) => return Err((err.into(), moved_by_store)),
                        }
                    } else {
                        continue;
                    }
                }
                Err(err) => return Err((err.into(), moved_by_store)),
            }
            let original = std::mem::replace(old, aside.clone());
            moved_by_store
                .entry(store_url.clone())
                .or_default()
                .push((original, aside));
        }
    }
    Ok(moved_by_store)
}

async fn remove_empty_local_dirs_for_paths(
    destinations: &[(ObjectStoreUrl, Path)],
    store_url: &ObjectStoreUrl,
    root: &Path,
    include_root: bool,
) {
    let local = object_store::local::LocalFileSystem::new();
    let store_id = canonical_store_identity(store_url);
    let prefix = format!("{}/", root.as_ref());
    let mut dirs = Vec::new();
    if include_root {
        dirs.push(root.as_ref());
    }
    for (dest_store_url, dest_path) in destinations {
        if canonical_store_identity(dest_store_url) != store_id {
            continue;
        }
        let mut path = dest_path.as_ref();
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

/// Restores old files moved aside before publication across all affected stores.
///
/// Any backup that cannot be renamed back is preserved on storage and reported in the
/// returned error so the caller can include its path in a commit-state-unknown error.
pub(crate) async fn restore_moved_aside_by_store(
    stores: &BTreeMap<ObjectStoreUrl, Arc<dyn ObjectStore>>,
    context: &TaskContext,
    destinations: &[(ObjectStoreUrl, Path)],
    moved_aside: BTreeMap<ObjectStoreUrl, Vec<(Path, Path)>>,
) -> Result<()> {
    let mut first_error: Option<DataFusionError> = None;
    let mut unmended_backups: Vec<String> = Vec::new();
    for (store_url, entries) in moved_aside {
        if entries.is_empty() {
            continue;
        }
        let store_prefix = store_url.as_str().trim_end_matches('/');
        let store = match lookup_or_open_store(stores, context, &store_url) {
            Ok(store) => store,
            Err(err) => {
                if first_error.is_none() {
                    first_error = Some(err);
                }
                for (original, aside) in entries.into_iter().rev() {
                    unmended_backups.push(format!(
                        "{store_prefix}/{aside} (for {store_prefix}/{original})"
                    ));
                }
                continue;
            }
        };
        let is_local = store_url.as_str() == "file:///";
        for (original, aside) in entries.into_iter().rev() {
            let mut outcome = store.rename(&aside, &original).await;
            if let Err(err) = &outcome
                && is_local
                && has_io_error_kind(err, std::io::ErrorKind::IsADirectory)
            {
                remove_empty_local_dirs_for_paths(destinations, &store_url, &original, true).await;
                outcome = store.rename(&aside, &original).await;
            }
            if let Err(err) = outcome {
                if first_error.is_none() {
                    first_error = Some(err.into());
                }
                unmended_backups.push(format!(
                    "{store_prefix}/{aside} (for {store_prefix}/{original})"
                ));
            }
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

/// Combines rollback failures so preserved backup paths in `restored_aside` are never
/// dropped when deletion or destination probing also failed.
pub(crate) fn combine_rollback_errors(
    deleted: Result<()>,
    restored_aside: Result<()>,
    probe_error: Option<DataFusionError>,
) -> Result<()> {
    let mut errors: Vec<DataFusionError> = Vec::new();
    if let Some(err) = probe_error {
        errors.push(err);
    }
    if let Err(err) = deleted {
        errors.push(err);
    }
    if let Err(err) = restored_aside {
        errors.push(err);
    }
    match errors.len() {
        0 => Ok(()),
        1 => Err(errors.remove(0)),
        _ => {
            let details: Vec<String> = errors.into_iter().map(|e| e.to_string()).collect();
            Err(exec_datafusion_err!("{}", details.join(". ")))
        }
    }
}

/// Publishes `src` to `dst` without deleting `src` on copy/stream paths so callers
/// can record `dst` in their rollback set before removing `src`.
///
/// Only uses `ObjectStore::rename` when `use_atomic_rename` is true. On object stores
/// like S3 where `rename` is implemented as copy-then-delete, uses `copy` directly so
/// a delete failure cannot leave an untracked object at `dst`.
pub(crate) async fn publish_object_to_store(
    source_store: &Arc<dyn ObjectStore>,
    source_store_url: &ObjectStoreUrl,
    src: &Path,
    dest_store: &Arc<dyn ObjectStore>,
    dest_store_url: &ObjectStoreUrl,
    dst: &Path,
    use_atomic_rename: bool,
) -> Result<PublishMoveOutcome> {
    if same_physical_store(source_store_url, dest_store_url)
        && Arc::ptr_eq(source_store, dest_store)
    {
        if src == dst {
            return Ok(PublishMoveOutcome::Renamed);
        }
        if use_atomic_rename {
            match source_store.rename(src, dst).await {
                Ok(()) => return Ok(PublishMoveOutcome::Renamed),
                Err(
                    object_store::Error::NotSupported { .. }
                    | object_store::Error::NotImplemented { .. },
                ) => {}
                Err(e) => return Err(e.into()),
            }
        }
        match source_store.copy(src, dst).await {
            Ok(()) => Ok(PublishMoveOutcome::Copied),
            Err(
                object_store::Error::NotSupported { .. }
                | object_store::Error::NotImplemented { .. },
            ) => {
                stream_copy_across_stores(source_store, src, dest_store, dst).await?;
                Ok(PublishMoveOutcome::Copied)
            }
            Err(e) => Err(e.into()),
        }
    } else {
        stream_copy_across_stores(source_store, src, dest_store, dst).await?;
        Ok(PublishMoveOutcome::Copied)
    }
}

/// Checks whether a destination object exists after a failed move or copy so rollback can
/// delete it if the server completed the write before returning an error.
pub(crate) async fn probe_destination_exists(
    dest_store: &Arc<dyn ObjectStore>,
    dst: &Path,
) -> Result<bool> {
    match dest_store.head(dst).await {
        Ok(_) => Ok(true),
        Err(err) if is_not_found_or_not_dir_error(&err) => Ok(false),
        Err(err) => Err(err.into()),
    }
}

pub(crate) async fn stream_copy_across_stores(
    source_store: &Arc<dyn ObjectStore>,
    src: &Path,
    dest_store: &Arc<dyn ObjectStore>,
    dst: &Path,
) -> Result<()> {
    let mut input = source_store.get(src).await?.into_stream();
    let mut writer = BufWriter::with_capacity(
        Arc::clone(dest_store),
        dst.clone(),
        CROSS_STORE_COPY_CHUNK_BYTES,
    )
    .with_max_concurrency(CROSS_STORE_COPY_CONCURRENCY);
    while let Some(chunk) = input.next().await {
        let bytes = match chunk {
            Ok(bytes) => bytes,
            Err(err) => {
                let _ = writer.abort().await;
                return Err(err.into());
            }
        };
        if let Err(err) = writer.put(bytes).await {
            let _ = writer.abort().await;
            return Err(err.into());
        }
    }
    if let Err(err) = writer.shutdown().await {
        let _ = writer.abort().await;
        return Err(err.into());
    }
    Ok(())
}

fn effective_csv_partition_options(
    table_options: &[(String, String)],
    partition_options: &[(String, String)],
) -> Vec<(String, String)> {
    let mut effective = table_options.to_vec();
    for (key, value) in partition_options {
        let canonical = canonical_writer_option_key("csv", key);
        if let Some((_, existing)) = effective.iter_mut().find(|(k, _)| {
            canonical.map_or_else(
                || k.eq_ignore_ascii_case(key),
                |c| canonical_writer_option_key("csv", k) == Some(c),
            )
        }) {
            *existing = value.clone();
        } else {
            effective.push((canonical.unwrap_or(key).to_string(), value.clone()));
        }
    }
    effective
}

async fn validate_untouched_partition_compression(
    store: &Arc<dyn ObjectStore>,
    dir_path: &Path,
    format: &str,
    values: &[String],
    actual: &str,
    path_glob_filter: Option<&PathGlobFilter>,
) -> Result<()> {
    if let Some(existing_compression) =
        infer_partition_compression(store, dir_path, format, values, path_glob_filter).await?
    {
        let expected = canonical_compression_name(existing_compression);
        if expected != actual {
            return exec_err!(
                "cannot write {format} data with incompatible option 'compression' \
                (untouched partition {:?} uses '{expected}', writer uses '{actual}')",
                values
            );
        }
    }
    Ok(())
}

fn observe_file_compression(
    inferred: &mut Option<CompressionTypeVariant>,
    location: &Path,
    format: &str,
    values: &[String],
) -> Result<()> {
    let path_bytes = location.as_ref().as_bytes();
    let compression = [
        CompressionTypeVariant::GZIP,
        CompressionTypeVariant::BZIP2,
        CompressionTypeVariant::XZ,
        CompressionTypeVariant::ZSTD,
    ]
    .into_iter()
    .find(|variant| {
        let ext = FileCompressionType::from(*variant).get_ext();
        let ext_bytes = ext.as_bytes();
        path_bytes.len() >= ext_bytes.len()
            && path_bytes[path_bytes.len() - ext_bytes.len()..].eq_ignore_ascii_case(ext_bytes)
    })
    .unwrap_or(CompressionTypeVariant::UNCOMPRESSED);
    match *inferred {
        None => *inferred = Some(compression),
        Some(existing) if existing == compression => {}
        Some(_) => {
            if values.is_empty() {
                return exec_err!(
                    "cannot write {format} data into table because existing files have mixed compression types"
                );
            }
            return exec_err!(
                "cannot write {format} data into partition {:?} because existing files have mixed compression types",
                values
            );
        }
    }
    Ok(())
}

async fn infer_unpartitioned_compression(
    store: &Arc<dyn ObjectStore>,
    table_url: &ListingTableUrl,
    dir: &Path,
    format: &str,
    path_glob_filter: Option<&PathGlobFilter>,
    ignore_subdirectory: bool,
) -> Result<Option<CompressionTypeVariant>> {
    // Match `list_all_files` and `sample_listing_files` for unpartitioned reads.
    let mut objects = store.list(Some(dir));
    let mut inferred: Option<CompressionTypeVariant> = None;
    while let Some(item) = objects.next().await {
        let object = match item {
            Ok(object) => object,
            Err(err) if is_not_found_or_not_dir_error(&err) => return Ok(None),
            Err(err) => return Err(err.into()),
        };
        if &object.location == dir || is_staged_object(&object.location) {
            continue;
        }
        if !table_url.contains(&object.location, ignore_subdirectory)
            || has_hidden_path_component(table_url, &object.location)
            || !matches_path_glob_filter(path_glob_filter, &object.location)
        {
            continue;
        }
        let Some(filename) = object.location.filename() else {
            continue;
        };
        if is_metadata_file(filename) || object.size == 0 {
            continue;
        }
        observe_file_compression(&mut inferred, &object.location, format, &[])?;
    }
    Ok(inferred)
}

async fn infer_partition_compression(
    store: &Arc<dyn ObjectStore>,
    dir: &Path,
    format: &str,
    values: &[String],
    path_glob_filter: Option<&PathGlobFilter>,
) -> Result<Option<CompressionTypeVariant>> {
    // Match `list_partition_files` by listing direct children and skipping directory
    // marker objects (`location == dir`), staged objects, hidden entries, and
    // filenames excluded by `pathGlobFilter`.
    let listed = match store.list_with_delimiter(Some(dir)).await {
        Ok(listed) => listed,
        Err(err) if is_not_found_or_not_dir_error(&err) => return Ok(None),
        Err(err) => return Err(err.into()),
    };
    let mut inferred: Option<CompressionTypeVariant> = None;
    for object in listed.objects {
        if &object.location == dir || is_staged_object(&object.location) {
            continue;
        }
        let Some(filename) = object.location.filename() else {
            continue;
        };
        if filename.starts_with('.') || filename.starts_with('_') {
            continue;
        }
        if !matches_path_glob_filter(path_glob_filter, &object.location) {
            continue;
        }
        observe_file_compression(&mut inferred, &object.location, format, values)?;
    }
    Ok(inferred)
}

fn canonical_writer_option_key(format: &str, key: &str) -> Option<&'static str> {
    if format.eq_ignore_ascii_case("csv") {
        match key.to_ascii_lowercase().as_str() {
            "delimiter" | "sep" => Some("delimiter"),
            "quote" => Some("quote"),
            "escape" => Some("escape"),
            "header" => Some("header"),
            "nullvalue" | "null_value" => Some("nullValue"),
            "nullregex" | "null_regex" => Some("nullRegex"),
            "linesep" | "line_sep" | "terminator" => Some("lineSep"),
            "comment" => Some("comment"),
            "compression" | "codec" => Some("compression"),
            _ => None,
        }
    } else if format.eq_ignore_ascii_case("text") {
        match key.to_ascii_lowercase().as_str() {
            "linesep" | "line_sep" | "terminator" => Some("lineSep"),
            "compression" | "codec" => Some("compression"),
            _ => None,
        }
    } else if format.eq_ignore_ascii_case("json") {
        match key.to_ascii_lowercase().as_str() {
            "compression" | "codec" => Some("compression"),
            _ => None,
        }
    } else {
        None
    }
}

fn find_compression_option<'a>(format: &str, options: &'a [(String, String)]) -> Option<&'a str> {
    options
        .iter()
        .rev()
        .find(|(k, _)| {
            canonical_writer_option_key(format, k) == Some("compression")
                || k.eq_ignore_ascii_case("compression")
        })
        .map(|(_, v)| v.as_str())
}

/// Returns whether read-time compression inference is bypassed by an explicit
/// non-uncompressed codec option. `text` reads always infer compression from file
/// extensions, and `csv`/`json` reads still infer from extensions when configured
/// as `UNCOMPRESSED`.
fn pins_read_compression(format: &str, options: &[(String, String)]) -> bool {
    if format.eq_ignore_ascii_case("text") {
        return false;
    }
    find_compression_option(format, options)
        .is_some_and(|v| normalize_compression_option(v) != "UNCOMPRESSED")
}

fn is_writer_compatible_option(format: &str, key: &str) -> bool {
    if format.eq_ignore_ascii_case("csv")
        || format.eq_ignore_ascii_case("text")
        || format.eq_ignore_ascii_case("json")
    {
        canonical_writer_option_key(format, key).is_some()
    } else {
        true
    }
}

fn parse_bool_option(value: &str) -> Option<bool> {
    match value.trim().to_ascii_lowercase().as_str() {
        "true" | "1" => Some(true),
        "false" | "0" => Some(false),
        _ => None,
    }
}

fn normalize_quote_option(value: &str) -> &str {
    if value.is_empty() { "\"" } else { value }
}

fn normalize_csv_line_sep_option(value: &str) -> &str {
    if value.is_empty() || value == "\n" {
        "\n"
    } else {
        value
    }
}

fn option_value_matches(
    format: &str,
    canonical_key: &str,
    expected: &str,
    actual: Option<&str>,
) -> bool {
    if canonical_key.eq_ignore_ascii_case("header") {
        actual.is_some_and(
            |v| match (parse_bool_option(v), parse_bool_option(expected)) {
                (Some(a), Some(b)) => a == b,
                _ => v.trim().eq_ignore_ascii_case(expected.trim()),
            },
        )
    } else if canonical_key.eq_ignore_ascii_case("quote") {
        actual.is_some_and(|v| normalize_quote_option(v) == normalize_quote_option(expected))
    } else if format.eq_ignore_ascii_case("csv") && canonical_key.eq_ignore_ascii_case("lineSep") {
        actual.is_some_and(|v| {
            normalize_csv_line_sep_option(v) == normalize_csv_line_sep_option(expected)
        })
    } else if canonical_key.eq_ignore_ascii_case("compression") {
        actual.is_some_and(|v| {
            normalize_compression_option(v) == normalize_compression_option(expected)
        })
    } else {
        actual == Some(expected)
    }
}

fn find_canonical_option<'a>(
    format: &str,
    options: &'a [(String, String)],
    canonical_key: &str,
) -> Option<&'a str> {
    options
        .iter()
        .rev()
        .find(|(k, _)| canonical_writer_option_key(format, k) == Some(canonical_key))
        .map(|(_, v)| v.as_str())
}

fn validate_csv_null_options(
    values: &[String],
    expected_options: &[(String, String)],
    write_options: &[(String, String)],
) -> Result<bool> {
    let expected_null_value =
        find_canonical_option("csv", expected_options, "nullValue").unwrap_or("");
    let expected_null_regex =
        find_canonical_option("csv", expected_options, "nullRegex").unwrap_or("");
    let writer_null_value = find_canonical_option("csv", write_options, "nullValue").unwrap_or("");

    if !expected_null_value.is_empty() && !expected_null_regex.is_empty() {
        if values.is_empty() {
            return exec_err!(
                "cannot write csv data into table because both 'nullValue' ('{expected_null_value}') \
                and 'nullRegex' ('{expected_null_regex}') are set"
            );
        }
        return exec_err!(
            "cannot write csv data into partition {:?} because both 'nullValue' ('{expected_null_value}') \
            and 'nullRegex' ('{expected_null_regex}') are set",
            values
        );
    }

    if !expected_null_regex.is_empty() {
        let regex = Regex::new(expected_null_regex).map_err(|e| {
            if values.is_empty() {
                exec_datafusion_err!(
                    "cannot write csv data into table with invalid option 'nullRegex' '{expected_null_regex}': {e}"
                )
            } else {
                exec_datafusion_err!(
                    "cannot write csv data into partition {:?} with invalid option 'nullRegex' '{expected_null_regex}': {e}",
                    values
                )
            }
        })?;
        if !regex.is_match(writer_null_value) {
            if values.is_empty() {
                return exec_err!(
                    "cannot write csv data into table with incompatible option 'nullRegex' \
                    (table expects nullRegex '{expected_null_regex}', writer uses nullValue '{writer_null_value}')"
                );
            }
            return exec_err!(
                "cannot write csv data into partition {:?} with incompatible option 'nullRegex' \
                (partition expects nullRegex '{expected_null_regex}', writer uses nullValue '{writer_null_value}')",
                values
            );
        }
        return Ok(true);
    }

    Ok(false)
}

fn csv_options_compatible_ignoring_compression(
    table_options: &[(String, String)],
    partition_options: &[(String, String)],
    write_options: &[(String, String)],
) -> bool {
    let effective = effective_csv_partition_options(table_options, partition_options);
    let Ok(has_active_null_regex) = validate_csv_null_options(&[], &effective, write_options)
    else {
        return false;
    };
    for (key, expected) in &effective {
        let Some(canonical_key) = canonical_writer_option_key("csv", key) else {
            continue;
        };
        if canonical_key == "compression"
            || canonical_key == "nullRegex"
            || (has_active_null_regex && canonical_key == "nullValue")
        {
            continue;
        }
        let actual = write_options
            .iter()
            .rev()
            .find(|(k, _)| canonical_writer_option_key("csv", k) == Some(canonical_key))
            .map(|(_, v)| v.as_str());
        if !option_value_matches("csv", canonical_key, expected, actual) {
            return false;
        }
    }
    true
}

pub(crate) fn validate_format_partition_options(
    format: &str,
    values: &[String],
    partition_options: &[(String, String)],
    write_options: &[(String, String)],
) -> Result<()> {
    if partition_options.is_empty() {
        return Ok(());
    }
    let has_active_null_regex = if format.eq_ignore_ascii_case("csv") {
        validate_csv_null_options(values, partition_options, write_options)?
    } else {
        false
    };
    for (key, expected) in partition_options {
        if !is_writer_compatible_option(format, key) {
            continue;
        }
        let canonical = canonical_writer_option_key(format, key);
        if format.eq_ignore_ascii_case("csv")
            && (canonical == Some("nullRegex")
                || (has_active_null_regex && canonical == Some("nullValue")))
        {
            continue;
        }
        let lookup_key = canonical.unwrap_or(key.as_str());
        let actual = write_options
            .iter()
            .rev()
            .find(|(k, _)| {
                canonical.map_or_else(
                    || k.eq_ignore_ascii_case(key),
                    |c| canonical_writer_option_key(format, k) == Some(c),
                )
            })
            .map(|(_, v)| v.as_str());
        let matches = option_value_matches(format, lookup_key, expected, actual);
        if !matches {
            if values.is_empty() {
                return exec_err!(
                    "cannot write {format} data into table with incompatible option '{lookup_key}' \
                    (table expects '{expected}', writer uses '{}')",
                    actual.unwrap_or("<unset>")
                );
            }
            return exec_err!(
                "cannot write {format} data into partition {:?} with incompatible option '{lookup_key}' \
                (partition expects '{expected}', writer uses '{}')",
                values,
                actual.unwrap_or("<unset>")
            );
        }
    }
    Ok(())
}

pub(crate) fn parse_partition_values(
    partition_path: &str,
    partition_columns: &[String],
) -> Result<Vec<String>> {
    let segments: Vec<&str> = partition_path
        .split('/')
        .filter(|segment| !segment.is_empty())
        .collect();
    if segments.len() != partition_columns.len() {
        return internal_err!(
            "written partition path '{partition_path}' has {} segments, expected {}",
            segments.len(),
            partition_columns.len()
        );
    }
    segments
        .into_iter()
        .zip(partition_columns)
        .map(|(segment, column)| {
            let Some(raw) = sail_common::utils::hive_partition::partition_value_for_column(segment, column, true) else {
                return internal_err!("invalid Hive partition segment '{segment}' for column '{column}' in '{partition_path}'");
            };
            Ok(sail_common::utils::hive_partition::unescape_path_name(raw).into_owned())
        })
        .collect()
}

pub(crate) fn join_raw_path(prefix: &Path, relative: &str) -> Result<Path> {
    let relative = relative.trim_matches('/');
    let combined = if prefix.as_ref().is_empty() {
        relative.to_string()
    } else if relative.is_empty() {
        prefix.as_ref().to_string()
    } else {
        format!("{}/{}", prefix.as_ref(), relative)
    };
    Path::parse(&combined)
        .map_err(|e| exec_datafusion_err!("invalid object store path '{combined}': {e}"))
}

fn format_hadoop_location(origin: &str, dir_path: &Path) -> String {
    // Hive/Glue storage descriptors store Hadoop Path strings where `%`, `#`, and `?` are
    // literal in the path component. `sail_catalog::hive_format::file_source_location` escapes
    // them back to RFC 3986 URLs when reading partition metadata.
    if dir_path.as_ref().is_empty() {
        format!("{origin}/")
    } else {
        format!("{origin}/{}", dir_path.as_ref())
    }
}

pub(crate) fn parse_store_and_path(location: &str) -> Result<(ObjectStoreUrl, Path)> {
    let url = crate::parse_absolute_directory_url(location)
        .ok_or_else(|| exec_datafusion_err!("invalid partition location: {location}"))?;
    let listing_url = ListingTableUrl::try_new(url, None)?;
    Ok((listing_url.object_store(), listing_url.prefix().clone()))
}

fn canonicalize_store_path(store_url: &ObjectStoreUrl, path: &Path) -> Result<Path> {
    let parsed: &Url = store_url.as_ref();
    if !parsed.scheme().eq_ignore_ascii_case("file") {
        return Ok(path.clone());
    }
    let local = object_store::local::LocalFileSystem::new();
    let fs_path = local
        .path_to_filesystem(path)
        .map_err(|e| exec_datafusion_err!("invalid local path '{path}': {e}"))?;
    let url = Url::from_file_path(&fs_path)
        .map_err(|()| exec_datafusion_err!("invalid local path '{}'", fs_path.display()))?;
    let canonical = crate::canonical_local_path(&url)?;
    let canonical_url = Url::from_file_path(&canonical).map_err(|()| {
        exec_datafusion_err!("invalid canonical local path '{}'", canonical.display())
    })?;
    Ok(ListingTableUrl::try_new(canonical_url, None)?
        .prefix()
        .clone())
}

fn matches_static_filter(values: &[String], filter: &[Option<String>]) -> bool {
    values.len() == filter.len()
        && filter
            .iter()
            .zip(values)
            .all(|(expected, actual)| expected.as_ref().is_none_or(|v| v == actual))
}

#[derive(Debug)]
struct PathTrie<T> {
    value: Option<T>,
    children: BTreeMap<String, PathTrie<T>>,
}

impl<T> Default for PathTrie<T> {
    fn default() -> Self {
        Self {
            value: None,
            children: BTreeMap::new(),
        }
    }
}

impl<T> PathTrie<T> {
    fn insert(&mut self, path: &Path, value: T) {
        let mut node = self;
        for part in path.parts() {
            node = node.children.entry(part.as_ref().to_string()).or_default();
        }
        node.value = Some(value);
    }

    /// Returns the first stored value at `path` or any ancestor of `path`.
    fn find_ancestor_or_eq(&self, path: &Path) -> Option<&T> {
        let mut node = self;
        if let Some(value) = &node.value {
            return Some(value);
        }
        for part in path.parts() {
            node = node.children.get(part.as_ref())?;
            if let Some(value) = &node.value {
                return Some(value);
            }
        }
        None
    }

    /// Returns a stored value at `path`, an ancestor of `path`, or a descendant of `path`.
    fn find_overlapping(&self, path: &Path) -> Option<&T> {
        let mut node = self;
        if let Some(value) = &node.value {
            return Some(value);
        }
        for part in path.parts() {
            node = node.children.get(part.as_ref())?;
            if let Some(value) = &node.value {
                return Some(value);
            }
        }
        node.first_value()
    }

    fn first_value(&self) -> Option<&T> {
        let mut node = self;
        loop {
            if let Some(value) = &node.value {
                return Some(value);
            }
            node = node.children.values().next()?;
        }
    }
}

#[cfg(test)]
mod tests {
    #![expect(clippy::unwrap_used)]

    use std::sync::Arc;

    use datafusion::execution::object_store::ObjectStoreUrl;
    use object_store::memory::InMemory;
    use object_store::path::Path;
    use object_store::{ObjectStore, ObjectStoreExt};

    use super::{
        PublishMoveOutcome, effective_csv_partition_options, format_hadoop_location,
        matches_static_filter, parse_partition_values, parse_store_and_path,
        publish_object_to_store, same_physical_store, validate_format_partition_options,
    };

    #[test]
    fn parse_partition_values_preserves_equals_and_special_chars_in_column_name() {
        let cols = vec!["a=b".to_string(), "x/y=z".to_string()];
        let parsed = parse_partition_values("a%3Db=west/x%2Fy%3Dz=1%2F2%3D3", &cols).unwrap();
        assert_eq!(parsed, vec!["west".to_string(), "1/2=3".to_string()]);
    }

    #[test]
    fn validate_csv_partition_options_detects_mismatches() {
        let table_opts = vec![
            ("delimiter".into(), ",".into()),
            ("quote".into(), "\"".into()),
            ("escape".into(), "".into()),
            ("header".into(), "false".into()),
            ("nullValue".into(), "".into()),
        ];
        let write_opts = table_opts.clone();
        let inherited = effective_csv_partition_options(&table_opts, &[]);
        assert!(
            validate_format_partition_options("csv", &["1".into()], &inherited, &write_opts)
                .is_ok()
        );

        let pipe_write_opts = vec![
            ("delimiter".into(), "|".into()),
            ("quote".into(), "\"".into()),
            ("escape".into(), "".into()),
            ("header".into(), "false".into()),
            ("nullValue".into(), "".into()),
        ];
        assert!(
            validate_format_partition_options("csv", &["1".into()], &inherited, &pipe_write_opts)
                .is_err()
        );

        let overridden =
            effective_csv_partition_options(&table_opts, &[("delimiter".into(), "|".into())]);
        assert!(
            validate_format_partition_options("csv", &["1".into()], &overridden, &pipe_write_opts)
                .is_ok()
        );
        assert!(
            validate_format_partition_options("csv", &["1".into()], &overridden, &write_opts)
                .is_err()
        );

        let with_escape =
            effective_csv_partition_options(&table_opts, &[("escape".into(), "\\".into())]);
        assert!(
            validate_format_partition_options("csv", &["1".into()], &with_escape, &write_opts)
                .is_err()
        );

        let uncompressed = vec![("compression".into(), "UNCOMPRESSED".into())];
        let gzip = vec![("compression".into(), "GZIP".into())];
        assert!(
            validate_format_partition_options("csv", &["1".into()], &uncompressed, &gzip).is_err()
        );
        assert!(validate_format_partition_options("csv", &["1".into()], &gzip, &gzip).is_ok());
    }

    #[test]
    fn format_hadoop_location_roundtrips_through_hive_file_source_location() {
        let local = object_store::local::LocalFileSystem::new();
        let table_base = Path::from_url_path("/tmp/table%231").unwrap();
        for value in ["ok", "a/b", "50%", "a%2Fb", "é", "a#b", "a?b", "a#b?c"] {
            let part_dir = table_base.clone().join(format!("s={value}"));
            let hadoop_loc = format_hadoop_location("file://", &part_dir);
            let url_loc = sail_catalog::hive_format::file_source_location(hadoop_loc);
            let (_, parsed_part_dir) = parse_store_and_path(&url_loc).unwrap();
            assert_eq!(parsed_part_dir, part_dir, "value={value}");
            assert_eq!(
                local.path_to_filesystem(&parsed_part_dir).unwrap(),
                local.path_to_filesystem(&part_dir).unwrap(),
                "value={value}"
            );
        }
    }

    #[test]
    fn glue_table_location_roundtrips_writer_and_reader_directory() {
        for input in [
            "file:///tmp/space%20here",
            "file:/tmp/space%20here",
            "s3://bucket/space%20here",
            "file:///tmp/space here",
            "file:///tmp/literal%2520root",
            "file:/tmp/literal%2520root",
            "file:///tmp/a%23b%3Fc",
            "file:///tmp/a#b?c",
            "file:///tmp/a%2Fb",
            "file:///tmp/a%252Fb",
            "file:///tmp/100%real",
            "file:///tmp/{literal}",
            "file:///tmp/%7Bliteral%7D",
            "file:///tmp/caf%C3%A9",
            "file:///tmp/café",
            "/tmp/space%20here",
            "/tmp/space here",
            "abfss://a%25b@account/x%3F%23",
        ] {
            let writer_url = crate::resolve_catalog_writer_url(input.to_string()).unwrap();
            let writer_listing =
                datafusion::datasource::listing::ListingTableUrl::try_new(writer_url, None)
                    .unwrap();
            let stored = sail_catalog::hive_format::hadoop_storage_location(input.to_string());
            let read_location = sail_catalog::hive_format::file_source_location(stored);
            let reader_url = crate::resolve_catalog_writer_url(read_location).unwrap();
            let reader_listing =
                datafusion::datasource::listing::ListingTableUrl::try_new(reader_url, None)
                    .unwrap();
            assert_eq!(
                reader_listing.prefix(),
                writer_listing.prefix(),
                "input={input}"
            );
        }
    }

    #[test]
    fn same_physical_store_normalizes_s3_and_gcs_aliases() {
        let s3 = ObjectStoreUrl::parse("s3://my-bucket").unwrap();
        let s3a = ObjectStoreUrl::parse("s3a://my-bucket").unwrap();
        let s3n = ObjectStoreUrl::parse("s3n://MY-BUCKET").unwrap();
        let other = ObjectStoreUrl::parse("s3://other-bucket").unwrap();
        assert!(same_physical_store(&s3, &s3a));
        assert!(same_physical_store(&s3, &s3n));
        assert!(!same_physical_store(&s3, &other));
        assert_eq!(
            super::canonical_store_identity(&s3n),
            ("s3".to_string(), "my-bucket".to_string())
        );

        let abfs = ObjectStoreUrl::parse("abfs://Container@Account.DFS.core.windows.net").unwrap();
        let abfss =
            ObjectStoreUrl::parse("abfss://container@account.dfs.core.windows.net").unwrap();
        assert!(same_physical_store(&abfs, &abfss));
        assert_eq!(
            super::canonical_store_identity(&abfs),
            (
                "az".to_string(),
                "container@account.blob.core.windows.net".to_string()
            )
        );
        assert_eq!(
            super::canonical_store_identity(&abfss),
            (
                "az".to_string(),
                "container@account.blob.core.windows.net".to_string()
            )
        );

        let wasb = ObjectStoreUrl::parse("wasb://Container@Account.blob.core.windows.net").unwrap();
        let wasbs =
            ObjectStoreUrl::parse("wasbs://container@account.blob.core.windows.net").unwrap();
        assert!(same_physical_store(&wasb, &wasbs));
        assert!(same_physical_store(&abfss, &wasbs));
        assert_eq!(
            super::canonical_store_identity(&wasbs),
            (
                "az".to_string(),
                "container@account.blob.core.windows.net".to_string()
            )
        );

        let gs = ObjectStoreUrl::parse("gs://My-Gcs-Bucket").unwrap();
        let gcs = ObjectStoreUrl::parse("gcs://my-gcs-bucket").unwrap();
        assert!(same_physical_store(&gs, &gcs));
        assert_eq!(
            super::canonical_store_identity(&gcs),
            ("gs".to_string(), "my-gcs-bucket".to_string())
        );

        // `memory://` store authorities remain case-sensitive.
        let mem_upper = ObjectStoreUrl::parse("memory://StoreA").unwrap();
        let mem_lower = ObjectStoreUrl::parse("memory://storea").unwrap();
        assert!(!same_physical_store(&mem_upper, &mem_lower));
        assert_eq!(
            super::canonical_store_identity(&mem_upper),
            ("memory".to_string(), "StoreA".to_string())
        );
    }

    #[test]
    fn catalog_write_locations_compare_store_and_decoded_prefix() {
        let path = "s3://bucket/a%2Bb";
        assert!(super::same_catalog_write_location(path, "s3a://bucket/a+b/").unwrap());
        assert!(!super::same_catalog_write_location(path, "s3a://other/a+b/").unwrap());
        assert!(!super::same_catalog_write_location(path, "s3a://bucket/a%252Bb/").unwrap());
    }

    #[test]
    fn catalog_write_locations_recognize_azure_aliases() {
        for scheme in ["az", "adl", "abfs", "abfss"] {
            let alias = format!("{scheme}://container/data");
            assert!(super::same_catalog_write_location("azure://container/data", &alias).unwrap());
            assert!(!super::same_catalog_write_location("azure://other/data", &alias).unwrap());
        }
        let qualified = "abfss://container@account.dfs.core.windows.net/data";
        assert!(
            super::same_catalog_write_location(
                qualified,
                "az://container@account.dfs.core.windows.net/data"
            )
            .unwrap()
        );
        assert!(
            !super::same_catalog_write_location(
                qualified,
                "abfs://container@other.dfs.core.windows.net/data"
            )
            .unwrap()
        );
        for service in ["core.windows.net", "fabric.microsoft.com"] {
            let dfs = format!("abfss://container@account.dfs.{service}/data");
            let blob = format!("az://container@account.blob.{service}/data");
            assert!(super::same_catalog_write_location(&dfs, &blob).unwrap());
            let dfs = format!("https://account.dfs.{service}/container/data");
            let blob = format!("https://account.blob.{service}/container/data");
            let other = format!("https://account.blob.{service}/other/data");
            assert!(super::same_catalog_write_location(&dfs, &blob).unwrap());
            assert!(!super::same_catalog_write_location(&dfs, &other).unwrap());
        }
        assert!(
            !super::same_catalog_write_location(
                qualified,
                "abfss://container@account.blob.fabric.microsoft.com/data"
            )
            .unwrap()
        );
        assert!(
            !super::same_catalog_write_location(
                "https://workspace.z28.dfs.fabric.microsoft.com/container/data",
                "https://workspace.z28.blob.fabric.microsoft.com/container/data",
            )
            .unwrap()
        );
        assert!(!super::same_catalog_write_location(qualified, "azure://container/data").unwrap());
    }

    #[test]
    fn matches_static_filter_requires_equal_length() {
        assert!(matches_static_filter(
            &["1".into(), "a".into()],
            &[Some("1".into()), None]
        ));
        assert!(!matches_static_filter(
            &["1".into()],
            &[Some("1".into()), None]
        ));
    }

    #[tokio::test]
    async fn publish_object_to_store_streams_across_different_stores() {
        let src_store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let dst_store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let src_url = ObjectStoreUrl::parse("memory://src").unwrap();
        let dst_url = ObjectStoreUrl::parse("memory://dst").unwrap();
        let src_path = Path::from("staged/file.bin");
        let dst_path = Path::from("custom/file.bin");
        let payload = vec![b'x'; 128 * 1024];
        src_store
            .put(&src_path, payload.clone().into())
            .await
            .unwrap();

        let outcome = publish_object_to_store(
            &src_store, &src_url, &src_path, &dst_store, &dst_url, &dst_path, false,
        )
        .await
        .unwrap();
        assert_eq!(outcome, PublishMoveOutcome::Copied);
        let copied = dst_store
            .get(&dst_path)
            .await
            .unwrap()
            .bytes()
            .await
            .unwrap();
        assert_eq!(copied.as_ref(), payload.as_slice());
    }

    #[tokio::test]
    async fn publish_object_to_store_non_atomic_uses_copy_and_preserves_same_key() {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let s3_url = ObjectStoreUrl::parse("s3://bucket").unwrap();
        let s3a_url = ObjectStoreUrl::parse("s3a://bucket").unwrap();
        let src_path = Path::from("tbl/._sail_staging/part.csv");
        let dst_path = Path::from("tbl/p=1/part.csv");
        store
            .put(&src_path, b"1,a\n".as_slice().into())
            .await
            .unwrap();

        // Non-atomic store (`use_atomic_rename = false`) must copy and keep `src` until caller deletes it.
        let outcome = publish_object_to_store(
            &store, &s3_url, &src_path, &store, &s3a_url, &dst_path, false,
        )
        .await
        .unwrap();
        assert_eq!(outcome, PublishMoveOutcome::Copied);
        assert!(store.head(&src_path).await.is_ok());
        assert!(store.head(&dst_path).await.is_ok());

        // Same physical store and same key must be a no-op returning `Renamed` so caller never deletes `dst`.
        let noop = publish_object_to_store(
            &store, &s3_url, &dst_path, &store, &s3a_url, &dst_path, false,
        )
        .await
        .unwrap();
        assert_eq!(noop, PublishMoveOutcome::Renamed);
        assert!(store.head(&dst_path).await.is_ok());
    }

    #[tokio::test]
    async fn infer_partition_compression_handles_non_ascii_and_markers() {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let dir = Path::from("tbl/p=1");
        let non_ascii = Path::from("tbl/p=1/data_é.c");
        let cjk = Path::from("tbl/p=1/日本語");
        store
            .put(&non_ascii, b"a\n".as_slice().into())
            .await
            .unwrap();
        store.put(&cjk, b"b\n".as_slice().into()).await.unwrap();

        let inferred = super::infer_partition_compression(&store, &dir, "csv", &["1".into()], None)
            .await
            .unwrap();
        assert_eq!(
            inferred,
            Some(datafusion_common::parsers::CompressionTypeVariant::UNCOMPRESSED)
        );
        assert_eq!(super::normalize_compression_option("gz"), "GZIP");
        assert_eq!(super::normalize_compression_option("bz2"), "BZIP2");
        assert_eq!(super::normalize_compression_option("zst"), "ZSTD");

        // Directory marker object (`location == dir`) and hidden/nested subdirectories must be ignored.
        let gz_dir = Path::from("tbl/p=2");
        store.put(&gz_dir, b"".as_slice().into()).await.unwrap();
        store
            .put(
                &Path::from("tbl/p=2/_temporary/0/part-0.csv"),
                b"1\n".as_slice().into(),
            )
            .await
            .unwrap();
        store
            .put(
                &Path::from("tbl/p=2/part-0.csv.gz"),
                b"gz".as_slice().into(),
            )
            .await
            .unwrap();
        let gz_inferred =
            super::infer_partition_compression(&store, &gz_dir, "csv", &["2".into()], None)
                .await
                .unwrap();
        assert_eq!(
            gz_inferred,
            Some(datafusion_common::parsers::CompressionTypeVariant::GZIP)
        );

        // Numeric boolean header and empty quote options normalize cleanly.
        assert!(
            super::validate_format_partition_options(
                "csv",
                &["1".into()],
                &[("header".into(), "1".into()), ("quote".into(), "".into())],
                &[
                    ("header".into(), "true".into()),
                    ("quote".into(), "\"".into())
                ],
            )
            .is_ok()
        );

        // Non-empty CSV comment markers are rejected when the writer does not protect them.
        assert!(
            super::validate_format_partition_options(
                "csv",
                &["1".into()],
                &[("comment".into(), "#".into())],
                &[("comment".into(), "".into())],
            )
            .is_err()
        );
        assert!(
            super::validate_format_partition_options(
                "csv",
                &["1".into()],
                &[("comment".into(), "".into())],
                &[("comment".into(), "".into())],
            )
            .is_ok()
        );
    }

    #[tokio::test]
    async fn infer_partition_compression_honors_path_glob_filter() {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let dir = Path::from("tbl/p=1");
        store
            .put(&Path::from("tbl/p=1/data.csv.gz"), b"gz".as_slice().into())
            .await
            .unwrap();
        store
            .put(&Path::from("tbl/p=1/notes.txt"), b"note".as_slice().into())
            .await
            .unwrap();

        // Without a glob filter, the uncompressed notes file causes a mixed-compression error.
        assert!(
            super::infer_partition_compression(&store, &dir, "csv", &["1".into()], None)
                .await
                .is_err()
        );

        // With `*.csv.gz`, the ignored file is skipped and GZIP is inferred.
        let filter = crate::url::PathGlobFilter::parse("*.csv.gz").unwrap();
        let inferred =
            super::infer_partition_compression(&store, &dir, "csv", &["1".into()], Some(&filter))
                .await
                .unwrap();
        assert_eq!(
            inferred,
            Some(datafusion_common::parsers::CompressionTypeVariant::GZIP)
        );
    }

    #[test]
    fn path_trie_detects_overlaps_and_avoids_prefix_false_positives() {
        let mut trie: super::PathTrie<Vec<String>> = super::PathTrie::default();
        trie.insert(&Path::from("warehouse/t/p=1"), vec!["1".into()]);
        trie.insert(&Path::from("warehouse/t/p=10"), vec!["10".into()]);
        trie.insert(&Path::from("warehouse/t/p=1-2"), vec!["1-2".into()]);

        assert_eq!(
            trie.find_overlapping(&Path::from("warehouse/t/p=1")),
            Some(&vec!["1".to_string()])
        );
        assert_eq!(
            trie.find_overlapping(&Path::from("warehouse/t/p=1/sub=a")),
            Some(&vec!["1".to_string()])
        );
        assert_eq!(
            trie.find_overlapping(&Path::from("warehouse/t")),
            Some(&vec!["1".to_string()])
        );
        assert_eq!(trie.find_overlapping(&Path::from("warehouse/t/p=2")), None);
        assert_eq!(
            trie.find_ancestor_or_eq(&Path::from("warehouse/t/p=10/file.parquet")),
            Some(&vec!["10".to_string()])
        );
        assert_eq!(
            trie.find_ancestor_or_eq(&Path::from("warehouse/t/p=100")),
            None
        );

        // Root path matches all descendants.
        let mut root_trie: super::PathTrie<Vec<String>> = super::PathTrie::default();
        root_trie.insert(&Path::default(), vec!["root".into()]);
        assert_eq!(
            root_trie.find_ancestor_or_eq(&Path::from("any/path")),
            Some(&vec!["root".to_string()])
        );
        assert_eq!(
            root_trie.find_overlapping(&Path::from("any/path")),
            Some(&vec!["root".to_string()])
        );

        // Many disjoint partitions insert and check quickly without pairwise scans.
        let mut large: super::PathTrie<usize> = super::PathTrie::default();
        for i in 0..10_000 {
            let p = Path::from(format!("bucket/table/p={i}"));
            assert!(large.find_overlapping(&p).is_none());
            large.insert(&p, i);
        }
        assert_eq!(
            large.find_overlapping(&Path::from("bucket/table/p=9999/child")),
            Some(&9999)
        );
    }

    #[tokio::test]
    async fn restore_moved_aside_by_store_preserves_unmended_backup_and_reports_path() {
        let temp_dir = tempfile::tempdir().unwrap();
        let local = Arc::new(object_store::local::LocalFileSystem::new());
        let store_url = ObjectStoreUrl::parse("file:///").unwrap();

        let original_fs = temp_dir.path().join("p=1");
        let aside_fs = temp_dir.path().join("_staged-backup");
        // Simulate a concurrent write that left a non-empty directory at the original path.
        std::fs::create_dir_all(&original_fs).unwrap();
        std::fs::write(original_fs.join("concurrent.parquet"), b"other").unwrap();
        std::fs::write(&aside_fs, b"original-data").unwrap();

        let original = Path::from_filesystem_path(&original_fs).unwrap();
        let aside = Path::from_filesystem_path(&aside_fs).unwrap();

        let mut stores: std::collections::BTreeMap<ObjectStoreUrl, Arc<dyn ObjectStore>> =
            std::collections::BTreeMap::new();
        stores.insert(
            store_url.clone(),
            Arc::clone(&local) as Arc<dyn ObjectStore>,
        );

        let mut moved_aside = std::collections::BTreeMap::new();
        moved_aside.insert(store_url.clone(), vec![(original.clone(), aside.clone())]);

        let ctx = datafusion::execution::TaskContext::default();
        let err = super::restore_moved_aside_by_store(&stores, &ctx, &[], moved_aside)
            .await
            .unwrap_err();
        let message = err.to_string();
        assert!(
            message.contains(aside.as_ref()),
            "expected preserved backup path in error: {message}"
        );
        assert!(
            aside_fs.exists(),
            "unmended backup must not be deleted on failed restore"
        );
        assert_eq!(std::fs::read(&aside_fs).unwrap(), b"original-data");
    }

    #[test]
    fn validate_csv_null_regex_compatibility() {
        // Default writer nullValue "" does not match ^NA$.
        assert!(
            super::validate_format_partition_options(
                "csv",
                &[],
                &[
                    ("nullValue".into(), "".into()),
                    ("nullRegex".into(), "^NA$".into()),
                ],
                &[("nullValue".into(), "".into())],
            )
            .is_err()
        );

        // Writer nullValue "NA" matches ^NA$.
        assert!(
            super::validate_format_partition_options(
                "csv",
                &[],
                &[
                    ("nullValue".into(), "".into()),
                    ("nullRegex".into(), "^NA$".into()),
                ],
                &[("nullValue".into(), "NA".into())],
            )
            .is_ok()
        );

        // Regex that matches empty string allows default writer nullValue "".
        assert!(
            super::validate_format_partition_options(
                "csv",
                &[],
                &[
                    ("nullValue".into(), "".into()),
                    ("nullRegex".into(), "^$|^NA$".into()),
                ],
                &[("nullValue".into(), "".into())],
            )
            .is_ok()
        );

        // Setting both non-empty nullValue and non-empty nullRegex is rejected.
        assert!(
            super::validate_format_partition_options(
                "csv",
                &["1".into()],
                &[
                    ("nullValue".into(), "NA".into()),
                    ("nullRegex".into(), "^NULL$".into()),
                ],
                &[("nullValue".into(), "NA".into())],
            )
            .is_err()
        );

        // Invalid nullRegex is rejected.
        assert!(
            super::validate_format_partition_options(
                "csv",
                &[],
                &[("nullRegex".into(), "[unclosed".into())],
                &[("nullValue".into(), "".into())],
            )
            .is_err()
        );
    }

    #[cfg(unix)]
    #[test]
    fn canonicalize_store_path_resolves_local_symlinks() {
        let temp_dir = tempfile::tempdir().unwrap();
        let target_dir = temp_dir.path().join("p1");
        let link_dir = temp_dir.path().join("p2_link");
        std::fs::create_dir_all(&target_dir).unwrap();
        std::os::unix::fs::symlink(&target_dir, &link_dir).unwrap();

        let target = target_dir.join("table");
        let link = link_dir.join("table");
        assert!(
            super::same_catalog_write_location(target.to_str().unwrap(), link.to_str().unwrap())
                .unwrap()
        );
        assert!(
            !super::same_catalog_write_location(
                target.to_str().unwrap(),
                link_dir.to_str().unwrap()
            )
            .unwrap()
        );

        let store_url = ObjectStoreUrl::parse("file:///").unwrap();
        let target_path = Path::from_filesystem_path(&target_dir).unwrap();
        let link_path = Path::from_filesystem_path(&link_dir).unwrap();

        assert_eq!(
            super::canonicalize_store_path(&store_url, &target_path).unwrap(),
            super::canonicalize_store_path(&store_url, &link_path).unwrap()
        );
        // Non-existent child paths under symlinked directories also canonicalize.
        assert_eq!(
            super::canonicalize_store_path(&store_url, &target_path.join("p=2")).unwrap(),
            super::canonicalize_store_path(&store_url, &link_path.join("p=2")).unwrap()
        );
    }

    #[tokio::test]
    async fn infer_unpartitioned_compression_scans_subdirectories_recursively() {
        let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
        let dir = Path::from("tbl");
        let table_url =
            datafusion::datasource::listing::ListingTableUrl::parse("memory:///tbl/").unwrap();
        store
            .put(
                &Path::from("tbl/sub/part-0.json.gz"),
                b"gzip-bytes".as_slice().into(),
            )
            .await
            .unwrap();
        store
            .put(
                &Path::from("tbl/.hidden/ignored.json"),
                b"hidden".as_slice().into(),
            )
            .await
            .unwrap();
        store
            .put(&Path::from("tbl/empty.json"), b"".as_slice().into())
            .await
            .unwrap();

        let inferred =
            super::infer_unpartitioned_compression(&store, &table_url, &dir, "json", None, false)
                .await
                .unwrap();
        assert_eq!(
            inferred,
            Some(datafusion_common::parsers::CompressionTypeVariant::GZIP)
        );

        let direct_only =
            super::infer_unpartitioned_compression(&store, &table_url, &dir, "json", None, true)
                .await
                .unwrap();
        assert_eq!(direct_only, None);
    }

    fn routed_bucket_store(
        base_store: Arc<dyn ObjectStore>,
        sub_prefix: &str,
        sub_store: Arc<dyn ObjectStore>,
    ) -> Arc<dyn ObjectStore> {
        use datafusion::execution::object_store::ObjectStoreRegistry;
        use sail_common::runtime::RuntimeHandle;
        use sail_common_datafusion::catalog::{
            StorageAccess, StorageCredential, TableStorageCredentials,
        };
        use sail_object_store::{
            DynamicObjectStoreRegistry, ScopedRouteInstall, StorageCredentialFetch,
            StorageRouteTarget, TableOwnerKey, VendedObjectStores, VendedRegistryTarget,
            VendedStoreFactory,
        };
        use url::Url;

        let handle = tokio::runtime::Handle::current();
        let reg = Arc::new(DynamicObjectStoreRegistry::new(RuntimeHandle::new(
            handle.clone(),
            handle,
        )));
        let root_url = Url::parse("s3://my-bucket").unwrap();
        reg.register_store(&root_url, base_store);

        let factory: VendedStoreFactory = Arc::new(move |_| Ok(Arc::clone(&sub_store)));
        let vended = VendedObjectStores::with_factory(
            VendedRegistryTarget::Dynamic(Arc::clone(&reg)),
            factory,
        );
        let creds = TableStorageCredentials {
            credential: StorageCredential::S3 {
                access_key_id: "sub-key".to_string(),
                secret_access_key: "secret".to_string(),
                session_token: None,
                endpoint: None,
            },
            expires_at_ms: None,
            access: StorageAccess::ReadWrite,
        };
        let creds_for_fetch = creds.clone();
        let fetch: StorageCredentialFetch =
            Arc::new(move |_| Box::pin(futures::future::ready(Ok(creds_for_fetch.clone()))));
        vended
            .install_all(
                &TableOwnerKey::new("cat", ["db"], "tbl", false),
                vec![ScopedRouteInstall::new(
                    StorageRouteTarget::new(root_url.clone(), Path::from(sub_prefix)),
                    creds,
                    fetch,
                )],
            )
            .unwrap();
        reg.get_store(&root_url).unwrap()
    }

    #[tokio::test]
    async fn lookup_or_open_store_reuses_routed_store_across_mixed_case_alias_urls() {
        use std::collections::BTreeMap;

        use datafusion::execution::TaskContext;
        use uuid::Uuid;

        let base_store = Arc::new(InMemory::new());
        let sub_store = Arc::new(InMemory::new());
        let routed = routed_bucket_store(
            Arc::clone(&base_store) as Arc<dyn ObjectStore>,
            "relocated",
            Arc::clone(&sub_store) as Arc<dyn ObjectStore>,
        );

        let s3_url = ObjectStoreUrl::parse("s3://my-bucket").unwrap();
        let alias_url = ObjectStoreUrl::parse("s3n://MY-BUCKET").unwrap();
        let other_registered = ObjectStoreUrl::parse("s3://other-bucket").unwrap();
        // `ctx` intentionally has NO object store registered in `RuntimeEnv`, so any fallback to
        // `context.runtime_env().object_store(&alias_url)` would fail unless `stores` reuses `routed`.
        let ctx = TaskContext::default();
        let mut stores = BTreeMap::new();
        stores.insert(s3_url.clone(), Arc::clone(&routed));

        // 1. `ensure_store` caches the physical match under `alias_url`.
        let ensured = super::ensure_store(&ctx, &mut stores, &alias_url).unwrap();
        assert!(Arc::ptr_eq(&ensured, &routed));
        stores.remove(&alias_url);

        // 2. `resolve_effective_store` reuses `stores` even when `table_store_url` is a different bucket.
        let dummy_other: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let (resolved_store, resolved_url) = super::resolve_effective_store(
            &dummy_other,
            &other_registered,
            &stores,
            &ctx,
            alias_url.clone(),
        )
        .unwrap();
        assert!(Arc::ptr_eq(&resolved_store, &routed));
        assert_eq!(resolved_url, alias_url);

        // 3. `stage_aside_blockers_by_store` & `restore_moved_aside_by_store` reuse `routed` for `alias_url`.
        sub_store
            .put(&Path::from("relocated/p=2"), b"blocker".as_slice().into())
            .await
            .unwrap();
        let mut old_files = BTreeMap::new();
        old_files.insert(alias_url.clone(), vec![Path::from("relocated/p=2")]);
        let destinations = vec![(
            alias_url.clone(),
            Path::from("relocated/p=2/part-0.parquet"),
        )];
        let moved = super::stage_aside_blockers_by_store(
            &stores,
            &ctx,
            &s3_url,
            &Path::from("warehouse/tbl"),
            &Uuid::from_u128(7),
            true,
            &destinations,
            &mut old_files,
        )
        .await
        .unwrap();
        let aside_entries = moved.get(&alias_url).unwrap();
        assert_eq!(aside_entries.len(), 1);
        assert_eq!(aside_entries[0].0, Path::from("relocated/p=2"));
        assert!(
            aside_entries[0]
                .1
                .as_ref()
                .starts_with("relocated/_staged-")
        );
        assert!(sub_store.head(&Path::from("relocated/p=2")).await.is_err());
        assert!(sub_store.head(&aside_entries[0].1).await.is_ok());

        super::restore_moved_aside_by_store(&stores, &ctx, &destinations, moved)
            .await
            .unwrap();
        assert!(sub_store.head(&Path::from("relocated/p=2")).await.is_ok());

        // 4. `delete_objects_by_store` reuses `routed` for `alias_url`.
        let mut to_delete = BTreeMap::new();
        to_delete.insert(alias_url, vec![Path::from("relocated/p=2")]);
        super::delete_objects_by_store(&stores, &ctx, &to_delete)
            .await
            .unwrap();
        assert!(sub_store.head(&Path::from("relocated/p=2")).await.is_err());
    }

    #[tokio::test]
    async fn stage_aside_blockers_leaves_old_file_when_same_dir_rename_is_not_supported() {
        use std::collections::BTreeMap;
        use std::fmt;

        use async_trait::async_trait;
        use datafusion::execution::TaskContext;
        use futures::stream::BoxStream;
        use object_store::{
            CopyOptions, GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta,
            PutMultipartOptions, PutOptions, PutPayload, PutResult,
        };
        use uuid::Uuid;

        #[derive(Debug)]
        struct NoCopyStore(InMemory);

        impl fmt::Display for NoCopyStore {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                write!(f, "NoCopyStore({})", self.0)
            }
        }

        #[async_trait]
        impl ObjectStore for NoCopyStore {
            async fn put_opts(
                &self,
                location: &Path,
                payload: PutPayload,
                opts: PutOptions,
            ) -> object_store::Result<PutResult> {
                self.0.put_opts(location, payload, opts).await
            }

            async fn put_multipart_opts(
                &self,
                location: &Path,
                opts: PutMultipartOptions,
            ) -> object_store::Result<Box<dyn MultipartUpload>> {
                self.0.put_multipart_opts(location, opts).await
            }

            async fn get_opts(
                &self,
                location: &Path,
                options: GetOptions,
            ) -> object_store::Result<GetResult> {
                self.0.get_opts(location, options).await
            }

            fn delete_stream(
                &self,
                locations: BoxStream<'static, object_store::Result<Path>>,
            ) -> BoxStream<'static, object_store::Result<Path>> {
                self.0.delete_stream(locations)
            }

            fn list(
                &self,
                prefix: Option<&Path>,
            ) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
                self.0.list(prefix)
            }

            async fn list_with_delimiter(
                &self,
                prefix: Option<&Path>,
            ) -> object_store::Result<ListResult> {
                self.0.list_with_delimiter(prefix).await
            }

            async fn copy_opts(
                &self,
                _from: &Path,
                _to: &Path,
                _options: CopyOptions,
            ) -> object_store::Result<()> {
                Err(object_store::Error::NotSupported {
                    source: "rename/copy unsupported".into(),
                })
            }
        }

        let store: Arc<dyn ObjectStore> = Arc::new(NoCopyStore(InMemory::new()));
        store
            .put(&Path::from("relocated/p=2"), b"blocker".as_slice().into())
            .await
            .unwrap();
        let s3_url = ObjectStoreUrl::parse("s3://my-bucket").unwrap();
        let mut stores = BTreeMap::new();
        stores.insert(s3_url.clone(), Arc::clone(&store));

        let mut old_files = BTreeMap::new();
        old_files.insert(s3_url.clone(), vec![Path::from("relocated/p=2")]);
        let destinations = vec![(s3_url.clone(), Path::from("relocated/p=2/part-0.parquet"))];
        let moved = super::stage_aside_blockers_by_store(
            &stores,
            &TaskContext::default(),
            &s3_url,
            &Path::from("warehouse/tbl"),
            &Uuid::from_u128(9),
            true,
            &destinations,
            &mut old_files,
        )
        .await
        .unwrap();
        assert!(moved.is_empty());
        assert_eq!(
            old_files.get(&s3_url).unwrap(),
            &vec![Path::from("relocated/p=2")]
        );
    }

    #[tokio::test]
    async fn publish_object_to_store_falls_back_to_stream_copy_across_vended_routes() {
        let base_store = Arc::new(InMemory::new());
        let sub_store = Arc::new(InMemory::new());
        let routed = routed_bucket_store(
            Arc::clone(&base_store) as Arc<dyn ObjectStore>,
            "relocated/p=2",
            Arc::clone(&sub_store) as Arc<dyn ObjectStore>,
        );
        let s3_url = ObjectStoreUrl::parse("s3://my-bucket").unwrap();
        let alias_url = ObjectStoreUrl::parse("s3n://MY-BUCKET").unwrap();

        for (idx, use_atomic_rename) in [false, true].into_iter().enumerate() {
            let src = Path::from(format!("tbl/._sail_staging/part-{idx}.csv"));
            let dst = Path::from(format!("relocated/p=2/part-{idx}.csv"));
            base_store
                .put(&src, b"1,routed\n".as_slice().into())
                .await
                .unwrap();

            let outcome = publish_object_to_store(
                &routed,
                &s3_url,
                &src,
                &routed,
                &alias_url,
                &dst,
                use_atomic_rename,
            )
            .await
            .unwrap();
            assert_eq!(outcome, PublishMoveOutcome::Copied);
            assert!(
                base_store.head(&src).await.is_ok(),
                "source must remain until caller deletes it after recording rollback tracking"
            );
            let copied = sub_store.get(&dst).await.unwrap().bytes().await.unwrap();
            assert_eq!(copied.as_ref(), b"1,routed\n");
        }
    }

    #[tokio::test]
    async fn distinct_vended_routing_store_is_not_shadowed_by_alias_reuse() {
        use std::collections::BTreeMap;

        use datafusion::execution::TaskContext;
        use datafusion::execution::object_store::ObjectStoreRegistry;
        use datafusion::execution::runtime_env::RuntimeEnvBuilder;
        use datafusion::prelude::SessionConfig;
        use sail_common::runtime::RuntimeHandle;
        use sail_common_datafusion::catalog::{
            StorageAccess, StorageCredential, TableStorageCredentials,
        };
        use sail_object_store::{
            DynamicObjectStoreRegistry, ScopedRouteInstall, StorageCredentialFetch,
            StorageRouteTarget, TableOwnerKey, VendedObjectStores, VendedRegistryTarget,
            VendedStoreFactory,
        };
        use url::Url;

        let handle = tokio::runtime::Handle::current();
        let reg = Arc::new(DynamicObjectStoreRegistry::new(RuntimeHandle::new(
            handle.clone(),
            handle,
        )));
        let abfs_root = Url::parse("abfs://cont@acct.dfs.core.windows.net").unwrap();
        let wasb_root = Url::parse("wasb://cont@acct.blob.core.windows.net").unwrap();
        let abfs_base: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let wasb_base: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        reg.register_store(&abfs_root, Arc::clone(&abfs_base));
        reg.register_store(&wasb_root, Arc::clone(&wasb_base));

        let abfs_vended_sub: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let wasb_vended_sub: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let abfs_sub_for_factory = Arc::clone(&abfs_vended_sub);
        let wasb_sub_for_factory = Arc::clone(&wasb_vended_sub);
        let factory: VendedStoreFactory = Arc::new(move |req| {
            if req.location.scheme().starts_with("wasb") {
                Ok(Arc::clone(&wasb_sub_for_factory))
            } else {
                Ok(Arc::clone(&abfs_sub_for_factory))
            }
        });
        let vended = Arc::new(VendedObjectStores::with_factory(
            VendedRegistryTarget::Dynamic(Arc::clone(&reg)),
            factory,
        ));

        let runtime_env = RuntimeEnvBuilder::new()
            .with_object_store_registry(Arc::clone(&reg) as Arc<dyn ObjectStoreRegistry>)
            .build_arc()
            .unwrap();
        let session_config = SessionConfig::new().with_extension(Arc::clone(&vended));
        let ctx = TaskContext::new(
            None,
            "s1".to_string(),
            session_config,
            std::collections::HashMap::new(),
            std::collections::HashMap::new(),
            std::collections::HashMap::new(),
            std::collections::HashMap::new(),
            runtime_env,
        );

        let make_install = |target: StorageRouteTarget| {
            let creds = TableStorageCredentials {
                credential: StorageCredential::AzureSas {
                    token: "sv=2022-11-02&sig=test".to_string(),
                },
                expires_at_ms: None,
                access: StorageAccess::ReadWrite,
            };
            let creds_clone = creds.clone();
            let fetch: StorageCredentialFetch =
                Arc::new(move |_| Box::pin(futures::future::ready(Ok(creds_clone.clone()))));
            ScopedRouteInstall::new(target, creds, fetch)
        };

        let abfs_url = ObjectStoreUrl::parse("abfs://cont@acct.dfs.core.windows.net").unwrap();
        let abfss_url = ObjectStoreUrl::parse("abfss://cont@acct.dfs.core.windows.net").unwrap();
        let wasbs_url = ObjectStoreUrl::parse("wasbs://cont@acct.blob.core.windows.net").unwrap();

        // Install a vended route ONLY on `abfs://...`.
        vended
            .install_all(
                &TableOwnerKey::new("cat", ["db"], "tbl", false),
                vec![make_install(StorageRouteTarget::new(
                    abfs_root.clone(),
                    Path::from("tbl"),
                ))],
            )
            .unwrap();
        let abfs_routed = reg.get_store(&abfs_root).unwrap();
        let mut stores = BTreeMap::new();
        stores.insert(abfs_url.clone(), Arc::clone(&abfs_routed));

        // Unrouted alias `wasbs://...` still reuses `abfs_routed`.
        assert!(!super::has_distinct_vended_routing_store(
            &ctx, &abfs_url, &wasbs_url
        ));
        let (eff_store, eff_url) = super::resolve_effective_store(
            &abfs_routed,
            &abfs_url,
            &stores,
            &ctx,
            wasbs_url.clone(),
        )
        .unwrap();
        assert!(Arc::ptr_eq(&eff_store, &abfs_routed));
        assert_eq!(eff_url, abfs_url);
        assert!(Arc::ptr_eq(
            &super::lookup_or_open_store(&stores, &ctx, &wasbs_url).unwrap(),
            &abfs_routed
        ));

        // Install an explicit vended route on the distinct alias key `wasb://...`.
        let ext_part_owner = TableOwnerKey::new("cat", ["db"], "ext_part", false);
        vended
            .install_all(
                &ext_part_owner,
                vec![make_install(StorageRouteTarget::new(
                    wasb_root.clone(),
                    Path::from("relocated"),
                ))],
            )
            .unwrap();
        let wasb_routed = reg.get_store(&wasb_root).unwrap();
        assert!(!Arc::ptr_eq(&abfs_routed, &wasb_routed));

        // Same canonical_storage_key (`abfs` vs `abfss`) is NOT distinct; `wasbs` IS distinct.
        assert!(!super::has_distinct_vended_routing_store(
            &ctx, &abfs_url, &abfss_url
        ));
        assert!(super::has_distinct_vended_routing_store(
            &ctx, &abfs_url, &wasbs_url
        ));

        let opened = super::lookup_or_open_store(&stores, &ctx, &wasbs_url).unwrap();
        assert!(Arc::ptr_eq(&opened, &wasb_routed));
        let (eff_store, eff_url) = super::resolve_effective_store(
            &abfs_routed,
            &abfs_url,
            &stores,
            &ctx,
            wasbs_url.clone(),
        )
        .unwrap();
        assert!(Arc::ptr_eq(&eff_store, &wasb_routed));
        assert_eq!(eff_url, wasbs_url);

        // Publishing from `abfs_routed` to `eff_store` streams through `wasb_routed`'s vended store.
        let src = Path::from("tbl/._sail_staging/part-0.csv");
        let dst = Path::from("relocated/part-0.csv");
        abfs_vended_sub
            .put(&src, b"1,vended\n".as_slice().into())
            .await
            .unwrap();
        let outcome = publish_object_to_store(
            &abfs_routed,
            &abfs_url,
            &src,
            &eff_store,
            &eff_url,
            &dst,
            true,
        )
        .await
        .unwrap();
        assert_eq!(outcome, PublishMoveOutcome::Copied);
        assert_eq!(
            wasb_vended_sub
                .get(&dst)
                .await
                .unwrap()
                .bytes()
                .await
                .unwrap()
                .as_ref(),
            b"1,vended\n"
        );

        // Removing the distinct alias route leaves the emptied `PrefixRoutingObjectStore` in
        // `StoreMap` / the registry, while `has_distinct_vended_routing_store` returns `false`
        // and alias reuse onto `table_store` (`abfs_routed`) is restored.
        vended.remove(&ext_part_owner);
        let emptied = reg.get_store(&wasb_root).unwrap();
        assert!(Arc::ptr_eq(&emptied, &wasb_routed));
        assert!(!vended.has_routing_store(&wasb_root));
        assert!(!super::has_distinct_vended_routing_store(
            &ctx, &abfs_url, &wasbs_url
        ));
        let (eff_store, eff_url) = super::resolve_effective_store(
            &abfs_routed,
            &abfs_url,
            &stores,
            &ctx,
            wasbs_url.clone(),
        )
        .unwrap();
        assert!(Arc::ptr_eq(&eff_store, &abfs_routed));
        assert_eq!(eff_url, abfs_url);
        assert!(Arc::ptr_eq(
            &super::lookup_or_open_store(&stores, &ctx, &wasbs_url).unwrap(),
            &abfs_routed
        ));
    }
}
