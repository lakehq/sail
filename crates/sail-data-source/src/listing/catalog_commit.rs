// SPDX-License-Identifier: Apache-2.0

use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::Arc;

use datafusion::datasource::listing::ListingTableUrl;
use datafusion::execution::TaskContext;
use datafusion::execution::object_store::ObjectStoreUrl;
use datafusion_common::{DataFusionError, Result, exec_datafusion_err, exec_err, internal_err};
use futures::{StreamExt, TryStreamExt, stream};
use object_store::buffered::BufWriter;
use object_store::path::{Path, PathPart};
use object_store::{ObjectStore, ObjectStoreExt};
use percent_encoding::percent_decode_str;
use sail_catalog::error::CatalogError;
use sail_catalog::manager::CatalogManager;
use sail_catalog::provider::{
    CatalogFilePartition, CreateFilePartitionOptions, CreateTableOptions,
};
use sail_common_datafusion::datasource::CatalogFileCommit;
use sail_common_datafusion::error::CommitStateUnknownError;
use sail_common_datafusion::extension::SessionExtensionAccessor;
use tokio::io::AsyncWriteExt;
use url::{Position, Url};

use crate::listing::commit::FileWriteOverwriteMode;
use crate::listing::staging::is_staged_name;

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
    /// Deferred Hive-style table replacement to run after publishing and before deleting old files.
    pub replace_table: Option<(Vec<String>, CreateTableOptions)>,
    /// New partitions to register in the catalog.
    pub to_create: Vec<CreateFilePartitionOptions>,
    /// Existing partitions to drop from the catalog.
    pub to_drop: Vec<Vec<String>>,
    pub catalog_table: Vec<String>,
}

pub(crate) fn is_staged_object(location: &Path) -> bool {
    location.filename().is_some_and(is_staged_name)
        || location
            .parts()
            .any(|part| part.as_ref().starts_with("._sail_staging_"))
}

pub(crate) fn is_commit_state_unknown(error: &DataFusionError) -> bool {
    matches!(error, DataFusionError::External(e) if e.is::<CommitStateUnknownError>())
}

fn ensure_store(
    context: &TaskContext,
    stores: &mut BTreeMap<ObjectStoreUrl, Arc<dyn ObjectStore>>,
    store_url: &ObjectStoreUrl,
) -> Result<Arc<dyn ObjectStore>> {
    if let Some(store) = stores.get(store_url) {
        return Ok(Arc::clone(store));
    }
    let store = context.runtime_env().object_store(store_url)?;
    stores.insert(store_url.clone(), Arc::clone(&store));
    Ok(store)
}

/// Canonical `(scheme, authority)` identity for comparing whether two object store URLs
/// target the same physical bucket/container (for example `s3://bucket` and `s3a://bucket`).
pub(crate) fn canonical_store_identity(url: &ObjectStoreUrl) -> (String, String) {
    let parsed: &Url = url.as_ref();
    let scheme = parsed.scheme().to_ascii_lowercase();
    let canonical_scheme = match scheme.as_str() {
        "s3" | "s3a" | "s3n" => "s3".to_string(),
        "gs" | "gcs" => "gs".to_string(),
        "abfs" | "abfss" => "abfss".to_string(),
        _ => scheme,
    };
    let authority = parsed.authority().to_ascii_lowercase();
    (canonical_scheme, authority)
}

/// Returns whether two object store URLs refer to the same physical store/bucket.
pub(crate) fn same_physical_store(a: &ObjectStoreUrl, b: &ObjectStoreUrl) -> bool {
    a == b || canonical_store_identity(a) == canonical_store_identity(b)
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
    let success_file = success_file_name.map(|name| table_path.clone().join(name));
    let mut stores: BTreeMap<ObjectStoreUrl, Arc<dyn ObjectStore>> = BTreeMap::new();
    let table_store = ensure_store(context, &mut stores, table_store_url)?;
    let expected_partition_options = if config.write_format.eq_ignore_ascii_case("csv") {
        config.write_options.clone()
    } else {
        vec![]
    };

    if let Some(replace_json) = &config.replace_table_json {
        let create_options: CreateTableOptions = serde_json::from_str(replace_json)
            .map_err(|e| exec_datafusion_err!("invalid table replacement options: {e}"))?;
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
        let mut old_files = BTreeMap::new();
        let mut has_success_file = false;
        if overwrite.is_overwrite() {
            let mut objects = table_store.list(Some(table_path));
            let mut table_old = Vec::new();
            while let Some(object) = objects.try_next().await? {
                if success_file.as_ref() == Some(&object.location) {
                    has_success_file = true;
                } else if !is_staged_object(&object.location)
                    && !own_paths.contains(&object.location)
                {
                    table_old.push(object.location);
                }
            }
            if !table_old.is_empty() {
                old_files.insert(table_store_url.clone(), table_old);
            }
        }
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
            replace_table: Some((config.catalog_table.clone(), create_options)),
            to_create,
            to_drop: vec![],
            catalog_table: config.catalog_table.clone(),
        });
    }

    if config.partition_columns.is_empty() {
        let mut destinations = Vec::with_capacity(rel_files.len());
        let mut own_paths: HashSet<Path> = HashSet::with_capacity(rel_files.len());
        for rel in rel_files {
            let dst = join_raw_path(table_path, rel)?;
            own_paths.insert(dst.clone());
            destinations.push((table_store_url.clone(), dst));
        }
        let mut old_files = BTreeMap::new();
        let mut has_success_file = false;
        if overwrite.is_overwrite() {
            let mut objects = table_store.list(Some(table_path));
            let mut table_old = Vec::new();
            while let Some(object) = objects.try_next().await? {
                if success_file.as_ref() == Some(&object.location) {
                    has_success_file = true;
                } else if !is_staged_object(&object.location)
                    && !own_paths.contains(&object.location)
                {
                    table_old.push(object.location);
                }
            }
            if !table_old.is_empty() {
                old_files.insert(table_store_url.clone(), table_old);
            }
        }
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
        let dir_path = config
            .partition_columns
            .iter()
            .zip(&values)
            .fold(table_path.clone(), |acc, (col, val)| {
                acc.join(format!("{col}={val}"))
            });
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
    let existing = manager
        .list_file_partitions(&config.catalog_table, &all_filter)
        .await
        .map_err(|e| exec_datafusion_err!("{e}"))?
        .unwrap_or_default();
    let existing_by_values: HashMap<Vec<String>, CatalogFilePartition> = existing
        .into_iter()
        .map(|partition| (partition.values.clone(), partition))
        .collect();

    // Validate format, options, and locations before resolving stores or mutating storage.
    let mut resolved_written_dirs: BTreeMap<Vec<String>, (ObjectStoreUrl, Path)> = BTreeMap::new();
    let mut to_create = Vec::new();
    for (values, (default_dir, default_hadoop_location)) in &written_partitions {
        match existing_by_values.get(values) {
            None => {
                if !config.table_options.is_empty() {
                    validate_format_partition_options(
                        &config.write_format,
                        values,
                        &config.table_options,
                        &config.write_options,
                    )?;
                }
                resolved_written_dirs.insert(
                    values.clone(),
                    (table_store_url.clone(), default_dir.clone()),
                );
                to_create.push(CreateFilePartitionOptions {
                    values: values.clone(),
                    location: Some(default_hadoop_location.clone()),
                    expected_options: expected_partition_options.clone(),
                });
            }
            Some(existing_partition) => {
                let existing_format = existing_partition.format.resolve(&config.write_format);
                if !existing_format.eq_ignore_ascii_case(&config.write_format) {
                    return exec_err!(
                        "cannot write {} data into existing partition {:?} with incompatible format '{}'",
                        config.write_format,
                        values,
                        existing_format
                    );
                }
                if existing_format.eq_ignore_ascii_case("csv") {
                    let effective_options = effective_csv_partition_options(
                        &config.table_options,
                        &existing_partition.read_options,
                    );
                    validate_format_partition_options(
                        &config.write_format,
                        values,
                        &effective_options,
                        &config.write_options,
                    )?;
                } else if !config.table_options.is_empty() {
                    validate_format_partition_options(
                        &config.write_format,
                        values,
                        &config.table_options,
                        &config.write_options,
                    )?;
                }
                let Some(location) = &existing_partition.location else {
                    return exec_err!(
                        "cannot write into existing partition {:?} because its catalog storage location is missing",
                        values
                    );
                };
                let resolved_dir = parse_store_and_path(location)?;
                ensure_store(context, &mut stores, &resolved_dir.0)?;
                resolved_written_dirs.insert(values.clone(), resolved_dir);
            }
        }
    }

    let mut to_drop = Vec::new();
    let mut to_drop_set: HashSet<Vec<String>> = HashSet::new();
    if matches!(
        overwrite,
        FileWriteOverwriteMode::Full | FileWriteOverwriteMode::Static { .. }
    ) {
        for values in existing_by_values.keys() {
            if written_partitions.contains_key(values) {
                continue;
            }
            if matches_static_filter(values, &config.static_partition) {
                to_drop.push(values.clone());
                to_drop_set.insert(values.clone());
            }
        }
    }

    // Locations of existing partitions untouched by this write must not be overwritten or shared.
    let mut protected_dirs: HashMap<(String, String), Vec<Path>> = HashMap::new();
    let mut active_owners: HashMap<((String, String), Path), Vec<String>> = HashMap::new();
    for (values, existing_partition) in &existing_by_values {
        if written_partitions.contains_key(values) || to_drop_set.contains(values) {
            continue;
        }
        let Some(location) = &existing_partition.location else {
            continue;
        };
        let (store_url, dir_path) = parse_store_and_path(location)?;
        let store_id = canonical_store_identity(&store_url);
        active_owners
            .entry((store_id.clone(), dir_path.clone()))
            .or_insert_with(|| values.clone());
        protected_dirs.entry(store_id).or_default().push(dir_path);
    }

    // Reject writes whose resolved destination directory is already owned by another partition.
    let mut claimed_destinations: HashMap<((String, String), Path), Vec<String>> =
        HashMap::with_capacity(resolved_written_dirs.len());
    for (values, (dest_store_url, dest_dir)) in &resolved_written_dirs {
        let key = (canonical_store_identity(dest_store_url), dest_dir.clone());
        if let Some(owner) = active_owners.get(&key) {
            return exec_err!(
                "cannot write partition {:?} to location '{}/{}' because it is already owned by partition {:?}",
                values,
                dest_store_url.as_str().trim_end_matches('/'),
                dest_dir,
                owner
            );
        }
        if let Some(other) = claimed_destinations.insert(key, values.clone()) {
            return exec_err!(
                "cannot write partitions {:?} and {:?} to the same location '{}/{}'",
                other,
                values,
                dest_store_url.as_str().trim_end_matches('/'),
                dest_dir
            );
        }
    }

    // On multipart object stores, relocating a partition to a custom location completes the
    // upload at the default table path before copying and deleting it. Reject relocation if
    // that temporary path falls inside a directory owned by another partition.
    if is_multipart_publisher {
        for (values, (default_dir, _)) in &written_partitions {
            let Some((dest_store_url, dest_dir)) = resolved_written_dirs.get(values) else {
                continue;
            };
            if same_physical_store(dest_store_url, table_store_url) && dest_dir == default_dir {
                continue;
            }
            if let Some(dirs) = protected_dirs.get(&table_store_id)
                && dirs
                    .iter()
                    .any(|protected_dir| is_under_prefix(default_dir, protected_dir))
            {
                return exec_err!(
                    "cannot relocate multipart upload for partition {:?} because its default path \
                    '{}/{}' falls inside another partition location",
                    values,
                    table_store_url.as_str().trim_end_matches('/'),
                    default_dir
                );
            }
            for (other_values, (other_store_url, other_dir)) in &resolved_written_dirs {
                if other_values != values
                    && same_physical_store(other_store_url, table_store_url)
                    && is_under_prefix(default_dir, other_dir)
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
    }

    let mut destinations = Vec::with_capacity(file_partition_values.len());
    let mut own_by_store: HashMap<(String, String), HashSet<Path>> = HashMap::new();
    for (values, filename) in file_partition_values {
        let Some((dest_store_url, dest_dir)) = resolved_written_dirs.get(&values) else {
            return internal_err!("missing resolved destination for partition {:?}", values);
        };
        let dest_path = join_raw_path(dest_dir, filename)?;
        own_by_store
            .entry(canonical_store_identity(dest_store_url))
            .or_default()
            .insert(dest_path.clone());
        destinations.push((dest_store_url.clone(), dest_path));
    }

    let mut old_files: BTreeMap<ObjectStoreUrl, Vec<Path>> = BTreeMap::new();
    let mut has_success_file = false;
    if overwrite.is_overwrite() {
        let mut dirs_to_clear: BTreeMap<((String, String), Path), ObjectStoreUrl> = BTreeMap::new();
        let mut insert_clear_dir = |store_url: ObjectStoreUrl, dir: Path| {
            let key = (canonical_store_identity(&store_url), dir);
            dirs_to_clear.entry(key).or_insert(store_url);
        };
        match overwrite {
            FileWriteOverwriteMode::None => {}
            FileWriteOverwriteMode::Dynamic => {
                for (store_url, dir) in resolved_written_dirs.values() {
                    insert_clear_dir(store_url.clone(), dir.clone());
                }
            }
            FileWriteOverwriteMode::Static { prefix } => {
                for (store_url, dir) in resolved_written_dirs.values() {
                    insert_clear_dir(store_url.clone(), dir.clone());
                }
                for dropped in &to_drop {
                    if let Some(existing_partition) = existing_by_values.get(dropped)
                        && let Some(location) = &existing_partition.location
                    {
                        let (store_url, dir) = parse_store_and_path(location)?;
                        insert_clear_dir(store_url, dir);
                    }
                }
                if !is_full_static || written_partitions.is_empty() {
                    let static_target = if prefix.as_ref().is_empty() {
                        table_path.clone()
                    } else {
                        join_raw_path(table_path, prefix.as_ref())?
                    };
                    insert_clear_dir(table_store_url.clone(), static_target);
                }
            }
            FileWriteOverwriteMode::Full => {
                insert_clear_dir(table_store_url.clone(), table_path.clone());
                for (store_url, dir) in resolved_written_dirs.values() {
                    insert_clear_dir(store_url.clone(), dir.clone());
                }
                for dropped in &to_drop {
                    if let Some(existing_partition) = existing_by_values.get(dropped)
                        && let Some(location) = &existing_partition.location
                    {
                        let (store_url, dir) = parse_store_and_path(location)?;
                        insert_clear_dir(store_url, dir);
                    }
                }
            }
        }

        let mut seen_old: HashMap<(String, String), HashSet<Path>> = HashMap::new();
        for ((store_id, dir), store_url) in dirs_to_clear {
            let store = ensure_store(context, &mut stores, &store_url)?;
            let own = own_by_store.get(&store_id);
            let protected = protected_dirs.get(&store_id);
            let seen = seen_old.entry(store_id.clone()).or_default();
            let is_table_root_full = matches!(overwrite, FileWriteOverwriteMode::Full)
                && same_physical_store(&store_url, table_store_url)
                && &dir == table_path;

            let mut objects = store.list(Some(&dir));
            while let Some(object) = objects.try_next().await? {
                if is_table_root_full && success_file.as_ref() == Some(&object.location) {
                    has_success_file = true;
                    continue;
                }
                if is_staged_object(&object.location) {
                    continue;
                }
                if own.is_some_and(|set| set.contains(&object.location)) {
                    continue;
                }
                if protected.is_some_and(|dirs| {
                    dirs.iter().any(|protected_dir| {
                        protected_dir == &dir
                            || (is_under_prefix(protected_dir, &dir)
                                && is_under_prefix(&object.location, protected_dir))
                    })
                }) {
                    continue;
                }
                if seen.insert(object.location.clone()) {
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
    prepared: &PreparedCatalogCommit,
) -> Result<()> {
    if let Some((table, options)) = &prepared.replace_table {
        let manager = context.extension::<CatalogManager>()?;
        manager
            .create_table(table, options.clone())
            .await
            .map_err(|e| match e {
                CatalogError::CommitStateUnknown(err) => DataFusionError::External(Box::new(err)),
                other => exec_datafusion_err!("{other}"),
            })?;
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
            .create_file_partitions(&prepared.catalog_table, prepared.to_create.clone(), true)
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

pub(crate) async fn delete_objects_by_store(
    stores: &BTreeMap<ObjectStoreUrl, Arc<dyn ObjectStore>>,
    context: &TaskContext,
    objects: &BTreeMap<ObjectStoreUrl, Vec<Path>>,
) -> Result<()> {
    for (store_url, paths) in objects {
        if paths.is_empty() {
            continue;
        }
        let store = match stores.get(store_url) {
            Some(store) => Arc::clone(store),
            None => context.runtime_env().object_store(store_url)?,
        };
        delete_store_paths(&store, paths.clone()).await?;
    }
    Ok(())
}

pub(crate) async fn delete_store_paths(
    store: &Arc<dyn ObjectStore>,
    paths: Vec<Path>,
) -> Result<()> {
    if paths.is_empty() {
        return Ok(());
    }
    let delete_stream = stream::iter(paths.into_iter().map(Ok));
    store
        .delete_stream(Box::pin(delete_stream))
        .try_for_each(|_| futures::future::ready(Ok(())))
        .await?;
    Ok(())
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
    if same_physical_store(source_store_url, dest_store_url) {
        if src == dst {
            return Ok(PublishMoveOutcome::Renamed);
        }
        if use_atomic_rename {
            match source_store.rename(src, dst).await {
                Ok(()) => Ok(PublishMoveOutcome::Renamed),
                Err(
                    object_store::Error::NotSupported { .. }
                    | object_store::Error::NotImplemented { .. },
                ) => {
                    source_store.copy(src, dst).await?;
                    Ok(PublishMoveOutcome::Copied)
                }
                Err(e) => Err(e.into()),
            }
        } else {
            source_store.copy(src, dst).await?;
            Ok(PublishMoveOutcome::Copied)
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
        Err(object_store::Error::NotFound { .. }) => Ok(false),
        Err(err) => Err(err.into()),
    }
}

async fn stream_copy_across_stores(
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
        if let Some((_, existing)) = effective
            .iter_mut()
            .find(|(k, _)| k.eq_ignore_ascii_case(key))
        {
            *existing = value.clone();
        } else {
            effective.push((key.clone(), value.clone()));
        }
    }
    effective
}

fn validate_format_partition_options(
    format: &str,
    values: &[String],
    partition_options: &[(String, String)],
    write_options: &[(String, String)],
) -> Result<()> {
    if partition_options.is_empty() {
        return Ok(());
    }
    for (key, expected) in partition_options {
        let actual = write_options
            .iter()
            .find(|(k, _)| k.eq_ignore_ascii_case(key))
            .map(|(_, v)| v.as_str());
        let matches =
            if key.eq_ignore_ascii_case("header") || key.eq_ignore_ascii_case("compression") {
                actual.is_some_and(|v| v.trim().eq_ignore_ascii_case(expected.trim()))
            } else {
                actual == Some(expected.as_str())
            };
        if !matches {
            return exec_err!(
                "cannot write {format} data into partition {:?} with incompatible option '{}' \
                (partition expects '{}', writer uses '{}')",
                values,
                key,
                expected,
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
            let expected_prefix = PathPart::from(format!("{column}="));
            let raw_value = if let Some(rest) = segment.strip_prefix(expected_prefix.as_ref()) {
                rest
            } else if let Some((_, rest)) = segment.split_once('=') {
                rest
            } else {
                return internal_err!(
                    "invalid Hive partition segment '{segment}' in '{partition_path}'"
                );
            };
            let decoded = percent_decode_str(raw_value).decode_utf8().map_err(|e| {
                exec_datafusion_err!("invalid UTF-8 in partition segment '{segment}': {e}")
            })?;
            Ok(decoded.into_owned())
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

fn matches_static_filter(values: &[String], filter: &[Option<String>]) -> bool {
    values.len() == filter.len()
        && filter
            .iter()
            .zip(values)
            .all(|(expected, actual)| expected.as_ref().is_none_or(|v| v == actual))
}

fn is_under_prefix(path: &Path, prefix: &Path) -> bool {
    path == prefix || path.prefix_match(prefix).is_some()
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
        let parsed = parse_partition_values("a=b=west/x%2Fy=z=1%2F2=3", &cols).unwrap();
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
    fn same_physical_store_normalizes_s3_and_gcs_aliases() {
        let s3 = ObjectStoreUrl::parse("s3://my-bucket").unwrap();
        let s3a = ObjectStoreUrl::parse("s3a://my-bucket").unwrap();
        let s3n = ObjectStoreUrl::parse("s3n://MY-BUCKET").unwrap();
        let other = ObjectStoreUrl::parse("s3://other-bucket").unwrap();
        assert!(same_physical_store(&s3, &s3a));
        assert!(same_physical_store(&s3, &s3n));
        assert!(!same_physical_store(&s3, &other));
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
}
