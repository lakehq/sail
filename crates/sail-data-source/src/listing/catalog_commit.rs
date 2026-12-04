// SPDX-License-Identifier: Apache-2.0

use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::Arc;

use datafusion::datasource::listing::ListingTableUrl;
use datafusion::execution::TaskContext;
use datafusion::execution::object_store::ObjectStoreUrl;
use datafusion_common::{Result, exec_datafusion_err, exec_err, internal_err};
use futures::{TryStreamExt, stream};
use object_store::path::{Path, PathPart};
use object_store::{ObjectStore, ObjectStoreExt};
use percent_encoding::percent_decode_str;
use sail_catalog::manager::CatalogManager;
use sail_catalog::provider::{
    CatalogFilePartition, CreateFilePartitionOptions, CreateTableOptions,
};
use sail_common_datafusion::datasource::CatalogFileCommit;
use sail_common_datafusion::extension::SessionExtensionAccessor;
use url::{Position, Url};

use crate::listing::commit::FileWriteOverwriteMode;
use crate::listing::staging::is_staged_name;

/// The resolved file destinations, cleanup targets, and catalog metadata mutations
/// computed before a listing file write publishes or deletes any objects.
#[derive(Debug, Clone)]
pub(crate) struct PreparedCatalogCommit {
    /// Final `(store_url, object_path)` for each staged file, aligned 1-to-1 with input `rel_files`.
    pub destinations: Vec<(ObjectStoreUrl, Path)>,
    /// Existing objects to delete after all new files are published, grouped by store URL.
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

/// Resolves registered partition destinations, validates existing partition formats,
/// and computes overwrite cleanup targets before any files are published or deleted.
pub(crate) async fn prepare_catalog_commit(
    context: &TaskContext,
    config: &CatalogFileCommit,
    table_store_url: &ObjectStoreUrl,
    table_path: &Path,
    overwrite: &FileWriteOverwriteMode,
    rel_files: &[String],
    success_file_name: Option<&str>,
) -> Result<PreparedCatalogCommit> {
    let parsed_table_url = Url::parse(&config.table_url)
        .map_err(|e| exec_datafusion_err!("invalid table URL {}: {e}", config.table_url))?;
    let table_origin = &parsed_table_url[..Position::BeforePath];
    let success_file = success_file_name.map(|name| table_path.clone().join(name));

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
            let table_store = context.runtime_env().object_store(table_store_url)?;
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
            })
            .collect();
        return Ok(PreparedCatalogCommit {
            destinations,
            old_files,
            has_success_file,
            replace_table: Some((config.catalog_table.clone(), create_options)),
            to_create,
            to_drop: vec![],
            catalog_table: config.catalog_table.clone(),
        });
    }

    if config.partition_columns.is_empty() {
        let destinations = rel_files
            .iter()
            .map(|rel| Ok((table_store_url.clone(), join_raw_path(table_path, rel)?)))
            .collect::<Result<Vec<_>>>()?;
        return Ok(PreparedCatalogCommit {
            destinations,
            old_files: BTreeMap::new(),
            has_success_file: false,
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

    // Validate format compatibility and resolve target directories before any mutation.
    let mut resolved_written_dirs: HashMap<Vec<String>, (ObjectStoreUrl, Path)> =
        HashMap::with_capacity(written_partitions.len());
    let mut to_create = Vec::new();
    for (values, (default_dir, default_hadoop_location)) in &written_partitions {
        match existing_by_values.get(values) {
            None => {
                resolved_written_dirs.insert(
                    values.clone(),
                    (table_store_url.clone(), default_dir.clone()),
                );
                to_create.push(CreateFilePartitionOptions {
                    values: values.clone(),
                    location: Some(default_hadoop_location.clone()),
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
                let resolved_dir = match &existing_partition.location {
                    Some(location) => parse_store_and_path(location)?,
                    None => (table_store_url.clone(), default_dir.clone()),
                };
                resolved_written_dirs.insert(values.clone(), resolved_dir);
            }
        }
    }

    let mut destinations = Vec::with_capacity(file_partition_values.len());
    let mut own_by_store: HashMap<ObjectStoreUrl, HashSet<Path>> = HashMap::new();
    for (values, filename) in file_partition_values {
        let Some((dest_store_url, dest_dir)) = resolved_written_dirs.get(&values) else {
            return internal_err!("missing resolved destination for partition {:?}", values);
        };
        let dest_path = join_raw_path(dest_dir, filename)?;
        own_by_store
            .entry(dest_store_url.clone())
            .or_default()
            .insert(dest_path.clone());
        destinations.push((dest_store_url.clone(), dest_path));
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

    // Locations of existing partitions untouched by this write must not be deleted.
    let mut protected_dirs: HashMap<ObjectStoreUrl, Vec<Path>> = HashMap::new();
    for (values, existing_partition) in &existing_by_values {
        if written_partitions.contains_key(values) || to_drop_set.contains(values) {
            continue;
        }
        let location = match &existing_partition.location {
            Some(location) => parse_store_and_path(location)?,
            None => {
                let default_dir = config
                    .partition_columns
                    .iter()
                    .zip(values)
                    .fold(table_path.clone(), |acc, (col, val)| {
                        acc.join(format!("{col}={val}"))
                    });
                (table_store_url.clone(), default_dir)
            }
        };
        protected_dirs
            .entry(location.0)
            .or_default()
            .push(location.1);
    }

    let mut old_files: BTreeMap<ObjectStoreUrl, Vec<Path>> = BTreeMap::new();
    let mut has_success_file = false;
    if overwrite.is_overwrite() {
        // Track `(store_url, dir, is_static_prefix_dir)` so an untouched partition
        // sharing a static prefix directory is not cleared while a touched partition
        // whose own directory sits inside an ancestor partition is still cleared.
        let mut dirs_to_clear: BTreeMap<(ObjectStoreUrl, Path), bool> = BTreeMap::new();
        let mut add_dir = |key: (ObjectStoreUrl, Path), is_static_prefix: bool| {
            dirs_to_clear
                .entry(key)
                .and_modify(|existing| *existing &= is_static_prefix)
                .or_insert(is_static_prefix);
        };
        match overwrite {
            FileWriteOverwriteMode::None => {}
            FileWriteOverwriteMode::Dynamic => {
                for dest in resolved_written_dirs.values() {
                    add_dir(dest.clone(), false);
                }
            }
            FileWriteOverwriteMode::Static { prefix } => {
                for dest in resolved_written_dirs.values() {
                    add_dir(dest.clone(), false);
                }
                for dropped in &to_drop {
                    if let Some(existing_partition) = existing_by_values.get(dropped)
                        && let Some(location) = &existing_partition.location
                    {
                        add_dir(parse_store_and_path(location)?, false);
                    }
                }
                if !is_full_static || written_partitions.is_empty() {
                    let static_target = if prefix.as_ref().is_empty() {
                        table_path.clone()
                    } else {
                        join_raw_path(table_path, prefix.as_ref())?
                    };
                    add_dir((table_store_url.clone(), static_target), true);
                }
            }
            FileWriteOverwriteMode::Full => {
                add_dir((table_store_url.clone(), table_path.clone()), false);
                for dest in resolved_written_dirs.values() {
                    add_dir(dest.clone(), false);
                }
                for dropped in &to_drop {
                    if let Some(existing_partition) = existing_by_values.get(dropped)
                        && let Some(location) = &existing_partition.location
                    {
                        add_dir(parse_store_and_path(location)?, false);
                    }
                }
            }
        }

        let mut seen_old: HashMap<ObjectStoreUrl, HashSet<Path>> = HashMap::new();
        for ((store_url, dir), is_static_prefix_dir) in dirs_to_clear {
            let store = context.runtime_env().object_store(&store_url)?;
            let own = own_by_store.get(&store_url);
            let protected = protected_dirs.get(&store_url);
            let seen = seen_old.entry(store_url.clone()).or_default();
            let is_table_root_full = matches!(overwrite, FileWriteOverwriteMode::Full)
                && &store_url == table_store_url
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
                        if protected_dir == &dir {
                            is_static_prefix_dir
                        } else {
                            is_under_prefix(protected_dir, &dir)
                                && is_under_prefix(&object.location, protected_dir)
                        }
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
            .map_err(|e| exec_datafusion_err!("{e}"))?;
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
    context: &TaskContext,
    objects: &BTreeMap<ObjectStoreUrl, Vec<Path>>,
) -> Result<()> {
    for (store_url, paths) in objects {
        if paths.is_empty() {
            continue;
        }
        let store = context.runtime_env().object_store(store_url)?;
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

pub(crate) async fn move_object_across_stores(
    source_store: &Arc<dyn ObjectStore>,
    source_store_url: &ObjectStoreUrl,
    src: &Path,
    dest_store: &Arc<dyn ObjectStore>,
    dest_store_url: &ObjectStoreUrl,
    dst: &Path,
) -> Result<()> {
    if source_store_url == dest_store_url {
        match source_store.rename(src, dst).await {
            Ok(()) => {}
            Err(
                object_store::Error::NotSupported { .. }
                | object_store::Error::NotImplemented { .. },
            ) => {
                source_store.copy(src, dst).await?;
                source_store.delete(src).await?;
            }
            Err(e) => return Err(e.into()),
        }
    } else {
        let bytes = source_store.get(src).await?.bytes().await?;
        dest_store.put(dst, bytes.into()).await?;
        source_store.delete(src).await?;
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
    if dir_path.as_ref().is_empty() {
        format!("{origin}/")
    } else {
        format!("{origin}/{}", dir_path.as_ref())
    }
}

pub(crate) fn parse_store_and_path(location: &str) -> Result<(ObjectStoreUrl, Path)> {
    let url = Url::parse(location)
        .ok()
        .filter(|url| url.scheme().len() > 1)
        .or_else(|| Url::from_file_path(location).ok())
        .ok_or_else(|| exec_datafusion_err!("invalid partition location: {location}"))?;
    let listing_url = ListingTableUrl::try_new(url, None)?;
    Ok((listing_url.object_store(), listing_url.prefix().clone()))
}

fn matches_static_filter(values: &[String], filter: &[Option<String>]) -> bool {
    filter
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

    use super::parse_partition_values;

    #[test]
    fn parse_partition_values_preserves_equals_and_special_chars_in_column_name() {
        let cols = vec!["a=b".to_string(), "x/y=z".to_string()];
        let parsed = parse_partition_values("a=b=west/x%2Fy=z=1%2F2=3", &cols).unwrap();
        assert_eq!(parsed, vec!["west".to_string(), "1/2=3".to_string()]);
    }
}
