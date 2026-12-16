// SPDX-License-Identifier: Apache-2.0

use std::collections::{HashMap, HashSet};

use datafusion::arrow::datatypes::{DataType, Field, Schema};
use datafusion::execution::TaskContext;
use datafusion_common::{DataFusionError, Result, not_impl_err, plan_err};
use futures::{StreamExt, TryStreamExt};
use object_store::ObjectStoreExt;
use object_store::path::Path;
use parquet::arrow::async_reader::ParquetRecordBatchStreamBuilder;
use sail_common::spec::CreateTableMode;
use sail_common_datafusion::catalog::delta::{
    is_delta_coordinated_property, is_user_forbidden_reserved_delta_property,
};
use sail_common_datafusion::catalog::identity_partition_fields;
use sail_common_datafusion::datasource::CATALOG_TABLE_OPTION;
use sail_common_datafusion::lakesource::{
    CloneMetrics, LakeSourceClone, LakeSourceCloneOptions, LakeSourceMetadata,
};
use sail_common_datafusion::scan::ObjectStoreParquetReader;
use sail_data_source::{canonical_local_path, resolve_table_url};
use url::Url;

use crate::DeltaTableError;
use crate::deletion_vector::resolve_dv_absolute_path;
use crate::schema::manager::{
    is_check_constraint_property, protocol_for_existing_table, strip_protocol_properties,
};
use crate::schema::{ColumnMappingBase, arrow_field_physical_name, column_mapping_mode};
use crate::snapshot::{DeltaSnapshot, DeltaSnapshotConfig};
use crate::spec::statistics::validate_stats_columns;
use crate::spec::utils::{absolute_uri_parts, decode_path, encode_path};
use crate::spec::{
    Add, CLUSTERING_DOMAIN_NAME, ColumnMappingMode, ColumnMetadataKey, CommitAction,
    DeletionVectorDescriptor, DeltaOperation, RemoveOptions, StorageType,
    update_materialized_row_tracking_column_names,
};
use crate::table::{
    ChangeDataFeedSupport, DeltaTable, create_logstore_with_object_store,
    find_commit_for_timestamp, open_table_with_object_store_and_table_config,
    parse_timestamp_as_of,
};
use crate::transaction::{CommitBuilder, CommitProperties};

fn external(error: impl std::error::Error + Send + Sync + 'static) -> DataFusionError {
    DataFusionError::External(Box::new(error))
}

fn is_parquet_not_found(error: &parquet::errors::ParquetError) -> bool {
    matches!(
        error,
        parquet::errors::ParquetError::External(inner)
            if matches!(
                inner.downcast_ref::<object_store::Error>(),
                Some(object_store::Error::NotFound { .. })
            )
    )
}

/// Classify the stored URI before decoding so an escaped colon stays relative.
pub(crate) fn data_file_url(root: &Url, path: &str) -> Result<Url> {
    let encoded = encode_path(&decode_path(path).map_err(external)?);
    let url = if absolute_uri_parts(path).is_some() {
        Url::parse(&encoded).map_err(external)?
    } else {
        root.join(&if path.starts_with('/') {
            encoded
        } else {
            format!("./{encoded}")
        })
        .map_err(external)?
    };
    if url.scheme() != root.scheme() || url.authority() != root.authority() {
        return not_impl_err!(
            "Delta absolute data paths across object-store authorities are not supported"
        );
    }
    Ok(url)
}

fn table_url(path: &str) -> Result<Url> {
    let mut url = resolve_table_url(path.to_string())?;
    if url.query().is_some() || url.fragment().is_some() {
        return plan_err!("Delta table locations cannot contain query strings or fragments");
    }
    if url.scheme() == "file" {
        url = Url::from_directory_path(canonical_local_path(&url)?)
            .map_err(|_| DataFusionError::Plan("invalid local Delta path".into()))?;
    } else if !url.path().ends_with('/') {
        url.set_path(&format!("{}/", url.path()));
    }
    Ok(url)
}

// Delta paths use element/key/value for collection members. Parquet wrapper
// field names vary by writer, so only use physical names for actual struct fields.
fn physical_paths(schema: &Schema, mode: ColumnMappingMode) -> HashSet<Vec<String>> {
    fn visit(
        data_type: &DataType,
        mode: ColumnMappingMode,
        path: &mut Vec<String>,
        paths: &mut HashSet<Vec<String>>,
    ) {
        match data_type {
            DataType::Struct(fields) => {
                for field in fields {
                    path.push(arrow_field_physical_name(field, mode).to_owned());
                    paths.insert(path.clone());
                    visit(field.data_type(), mode, path, paths);
                    path.pop();
                }
            }
            DataType::List(entry)
            | DataType::LargeList(entry)
            | DataType::FixedSizeList(entry, _) => {
                path.push("element".into());
                visit(entry.data_type(), mode, path, paths);
                path.pop();
            }
            DataType::Map(entries, _) => {
                if let DataType::Struct(fields) = entries.data_type() {
                    for (name, field) in ["key", "value"].into_iter().zip(fields) {
                        path.push(name.into());
                        visit(field.data_type(), mode, path, paths);
                        path.pop();
                    }
                }
            }
            _ => {}
        }
    }
    let mut paths = HashSet::new();
    visit(
        &DataType::Struct(schema.fields().clone()),
        mode,
        &mut Vec::new(),
        &mut paths,
    );
    paths
}

// Spark's ParquetReadSupport looks up each field using toLowerCase(Locale.ROOT).
// Preserve expansions (e.g. dotted capital I). Java and Rust can disagree on
// word boundaries for final sigma, so protect both lowercase forms.
fn parquet_path_key(path: &[String]) -> Vec<String> {
    path.iter()
        .map(|component| {
            component
                .chars()
                .flat_map(char::to_lowercase)
                .map(|ch| if ch == 'ς' { 'σ' } else { ch })
                .collect()
        })
        .collect()
}

async fn validate_cdf_layout(
    ctx: &TaskContext,
    destination: &DeltaTable,
    source: &DeltaSnapshot,
    cdf_enabled: bool,
    remaining: &HashMap<Url, &Add>,
) -> Result<()> {
    let previous = destination.snapshot()?;
    let records_deletes = cdf_enabled && !remaining.is_empty();
    if !records_deletes && previous.change_data_feed_support() == ChangeDataFeedSupport::Unsupported
    {
        return Ok(());
    }
    let schema_check = crate::change_data_feed::validate_read_schema(
        previous.schema(),
        source.schema(),
        previous.version(),
    );
    let schema_incompatible = schema_check.is_err();
    // A refresh has no CDC files. Readers project removals under the new schema.
    if records_deletes {
        schema_check?;
    }
    // Partition values are resolved by physical name in both mapping modes.
    let previous_partitions = previous.physical_partition_columns();
    let partitions = source.physical_partition_columns();
    let changed = previous_partitions.len() != partitions.len()
        || previous_partitions.iter().any(|p| !partitions.contains(p));
    let reused = reused_column_id(previous, source)?;
    let mode = previous.effective_column_mapping_mode();
    let check_historical_schema =
        schema_incompatible && (mode == ColumnMappingMode::None || cdf_enabled);
    let mut added = HashSet::new();
    if mode != ColumnMappingMode::None && previous.schema() != source.schema() {
        let active = physical_paths(previous.schema(), mode);
        // Compute additions exactly before folding so a case-only change is checked too.
        added = physical_paths(source.schema(), mode)
            .difference(&active)
            .map(|path| parquet_path_key(path))
            .collect();
    }
    if !changed && reused.is_none() && added.is_empty() && !check_historical_schema {
        return Ok(());
    }
    // Historical changes can still be queried after disabling the feed. A
    // metadata-only history, however, has no rows to project under this schema.
    let deletes = records_deletes.then_some(remaining.values().copied());
    let files = crate::change_data_feed::files_with_dropped_columns(destination, deletes, || {
        if check_historical_schema {
            crate::change_data_feed::validate_read_schema(
                previous.schema(),
                source.schema(),
                previous.version(),
            )?;
        }
        if let Some(id) = reused {
            return plan_err!(
                "Change data feed cannot read removed files with a reused column mapping ID {id}"
            );
        }
        if changed {
            return plan_err!(
                "Change data feed cannot read changes with different partition columns"
            );
        }
        Ok(())
    })
    .await?;

    // After a mapping upgrade, dropped fields still have their original Parquet
    // names. Only the footer can identify them if the first commit was a clone.
    let log = destination.log_store();
    let root = &log.config().location;
    let store = &log.root_object_store(None);
    let options = &ctx.session_config().options().execution;
    let added = &added;
    futures::stream::iter(files)
        .map(|(path, (size, required))| async move {
            let location = crate::datasource::scan::rewrite_data_file_location(root, &path)?;
            let size = match size {
                Some(size) => u64::try_from(size).map_err(external)?,
                None => match store.head(&location).await {
                    Ok(meta) => meta.size,
                    Err(object_store::Error::NotFound { .. }) if !required => return Ok(()),
                    Err(error) => return Err(error.into()),
                },
            };
            let reader = ObjectStoreParquetReader::new(
                store.clone(),
                location,
                size,
                options.parquet.metadata_size_hint,
            );
            let footer = match ParquetRecordBatchStreamBuilder::new(reader).await {
                Ok(footer) => footer,
                Err(error) if !required && is_parquet_not_found(&error) => return Ok(()),
                Err(error) => return Err(error.into()),
            };
            let paths = physical_paths(footer.schema(), ColumnMappingMode::None);
            if let Some(path) = paths
                .iter()
                .find(|path| added.contains(&parquet_path_key(path)))
            {
                return plan_err!(
                    "Change data feed cannot read files with a reused physical column path {path:?}"
                );
            }
            Ok::<_, DataFusionError>(())
        })
        .buffer_unordered(options.meta_fetch_concurrency.get())
        .try_collect::<()>()
        .await
}

fn reused_column_id(previous: &DeltaSnapshot, source: &DeltaSnapshot) -> Result<Option<i64>> {
    // A dropped column can still be present in a removed Parquet file. Another
    // branch may independently have assigned its ID to a different column.
    if previous.effective_column_mapping_mode() == ColumnMappingMode::Id
        && let Some(ColumnMappingBase::After(used)) = ColumnMappingBase::replacing(previous)?
    {
        let column_id = |field: &Field| {
            field
                .metadata()
                .get(ColumnMetadataKey::ColumnMappingId.as_ref())?
                .parse::<i64>()
                .ok()
        };
        let active = previous
            .schema()
            .flattened_fields()
            .into_iter()
            .filter_map(column_id)
            .collect::<HashSet<_>>();
        return Ok(source
            .schema()
            .flattened_fields()
            .into_iter()
            .filter_map(column_id)
            .find(|id| *id <= used && !active.contains(id)));
    }
    Ok(None)
}

/// CLONE infers implicit features from a complete, validated version pair.
/// A legacy writer can imply at most reader version 2. Metadata features and
/// both table protocols contribute their requirements independently.
// [CREDIT]: https://github.com/delta-io/delta/blob/v4.4.0/spark/src/main/scala/org/apache/spark/sql/delta/actions/actions.scala#L461-L486
fn normalize_clone_protocol_overrides(overrides: &mut HashMap<String, String>) -> Result<()> {
    const READER: &str = "delta.minReaderVersion";
    const WRITER: &str = "delta.minWriterVersion";
    let (Some(reader), Some(writer)) = (overrides.get(READER), overrides.get(WRITER)) else {
        overrides.remove(READER);
        overrides.remove(WRITER);
        return Ok(());
    };
    if reader.parse::<i32>().map_err(external)? == 3 && writer.parse::<i32>().map_err(external)? < 7
    {
        overrides.insert(READER.into(), "2".into());
    }
    Ok(())
}

fn validate_snapshot(snapshot: &DeltaSnapshot) -> Result<()> {
    if snapshot.protocol().is_catalog_managed()
        || snapshot
            .metadata()
            .configuration()
            .keys()
            .any(|key| is_delta_coordinated_property(key))
    {
        return not_impl_err!("SHALLOW CLONE of catalog-coordinated Delta tables");
    }
    Ok(())
}

async fn load_clone_version(ctx: &TaskContext, table: &mut DeltaTable, version: i64) -> Result<()> {
    let latest = table.snapshot()?.clone();
    if !(0..=latest.version()).contains(&version) {
        return plan_err!("SHALLOW CLONE source version {version} does not exist");
    }
    if version == latest.version() {
        return Ok(());
    }
    table.load_version(version).await?;
    table
        .check_time_travel_retention(ctx.session_config(), &latest)
        .await?;
    validate_snapshot(table.snapshot()?)
}

fn format_delta_absolute_url(url: &Url) -> String {
    if url.scheme() == "file" && url.host_str().is_none() {
        format!("file:{}", url.path())
    } else {
        url.to_string()
    }
}

fn resolve_shallow_dv(
    source_url: &Url,
    destination_url: &Url,
    destination_root: &Path,
    dv: &DeletionVectorDescriptor,
) -> Result<DeletionVectorDescriptor> {
    match dv.storage_type {
        StorageType::Inline => Ok(dv.clone()),
        StorageType::UuidRelativePath | StorageType::AbsolutePath => {
            let dv_url = resolve_dv_absolute_path(source_url, dv)
                .map_err(external)?
                .ok_or_else(|| DataFusionError::Plan("missing deletion vector path".into()))?;
            if dv_url.scheme() != destination_url.scheme()
                || dv_url.authority() != destination_url.authority()
            {
                return not_impl_err!(
                    "SHALLOW CLONE across object-store authorities is not supported"
                );
            }
            let physical = if dv_url.scheme() == "file" {
                Some(
                    Url::from_file_path(canonical_local_path(&dv_url)?)
                        .map_err(|_| DataFusionError::Plan("invalid local Delta path".into()))?,
                )
            } else {
                None
            };
            for url in std::iter::once(&dv_url).chain(&physical) {
                if Path::from_url_path(url.path())?.prefix_matches(destination_root) {
                    return plan_err!(
                        "SHALLOW CLONE cannot reference deletion vector files inside its destination"
                    );
                }
            }
            let final_url = physical.unwrap_or(dv_url);
            Ok(DeletionVectorDescriptor {
                storage_type: StorageType::AbsolutePath,
                path_or_inline_dv: format_delta_absolute_url(&final_url),
                offset: dv.offset,
                size_in_bytes: dv.size_in_bytes,
                cardinality: dv.cardinality,
            })
        }
    }
}

pub(crate) async fn prepare(
    ctx: &TaskContext,
    source: futures::future::BoxFuture<'_, Result<String>>,
    destination: &str,
    mode: CreateTableMode,
    options: LakeSourceCloneOptions,
) -> Result<LakeSourceClone> {
    if options
        .properties
        .iter()
        .any(|(key, _)| is_delta_coordinated_property(key))
    {
        return not_impl_err!("SHALLOW CLONE of catalog-coordinated Delta tables");
    }

    let destination_url = table_url(destination)?;
    let destination_root = Path::from_url_path(destination_url.path())?;
    let runtime = ctx.runtime_env();
    let store = runtime
        .object_store_registry
        .get_store(&destination_url)
        .map_err(external)?;
    let destination_table = match open_table_with_object_store_and_table_config(
        destination_url.clone(),
        store.clone(),
        Default::default(),
        DeltaSnapshotConfig::default(),
    )
    .await
    {
        Ok(table) => Some(table),
        Err(
            DeltaTableError::InvalidTableLocation(_)
            | DeltaTableError::FileNotFound(_)
            | DeltaTableError::MissingDeltaLog,
        ) => None,
        Err(error) => return Err(error.into()),
    };
    let old = destination_table
        .as_ref()
        .map(|table| table.snapshot().cloned())
        .transpose()?;
    if let Some(old) = &old {
        if mode.ignore_if_exists() {
            return Ok(LakeSourceClone {
                metrics: None,
                metadata: LakeSourceMetadata {
                    cluster_by: None,
                    schema: old.logical_arrow_schema()?,
                    properties: old
                        .metadata()
                        .configuration()
                        .iter()
                        .map(|(k, v)| (k.clone(), v.clone()))
                        .collect(),
                    partition_by: Some(identity_partition_fields(
                        old.metadata().partition_columns(),
                    )),
                },
                publish: Box::pin(async { Ok(()) }),
                post_commit: Box::pin(async {}),
            });
        }
        if !mode.is_replace() {
            return plan_err!("SHALLOW CLONE destination already exists");
        }
        validate_snapshot(old)?;
    } else {
        if mode.replace_requires_existing() {
            return plan_err!("REPLACE TABLE SHALLOW CLONE destination does not exist");
        }
        if store
            .list(Some(&destination_root))
            .try_next()
            .await?
            .is_some()
        {
            return plan_err!("SHALLOW CLONE destination is not empty and is not a Delta table");
        }
    }

    let source_url = table_url(&source.await?)?;
    if source_url.scheme() != destination_url.scheme()
        || source_url.authority() != destination_url.authority()
    {
        return not_impl_err!("SHALLOW CLONE across object-store authorities is not supported");
    }
    // Match the decoded, segment-aware prefixes used by StorageConfig::decorate_store.
    let source_root = Path::from_url_path(source_url.path())?;
    if source_root.prefix_matches(&destination_root)
        || destination_root.prefix_matches(&source_root)
    {
        return plan_err!(
            "SHALLOW CLONE source and destination must be distinct, non-overlapping locations"
        );
    }
    let source_store = runtime
        .object_store_registry
        .get_store(&source_url)
        .map_err(external)?;
    let mut source_table = open_table_with_object_store_and_table_config(
        source_url.clone(),
        source_store,
        Default::default(),
        DeltaSnapshotConfig::default(),
    )
    .await?;
    validate_snapshot(source_table.snapshot()?)?;
    if let Some(version) = options.version_as_of {
        load_clone_version(ctx, &mut source_table, version).await?;
    } else if let Some(timestamp) = options.timestamp_as_of.as_deref() {
        let datetime = parse_timestamp_as_of(timestamp)?;
        let (version, commit_millis) =
            match find_commit_for_timestamp(&mut source_table, datetime).await {
                Ok(commit) => commit,
                Err(DeltaTableError::MissingVersion) => {
                    return plan_err!(
                        "No version of the Delta table exists at or before timestamp {timestamp}"
                    );
                }
                Err(error) => return Err(error.into()),
            };
        if source_table.version() == Some(version) && datetime.timestamp_millis() > commit_millis {
            return plan_err!(
                "[DELTA_TIMESTAMP_GREATER_THAN_COMMIT] Timestamp {timestamp} is after the table's latest version ({version})"
            );
        }
        load_clone_version(ctx, &mut source_table, version).await?;
    }
    let source = source_table.snapshot()?;

    let mut metadata = source
        .metadata()
        .for_clone(old.as_deref().map(DeltaSnapshot::metadata));
    let has_property_overrides = !options.properties.is_empty();
    if has_property_overrides {
        let pairs = options
            .properties
            .iter()
            .map(|(k, v)| (k.as_str(), v.as_str()))
            .collect::<Vec<_>>();
        for (key, _) in &pairs {
            if is_check_constraint_property(key) {
                return plan_err!(
                    "[DELTA_ADD_CONSTRAINTS] Please use ALTER TABLE ADD CONSTRAINT to add CHECK constraints. Invalid property: {key}"
                );
            }
            if [
                "delta.columnMapping.maxColumnId",
                "delta.inCommitTimestampEnablementVersion",
                "delta.inCommitTimestampEnablementTimestamp",
            ]
            .iter()
            .any(|reserved| key.eq_ignore_ascii_case(reserved))
            {
                return plan_err!("Cannot modify table property '{key}'");
            }
        }
        let mut overrides =
            crate::lake_source::validate_delta_property_overrides(ctx.session_config(), &pairs)?;
        normalize_clone_protocol_overrides(&mut overrides)?;
        let mut configuration = metadata.configuration().clone();
        for (key, value) in overrides {
            configuration.insert(key, value);
        }
        metadata = metadata.with_configuration(configuration);
    }

    if let Some(key) = metadata.configuration().keys().find(|key| {
        is_user_forbidden_reserved_delta_property(key)
            || key
                .strip_prefix("option.")
                .unwrap_or(key)
                .eq_ignore_ascii_case(CATALOG_TABLE_OPTION)
    }) {
        return plan_err!("Cannot set reserved table property '{key}'");
    }
    validate_stats_columns(&metadata)?;

    let source_cm = column_mapping_mode(source.metadata().configuration());
    let target_cm = column_mapping_mode(metadata.configuration());
    if source_cm != target_cm {
        return plan_err!(
            "Changing column mapping mode from '{source_cm:?}' to '{target_cm:?}' during SHALLOW CLONE is not supported"
        );
    }
    if let Some(old_snapshot) = &old {
        let old_cm = column_mapping_mode(old_snapshot.metadata().configuration());
        if old_cm != target_cm {
            return plan_err!(
                "Changing column mapping mode from '{old_cm:?}' to '{target_cm:?}' during SHALLOW CLONE is not supported"
            );
        }
        metadata = crate::physical_plan::merge_identity_high_water_marks(
            &metadata,
            target_cm,
            old_snapshot.metadata(),
            old_cm,
        )?;
        metadata = crate::schema::retain_column_mapping_max_id(metadata, old_snapshot.metadata());
    }

    let base_protocol = old
        .as_ref()
        .map(|old| old.protocol().merge_upgrade_requirements(source.protocol()))
        .unwrap_or_else(|| source.protocol().clone());
    let protocol = if has_property_overrides {
        let (upgraded, _) =
            protocol_for_existing_table(&base_protocol, &metadata).map_err(external)?;
        metadata = strip_protocol_properties(metadata);
        base_protocol.merge_upgrade_requirements(&upgraded)
    } else {
        base_protocol
    };

    if protocol.supports_writer_feature(&crate::spec::TableFeature::RowTracking) {
        let mut configuration = metadata.configuration().clone();
        configuration.remove(crate::spec::MATERIALIZED_ROW_ID_COLUMN_NAME_KEY);
        configuration.remove(crate::spec::MATERIALIZED_ROW_COMMIT_VERSION_COLUMN_NAME_KEY);
        update_materialized_row_tracking_column_names(
            &protocol,
            old.as_ref().map(|s| s.metadata().configuration()),
            &mut configuration,
        );
        metadata = metadata.with_configuration(configuration);
    }

    let result_metadata = LakeSourceMetadata {
        cluster_by: None,
        schema: source.logical_arrow_schema()?,
        properties: metadata
            .configuration()
            .iter()
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect(),
        partition_by: Some(identity_partition_fields(metadata.partition_columns())),
    };

    crate::options::validate_table_options(&result_metadata.properties).map_err(external)?;

    let enabling_row_tracking = old.as_ref().is_some_and(|snapshot| {
        let supported = protocol.supports_writer_feature(&crate::spec::TableFeature::RowTracking);
        let enabled = crate::spec::row_tracking_enabled(metadata.configuration());
        supported
            && (!snapshot
                .protocol()
                .supports_writer_feature(&crate::spec::TableFeature::RowTracking)
                || (enabled
                    && !crate::spec::row_tracking_enabled(snapshot.metadata().configuration())))
    });

    let cdf_enabled = crate::change_data_feed::enabled(&metadata);
    let mut actions = vec![
        CommitAction::Protocol(protocol),
        CommitAction::Metadata(metadata),
    ];

    if let Some(domain) = source.domain_metadata().get(CLUSTERING_DOMAIN_NAME) {
        actions.push(CommitAction::DomainMetadata(domain.clone()));
    }

    let mut metrics = CloneMetrics::default();
    let removed_at = chrono::Utc::now().timestamp_millis();

    // A physical path has at most one active Add. Row tracking belongs to the path,
    // while action reconciliation also distinguishes the deletion vector.
    let mut removed_tracking = HashMap::new();
    for remove in old.iter().flat_map(|s| s.removes()) {
        if remove.base_row_id.is_some() || remove.default_row_commit_version.is_some() {
            let url = data_file_url(&destination_url, &remove.path)?;
            removed_tracking.insert(url, (remove.base_row_id, remove.default_row_commit_version));
        }
    }
    let mut remaining = HashMap::new();
    for add in old.iter().flat_map(|s| s.adds()) {
        let url = data_file_url(&destination_url, &add.path)?;
        if remaining.insert(url, add).is_some() {
            return plan_err!(
                "SHALLOW CLONE destination has multiple entries for the same data file"
            );
        }
    }
    let dv_id = |add: &Add| {
        add.deletion_vector
            .as_ref()
            .map(DeletionVectorDescriptor::unique_id)
    };
    let mut seen = HashSet::new();
    for add in source.adds() {
        let mut add = add.clone();
        let absolute = data_file_url(&source_url, &add.path)?;
        // Check both the stored location and the physical location behind local symlinks.
        let physical = if absolute.scheme() == "file" {
            Some(
                Url::from_file_path(canonical_local_path(&absolute)?)
                    .map_err(|_| DataFusionError::Plan("invalid local Delta path".into()))?,
            )
        } else {
            None
        };
        for url in std::iter::once(&absolute).chain(&physical) {
            if Path::from_url_path(url.path())?.prefix_matches(&destination_root) {
                return plan_err!("SHALLOW CLONE cannot reference files inside its destination");
            }
        }
        let absolute = physical.unwrap_or(absolute);
        if let Some(dv) = &add.deletion_vector {
            add.deletion_vector = Some(resolve_shallow_dv(
                &source_url,
                &destination_url,
                &destination_root,
                dv,
            )?);
        }
        if !seen.insert(absolute.clone()) {
            return plan_err!("SHALLOW CLONE source has multiple entries for the same data file");
        }
        metrics.source_num_of_files += 1;
        metrics.source_table_size += add.size;
        add.data_change = true;
        if let Some(previous) = remaining.get(&absolute).copied() {
            add.path.clone_from(&previous.path);
            add.base_row_id = previous.base_row_id;
            add.default_row_commit_version = previous.default_row_commit_version;
            if dv_id(previous) == dv_id(&add) {
                remaining.remove(&absolute);
                let replace_for_row_tracking = enabling_row_tracking
                    && (previous.base_row_id.is_none()
                        || previous.default_row_commit_version.is_none());
                if replace_for_row_tracking {
                    let data_change = add.partition_values != previous.partition_values;
                    let mut remove = previous.clone().into_remove_with_options(
                        removed_at,
                        RemoveOptions {
                            extended_file_metadata: Some(true),
                            ..Default::default()
                        },
                    );
                    remove.data_change = data_change;
                    actions.push(CommitAction::Remove(remove));
                    add.data_change = data_change;
                } else {
                    add.commit_version = previous.commit_version;
                    add.commit_timestamp = previous.commit_timestamp;
                    add.data_change = previous.data_change;
                    if &add == previous {
                        continue;
                    }
                    add.data_change = add.partition_values != previous.partition_values;
                }
            }
        } else {
            add.path = format_delta_absolute_url(&absolute);
            // Only the destination can supply prior row IDs, including a retained tombstone.
            (add.base_row_id, add.default_row_commit_version) =
                removed_tracking.get(&absolute).copied().unwrap_or_default();
        }
        actions.push(CommitAction::Add(add));
    }
    if let Some(destination) = &destination_table {
        validate_cdf_layout(ctx, destination, source, cdf_enabled, &remaining).await?;
    }
    for removed in remaining.into_values() {
        metrics.num_removed_files += 1;
        metrics.removed_files_size += removed.size;
        actions.push(CommitAction::Remove(
            removed.clone().into_remove_with_options(
                removed_at,
                RemoveOptions {
                    extended_file_metadata: Some(true),
                    ..Default::default()
                },
            ),
        ));
    }
    let operation = DeltaOperation::Clone {
        source: source_url.to_string(),
        source_version: source.version(),
        is_shallow: true,
    };
    let log_store = create_logstore_with_object_store(store, destination_url, Default::default())?;
    let history_metrics: HashMap<_, _> = [
        ("sourceTableSize", metrics.source_table_size),
        ("sourceNumOfFiles", metrics.source_num_of_files),
        ("numRemovedFiles", metrics.num_removed_files),
        ("numCopiedFiles", metrics.num_copied_files),
        ("removedFilesSize", metrics.removed_files_size),
        ("copiedFilesSize", metrics.copied_files_size),
    ]
    .into_iter()
    .map(|(key, value)| {
        (
            key.to_string(),
            serde_json::Value::String(value.to_string()),
        )
    })
    .collect();
    let commit = CommitBuilder::from(
        CommitProperties::from_session_config(ctx.session_config())?
            .with_operation_metrics(history_metrics),
    )
    .with_actions(actions)
    .build(old, log_store, operation);
    // Protocol/append-only validation is still preparation, before catalog publication.
    let prepared = commit.into_prepared_commit_future().await?;
    let (sender, receiver) = tokio::sync::oneshot::channel();
    Ok(LakeSourceClone {
        metrics: Some(metrics),
        metadata: result_metadata,
        publish: Box::pin(async move {
            let post_commit = prepared.await?;
            let _ = sender.send(post_commit);
            Ok(())
        }),
        post_commit: Box::pin(async move {
            if let Ok(post_commit) = receiver.await
                && let Err(error) = post_commit.await
            {
                log::warn!("Delta clone post-commit maintenance failed: {error}");
            }
        }),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn physical_paths_normalize_collection_wrappers_and_preserve_field_boundaries() {
        let leaf = Field::new("public", DataType::Utf8, true).with_metadata(HashMap::from([(
            ColumnMetadataKey::ColumnMappingPhysicalName
                .as_ref()
                .to_owned(),
            "salary.net".to_string(),
        )]));
        let value = Field::new_list("values", Field::new_struct("item", vec![leaf], true), true);
        let schema = Schema::new(vec![Field::new_map(
            "x",
            "entries",
            Field::new("keys", DataType::Int32, false),
            value,
            false,
            true,
        )]);
        assert_eq!(
            physical_paths(&schema, ColumnMappingMode::Name),
            HashSet::from([
                vec!["x".to_string()],
                ["x", "value", "element", "salary.net"]
                    .map(str::to_owned)
                    .to_vec(),
            ])
        );
    }
}
