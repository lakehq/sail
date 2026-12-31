// SPDX-License-Identifier: Apache-2.0

use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::Arc;

use datafusion::arrow::array::{ArrayRef, Int64Array, RecordBatch};
use datafusion::arrow::datatypes::SchemaRef;
use datafusion::common::{DataFusionError, Result, exec_err, plan_err};
use datafusion::execution::TaskContext;
use futures::{FutureExt, StreamExt, TryStreamExt};
use object_store::ObjectStoreExt;
use sail_catalog::manager::CatalogManager;
use sail_common_datafusion::catalog::TableKind;
use sail_common_datafusion::catalog::iceberg::MIGRATION_BACKUP_PROPERTY;
use sail_common_datafusion::extension::SessionExtensionAccessor;
use sail_common_datafusion::lakeprocedure::LakeProcedureInvocation;
use sail_data_source::listing::utils::{is_hidden_path_name, is_metadata_file};

use super::arguments::{optional_bool, optional_i32, optional_string_map, required_string};
use super::import_schema::ImportSchema;
use super::migration::SourceScan;
use super::snapshot::operation::PreparedSnapshotOperation;
use crate::io::{DEFAULT_MANIFEST_FETCH_CONCURRENCY, StoreContext};
use crate::operations::snapshot::manifest_merge::{ManifestInput, ManifestMerge, merge_bin};
use crate::operations::write::base_writer::{AggregatedMetadata, imported_parquet_metrics};
use crate::operations::write::metrics::MetricsConfig;
use crate::physical_plan::write_location::resolve_same_store_metadata_location_from_properties;
use crate::spec::manifest_list::{ManifestListWriteContext, ManifestListWriter};
use crate::spec::*;
use crate::table::files::{ManifestScope, SnapshotScope, collect_live_files, scan_manifests};

// Each concurrent source drives its own directory stream. Bound their product
// while leaving the full listing budget available to a single path source.
fn listing_concurrency(sources: usize, limit: usize) -> (usize, usize) {
    let active_sources = sources.clamp(1, limit);
    (active_sources, limit / active_sources)
}

pub(super) fn supports_import_format(format: &str) -> bool {
    format.eq_ignore_ascii_case("parquet") || format.eq_ignore_ascii_case("avro")
}

pub(super) fn catalog_directory_url(location: String) -> Result<url::Url> {
    match sail_data_source::parse_absolute_directory_url(&location) {
        Some(url) => Ok(url),
        None => sail_data_source::resolve_table_url(location),
    }
}

#[derive(Clone)]
pub(crate) enum ImportOutput {
    AddFiles(SchemaRef),
    Snapshot(SchemaRef),
    Migrate {
        schema: SchemaRef,
        marks_backup_atomically: bool,
    },
}

impl ImportOutput {
    fn source_scan(
        &self,
        columns: Option<&[String]>,
        registered: bool,
        backup: bool,
    ) -> SourceScan {
        match self {
            Self::Snapshot(_) => SourceScan::Snapshot,
            // HMS also returns a synthetic partition for unpartitioned tables.
            // Only tables with partition columns use the direct-file reader.
            _ if registered && columns.is_some_and(|names| !names.is_empty()) => SourceScan::Direct,
            // Registration can leave the original recursive reader active if
            // marking or dropping the backup fails after publication.
            Self::Migrate {
                marks_backup_atomically: false,
                ..
            } => SourceScan::Recursive,
            Self::AddFiles(_) if columns.is_some() && !backup => SourceScan::Recursive,
            _ => SourceScan::HivePartitions,
        }
    }

    fn batch(self, count: i64, partitions: Option<i64>) -> Result<RecordBatch> {
        let mut columns: Vec<ArrayRef> = vec![Arc::new(Int64Array::from(vec![count]))];
        let schema = match self {
            Self::Snapshot(schema) | Self::Migrate { schema, .. } => schema,
            Self::AddFiles(schema) => {
                columns.push(Arc::new(Int64Array::from(vec![partitions])));
                schema
            }
        };
        Ok(RecordBatch::try_new(schema, columns)?)
    }
}

pub(crate) struct AddFiles {
    source: Vec<String>,
    filter: BTreeMap<String, String>,
    check_duplicates: bool,
    parallelism: usize,
    ignore_missing_files: bool,
}

impl AddFiles {
    pub(super) fn for_migration(
        source: Vec<String>,
        parallelism: usize,
        ignore_missing_files: bool,
    ) -> Self {
        Self {
            source,
            filter: BTreeMap::new(),
            check_duplicates: true,
            parallelism,
            ignore_missing_files,
        }
    }

    pub(super) fn from_invocation(invocation: &LakeProcedureInvocation) -> Result<Self> {
        let parallelism = optional_i32(invocation, "parallelism")?.unwrap_or(1);
        if parallelism <= 0 {
            return plan_err!("Parallelism should be larger than 0");
        }
        let name = sail_sql_analyzer::parser::parse_object_name(&required_string(
            invocation,
            "source_table",
        )?)
        .and_then(sail_sql_analyzer::expression::from_ast_object_name)
        .map_err(|e| DataFusionError::Plan(e.to_string()))?;

        Ok(Self {
            source: name.into(),
            filter: optional_string_map(invocation, "partition_filter")?.unwrap_or_default(),
            check_duplicates: optional_bool(invocation, "check_duplicate_files")?.unwrap_or(true),
            parallelism: parallelism as usize,
            ignore_missing_files: false,
        })
    }

    pub(crate) async fn prepare(
        &self,
        ctx: &TaskContext,
        store: &StoreContext,
        table_url: &url::Url,
        metadata: &TableMetadata,
        output_schema: ImportOutput,
    ) -> Result<PreparedSnapshotOperation> {
        let migration = !matches!(output_schema, ImportOutput::AddFiles(_));
        let parts = &self.source;
        let filter = self
            .filter
            .iter()
            .map(|(key, value)| (key.to_lowercase(), value))
            .collect::<HashMap<_, _>>();
        let (format, location, declared_parts, managed_source, backup_source) =
            match parts.as_slice() {
                [format, location]
                    if ["parquet", "avro", "orc"].contains(&format.to_lowercase().as_str()) =>
                {
                    (format.to_lowercase(), location.clone(), None, false, false)
                }
                _ => {
                    let manager = ctx.extension::<CatalogManager>()?;
                    let source = manager
                        .get_table(parts)
                        .await
                        .map_err(|e| DataFusionError::External(Box::new(e)))?;
                    match source.kind {
                        TableKind::Table {
                            format,
                            location: Some(location),
                            partition_by,
                            is_external,
                            properties,
                            ..
                        } => (
                            format.to_lowercase(),
                            location,
                            Some(
                                partition_by
                                    .into_iter()
                                    .map(|field| field.column)
                                    .collect::<Vec<_>>(),
                            ),
                            !is_external,
                            properties.iter().any(|(key, value)| {
                                key == MIGRATION_BACKUP_PROPERTY && value == "true"
                            }),
                        ),
                        _ => return plan_err!("add_files source must be a stored file table"),
                    }
                }
            };
        if !supports_import_format(&format) {
            return plan_err!("Unsupported add_files source format: {format}");
        }
        let catalog_source = declared_parts.is_some();
        let declared_spec = declared_parts
            .as_deref()
            .map(|names| self.source_spec(metadata, names))
            .transpose()?;
        let metadata_dir =
            resolve_same_store_metadata_location_from_properties(&metadata.properties, table_url)?;
        let catalog_partitions = if let Some(names) = &declared_parts {
            // An unselected partition may own the requested manifest directory.
            // Only push the filter down when no custom path needs validation.
            let values = if metadata_dir.is_some() {
                vec![None; names.len()]
            } else {
                names
                    .iter()
                    .map(|name| {
                        filter
                            .get(&name.to_lowercase())
                            .map(|value| (*value).clone())
                    })
                    .collect::<Vec<_>>()
            };
            ctx.extension::<CatalogManager>()?
                .list_file_partitions(parts, &values)
                .await
                .map_err(|e| DataFusionError::External(Box::new(e)))?
        } else {
            None
        };
        let scan = output_schema.source_scan(
            declared_parts.as_deref(),
            catalog_partitions.is_some(),
            backup_source,
        );
        let check_directory = |source: &url::Url| -> Result<()> {
            if let Some(target) = &metadata_dir {
                super::migration::check_metadata_location(scan, source, target)?;
            }
            Ok(())
        };
        let sources = match catalog_partitions {
            Some(partitions) => {
                // Registered partitions can live outside the table root.
                if metadata_dir.is_some() && matches!(scan, SourceScan::Snapshot) {
                    check_directory(&catalog_directory_url(location)?)?;
                }
                let names = declared_parts.as_deref().unwrap_or_default();
                let mut sources = Vec::new();
                for partition in partitions {
                    if partition.values.len() != names.len() {
                        return plan_err!(
                            "Catalog partition value count does not match its columns"
                        );
                    }
                    let values = names
                        .iter()
                        .cloned()
                        .zip(partition.values)
                        .collect::<Vec<_>>();
                    let selected = !values.iter().any(|(key, value)| {
                        filter
                            .get(&key.to_lowercase())
                            .is_some_and(|wanted| *wanted != value)
                    });
                    if !selected && metadata_dir.is_none() {
                        continue;
                    }
                    let location = partition.location.ok_or_else(|| {
                        DataFusionError::Plan(
                            "Catalog partition is missing its storage location".into(),
                        )
                    })?;
                    let source_url = catalog_directory_url(location)?;
                    check_directory(&source_url)?;
                    if selected {
                        sources.push((
                            source_url,
                            partition.format.resolve(&format),
                            (!names.is_empty()).then_some(values),
                        ));
                    }
                }
                sources
            }
            None => {
                let source_url = if catalog_source {
                    catalog_directory_url(location)?
                } else {
                    crate::lake_source::IcebergLakeSource::parse_table_url(vec![location]).await?
                };
                check_directory(&source_url)?;
                vec![(source_url, format, None)]
            }
        };
        // A path source has no declared columns. Preserve spec/filter validation when no
        // historical spec accepts the supplied keys.
        let prune_directories = !filter.is_empty()
            && metadata.partition_specs.iter().any(|spec| {
                self.filter
                    .keys()
                    .all(|key| spec.fields().iter().any(|field| &field.name == key))
            });
        let list_concurrency = self.parallelism.max(DEFAULT_MANIFEST_FETCH_CONCURRENCY);
        let mut prepared_sources = Vec::with_capacity(sources.len());
        for (source_url, format, registered_partition) in sources {
            if !supports_import_format(&format) {
                return plan_err!("Unsupported add_files partition format: {format}");
            }
            validate_source_store(&source_url, table_url)?;
            let source_store = ctx
                .runtime_env()
                .object_store_registry
                .get_store(&source_url)?;
            let prefix = object_store::path::Path::from_url_path(source_url.path())?;
            prepared_sources.push((
                source_url,
                format,
                registered_partition,
                source_store,
                prefix,
            ));
        }

        let (source_concurrency, directory_concurrency) =
            listing_concurrency(prepared_sources.len(), list_concurrency);
        let source_futures: Vec<_> = prepared_sources
            .into_iter()
            .map(
                |(source_url, format, registered_partition, source_store, prefix)| {
                    let filter = &filter;
                    let metadata_dir = &metadata_dir;
                    async move {
                        let single_file = if catalog_source {
                            None
                        } else {
                            match source_store.head(&prefix).await {
                                Ok(file) => Some(file),
                                Err(object_store::Error::NotFound { .. }) => None,
                                Err(error) => return Err(DataFusionError::from(error)),
                            }
                        };
                        let mut local_pruned = false;
                        let objects = if let Some(file) = single_file {
                            vec![file]
                        } else {
                            let check_local =
                                source_url.scheme() == "file" && metadata_dir.is_some();
                            let mut frontier = vec![(prefix.clone(), true)];
                            let mut files = Vec::new();
                            while !frontier.is_empty() {
                                let dir_futures: Vec<_> = frontier
                                    .into_iter()
                                    .map(|(directory, selected)| {
                                        let source_store = source_store.clone();
                                        async move {
                                            // TODO: Check for dangling local symlinks that this listing skips.
                                            // Creating the metadata directory can make new manifests visible
                                            // through those links to readers of the source table.
                                            let listing = source_store
                                                .list_with_delimiter(Some(&directory))
                                                .await?;
                                            Ok::<_, DataFusionError>((directory, selected, listing))
                                        }
                                    })
                                    .collect();
                                let mut listings = futures::stream::iter(dir_futures)
                                    .buffered(directory_concurrency);

                                let mut next_frontier = Vec::new();
                                while let Some((directory, selected, listing)) =
                                    listings.try_next().await?
                                {
                                    if selected {
                                        // S3 can list a zero-byte directory marker as the prefix itself.
                                        files.extend(
                                            listing
                                                .objects
                                                .into_iter()
                                                .filter(|object| object.location != directory),
                                        );
                                    }
                                    for child in listing.common_prefixes {
                                        let Some(segment) =
                                            child.filename().filter(|s| !is_hidden_path_name(s))
                                        else {
                                            continue;
                                        };
                                        let partition = segment
                                            .split_once('=')
                                            .filter(|_| registered_partition.is_none());
                                        let mut import_child = selected;
                                        if let Some((name, value)) = partition {
                                            if selected
                                                && prune_directories
                                                && let Some(expected) = filter
                                                    .get(&decode_partition(name)?.to_lowercase())
                                                && **expected != decode_partition(value)?
                                            {
                                                local_pruned = true;
                                                import_child = false;
                                            }
                                        } else if !migration || backup_source {
                                            import_child = false;
                                        }
                                        // A visible symlink can alias the manifest directory anywhere
                                        // below the source. Inspect excluded subtrees without importing them.
                                        if check_local
                                            && match scan {
                                                SourceScan::Snapshot | SourceScan::Recursive => {
                                                    true
                                                }
                                                SourceScan::HivePartitions => partition.is_some(),
                                                SourceScan::Direct => false,
                                            }
                                        {
                                            let mut child_url = source_url.clone();
                                            child_url
                                                .path_segments_mut()
                                                .map_err(|()| {
                                                    DataFusionError::Plan(format!(
                                                        "Invalid file URL: {source_url}"
                                                    ))
                                                })?
                                                .clear()
                                                .extend(child.parts());
                                            check_directory(&child_url)?;
                                        } else if !import_child {
                                            continue;
                                        }
                                        next_frontier.push((child, import_child));
                                    }
                                }
                                frontier = next_frontier;
                            }
                            files
                        };
                        if objects.is_empty() && source_url.scheme() == "file" {
                            let path = source_url.to_file_path().map_err(|_| {
                                DataFusionError::Plan(format!("Invalid local source: {source_url}"))
                            })?;
                            // A managed file table may have no warehouse directory until its first write.
                            let allow_missing = self.ignore_missing_files
                                || (managed_source && registered_partition.is_none());
                            if let Err(error) = tokio::fs::metadata(path).await
                                && !(allow_missing && error.kind() == std::io::ErrorKind::NotFound)
                            {
                                return Err(error.into());
                            }
                        }
                        Ok::<_, DataFusionError>((
                            objects,
                            local_pruned,
                            source_url,
                            format,
                            registered_partition,
                            source_store,
                            prefix,
                        ))
                    }
                },
            )
            .collect();
        let mut listed_sources = futures::stream::iter(source_futures).buffered(source_concurrency);

        let mut pruned_directory = false;
        let mut candidates = vec![];
        let mut inferred_names = declared_parts;
        while let Some((
            objects,
            local_pruned,
            source_url,
            format,
            registered_partition,
            source_store,
            prefix,
        )) = listed_sources.try_next().await?
        {
            pruned_directory |= local_pruned;
            for object in objects {
                let Some(relative) = object
                    .location
                    .as_ref()
                    .strip_prefix(prefix.as_ref())
                    .map(|p| p.trim_start_matches('/'))
                else {
                    continue;
                };
                let segments = relative.split('/').collect::<Vec<_>>();
                if segments.iter().any(|p| is_hidden_path_name(p))
                    || object.location.filename().is_some_and(is_metadata_file)
                {
                    continue;
                }
                let directories = &segments[..segments.len() - 1];
                // A retained migration backup only scans root files and Hive partition
                // directories. Reject other visible files before publishing either table.
                if migration
                    && directories
                        .iter()
                        .any(|s| !s.contains('=') || registered_partition.is_some())
                {
                    return plan_err!(
                        "Cannot import file in an unsupported subdirectory: {}",
                        object.location
                    );
                }
                let partition = match &registered_partition {
                    Some(partition) => partition.clone(),
                    None => {
                        let mut partition = vec![];
                        for segment in directories {
                            if let Some((name, value)) = segment.split_once('=') {
                                partition.push((decode_partition(name)?, decode_partition(value)?));
                            }
                        }
                        partition
                    }
                };
                let names = partition
                    .iter()
                    .map(|(name, _)| name.clone())
                    .collect::<Vec<_>>();
                if let Some(expected) = &inferred_names {
                    if expected
                        .iter()
                        .map(|n| n.to_lowercase())
                        .collect::<Vec<_>>()
                        != names.iter().map(|n| n.to_lowercase()).collect::<Vec<_>>()
                    {
                        return plan_err!("Conflicting partition columns in add_files source");
                    }
                } else {
                    inferred_names = Some(names);
                }
                candidates.push((
                    object,
                    partition,
                    source_store.clone(),
                    source_url.clone(),
                    format.clone(),
                ));
            }
        }
        if inferred_names.is_none() && pruned_directory {
            return plan_err!("Cannot find any matching partitions in table");
        }
        let spec = match declared_spec {
            Some(spec) => spec,
            None => self.source_spec(metadata, &inferred_names.unwrap_or_default())?,
        };
        let schema = metadata
            .current_schema()
            .ok_or_else(|| DataFusionError::Plan("Missing current Iceberg schema".into()))?;
        if !catalog_source && !spec.is_unpartitioned() && candidates.is_empty() {
            return plan_err!("Cannot find any matching partitions in table");
        }
        let expected = migration.then(|| Arc::new(ImportSchema::new(schema)));
        let collect_metrics = !migration
            && candidates
                .iter()
                .any(|(_, _, _, _, format)| format == "parquet");
        let mut mapping_update = None;
        let mapping = match metadata.properties.get(DEFAULT_SCHEMA_NAME_MAPPING) {
            Some(json) if collect_metrics => {
                let mapping: NameMapping = serde_json::from_str(json).map_err(|e| {
                    DataFusionError::Plan(format!("Invalid Iceberg name mapping: {e}"))
                })?;
                Some(mapping)
            }
            Some(_) => None,
            None => {
                let mapping =
                    NameMapping::new(schema.fields().iter().map(|f| mapped_field(f)).collect());
                mapping_update = Some(TableUpdate::SetProperties {
                    updates: HashMap::from([(
                        DEFAULT_SCHEMA_NAME_MAPPING.into(),
                        serde_json::to_string(&mapping)
                            .map_err(|e| DataFusionError::External(Box::new(e)))?,
                    )]),
                });
                collect_metrics.then_some(mapping)
            }
        };
        let mapping_fingerprint = mapping.as_ref().map(NameMapping::fingerprint).transpose()?;
        let parquet_metrics = mapping
            .map(|mapping| ImportMetrics::new(metadata, schema, mapping))
            .transpose()?;
        let files = futures::stream::iter(
            candidates
                .into_iter()
                .map(|(object, partition, source_store, source_url, format)| {
                    let expected = expected.clone();
                    let parquet_metrics = parquet_metrics.as_ref();
                    async move {
                        let partition = partition
                            .iter()
                            .zip(spec.fields())
                            .map(|((_, value), field)| {
                                let field =
                                    schema.field_by_id(field.source_id).ok_or_else(|| {
                                        DataFusionError::Plan(
                                            "Missing partition source field".into(),
                                        )
                                    })?;
                                if value == "__HIVE_DEFAULT_PARTITION__" {
                                    return Ok(None);
                                }
                                if *field.field_type == Type::Primitive(PrimitiveType::String) {
                                    return Ok(Some(Literal::Primitive(PrimitiveLiteral::String(
                                        value.clone(),
                                    ))));
                                }
                                Literal::try_from_str(value, &field.field_type)
                                    .map_err(DataFusionError::Plan)
                            })
                            .collect::<Result<Vec<_>>>()?;
                        let (file_format, record_count, mut metrics) = match import_file_metrics(
                            source_store.clone(),
                            &object,
                            &format,
                            expected,
                            parquet_metrics,
                        )
                        .await
                        {
                            Ok(metrics) => metrics,
                            Err(_)
                                if self.ignore_missing_files
                                    && matches!(
                                        source_store.head(&object.location).await,
                                        Err(object_store::Error::NotFound { .. })
                                    ) =>
                            {
                                return Ok(None);
                            }
                            Err(error) => return Err(error),
                        };
                        if parquet_metrics.is_some() {
                            check_partition_metrics(&mut metrics, spec, &partition, record_count);
                        }
                        let file_path = format!(
                            "{}/{}",
                            &source_url[..url::Position::BeforePath],
                            object.location
                        );
                        Ok::<_, DataFusionError>(Some(DataFile {
                            content: DataContentType::Data,
                            file_path,
                            file_format,
                            partition,
                            record_count,
                            file_size_in_bytes: object.size,
                            column_sizes: metrics.column_sizes,
                            value_counts: metrics.value_counts,
                            null_value_counts: metrics.null_value_counts,
                            nan_value_counts: metrics.nan_value_counts,
                            lower_bounds: metrics.lower_bounds,
                            upper_bounds: metrics.upper_bounds,
                            block_size_in_bytes: None,
                            key_metadata: None,
                            split_offsets: vec![],
                            equality_ids: vec![],
                            sort_order_id: None,
                            first_row_id: None,
                            partition_spec_id: spec.spec_id(),
                            referenced_data_file: None,
                            content_offset: None,
                            content_size_in_bytes: None,
                        }))
                    }
                    .boxed()
                })
                .collect::<Vec<_>>(),
        )
        .buffer_unordered(self.parallelism)
        .try_filter_map(futures::future::ok)
        .try_collect::<Vec<_>>()
        .await?;
        if self.check_duplicates {
            let mut seen_paths = collect_live_files(store, metadata, list_concurrency, |file| {
                store.resolve_to_absolute_path(&file.file_path).map(Some)
            })
            .await?
            .into_iter()
            .collect::<HashSet<_>>();
            for file in &files {
                if !seen_paths.insert(store.resolve_to_absolute_path(&file.file_path)?) {
                    return exec_err!(
                        "Cannot add file already referenced by the table or repeated in this import: {}",
                        file.file_path
                    );
                }
            }
        }
        let report_partitions = files.is_empty()
            || (catalog_source && spec.is_unpartitioned())
            || (metadata.format_version == FormatVersion::V1
                && !metadata
                    .properties
                    .get("compatibility.snapshot-id-inheritance.enabled")
                    .is_some_and(|v| v.eq_ignore_ascii_case("true")));
        let mut operation = prepare_append(
            store,
            table_url,
            metadata,
            spec,
            files,
            report_partitions,
            mapping_fingerprint,
            output_schema,
        )
        .await?;
        operation.updates.extend(mapping_update);
        Ok(operation)
    }
    fn source_spec<'a>(
        &self,
        metadata: &'a TableMetadata,
        names: &[String],
    ) -> Result<&'a PartitionSpec> {
        let spec = metadata.partition_specs.iter().find(|spec| {
            spec.fields().iter().all(|f| f.transform == Transform::Identity)
                && spec.fields().iter().map(|f| f.name.to_lowercase()).eq(names.iter().map(|n| n.to_lowercase()))
        }).ok_or_else(|| DataFusionError::Plan(format!("Cannot find a partition spec that matches the partition columns {names:?} in input table")))?;
        if self
            .filter
            .keys()
            .any(|key| !spec.fields().iter().any(|f| &f.name == key))
        {
            return plan_err!("Partition filter refers to columns that are not partitioned");
        }
        if spec.is_unpartitioned() && !self.filter.is_empty() {
            return plan_err!("Cannot use partition filter with an unpartitioned table");
        }
        Ok(spec)
    }
}

fn validate_source_store(source_url: &url::Url, table_url: &url::Url) -> Result<()> {
    if source_url.scheme() != table_url.scheme() || source_url.authority() != table_url.authority()
    {
        return plan_err!("add_files requires source and target to use the same object store");
    }
    Ok(())
}

struct ImportMetrics<'a> {
    schema: &'a Schema,
    aliases: HashMap<i32, Vec<String>>,
    config: MetricsConfig,
}

impl<'a> ImportMetrics<'a> {
    fn new(metadata: &TableMetadata, schema: &'a Schema, mapping: NameMapping) -> Result<Self> {
        let order = metadata
            .sort_orders
            .iter()
            .find(|order| Some(order.order_id as i32) == metadata.default_sort_order_id)
            .cloned()
            .unwrap_or_else(SortOrder::unsorted_order);
        let config = MetricsConfig::from_properties(schema, &order, &metadata.properties)
            .map_err(DataFusionError::Plan)?;
        Ok(Self {
            schema,
            aliases: mapping.field_names().map_err(DataFusionError::Plan)?,
            config,
        })
    }
}

/// A Hive file can retain a physical copy of the identity partition column.
/// If the footer contradicts the path, combining the two can prune every row.
/// Keep sizes and the statistics for independent columns.
fn check_partition_metrics(
    metrics: &mut AggregatedMetadata,
    spec: &PartitionSpec,
    partition: &[Option<Literal>],
    rows: u64,
) {
    use crate::datasource::predicate::compare;
    for (field, value) in spec.fields().iter().zip(partition) {
        if field.transform != Transform::Identity {
            continue;
        }
        let id = field.source_id;
        let lower = metrics.lower_bounds.get(&id);
        let upper = metrics.upper_bounds.get(&id);
        let contradicts = match value {
            Some(Literal::Primitive(v)) => {
                lower.is_some_and(|b| compare(&b.literal, v).is_some_and(|o| o.is_gt()))
                    || upper.is_some_and(|b| compare(&b.literal, v).is_some_and(|o| o.is_lt()))
            }
            None => lower.is_some() || upper.is_some(),
            _ => false,
        };
        let expected_nulls = if value.is_none() { rows } else { 0 };
        if contradicts
            || metrics
                .null_value_counts
                .get(&id)
                .is_some_and(|count| *count != expected_nulls)
        {
            metrics.value_counts.remove(&id);
            metrics.null_value_counts.remove(&id);
            metrics.nan_value_counts.remove(&id);
            metrics.lower_bounds.remove(&id);
            metrics.upper_bounds.remove(&id);
        }
    }
}

async fn import_file_metrics(
    store: Arc<dyn object_store::ObjectStore>,
    object: &object_store::ObjectMeta,
    format: &str,
    expected: Option<Arc<ImportSchema>>,
    metrics: Option<&ImportMetrics<'_>>,
) -> Result<(DataFileFormat, u64, AggregatedMetadata)> {
    let mut reader = object_store::buffered::BufReader::new(store, object);
    match format {
        "parquet" => {
            use parquet::arrow::async_reader::AsyncFileReader;
            let metadata = reader.get_metadata(None).await?;
            if let Some(expected) = expected {
                expected
                    .validate_parquet(metadata.file_metadata().schema_descr(), &object.location)?;
            }
            let rows = u64::try_from(metadata.file_metadata().num_rows())
                .map_err(|e| DataFusionError::External(Box::new(e)))?;
            let columns = if let Some(metrics) = metrics {
                let ids = super::import_schema::parquet_field_ids(
                    metadata.file_metadata(),
                    metrics.schema,
                    &metrics.aliases,
                )?;
                imported_parquet_metrics(&metadata, metrics.schema, &metrics.config, &ids)
                    .map_err(DataFusionError::Execution)?
            } else {
                AggregatedMetadata::default()
            };
            Ok((DataFileFormat::Parquet, rows, columns))
        }
        "avro" => {
            let path = object.location.clone();
            tokio::task::spawn_blocking(move || {
                let mut sync_reader = tokio_util::io::SyncIoBridge::new(reader);
                let sync_marker = {
                    let avro_reader = datafusion::arrow_avro::reader::ReaderBuilder::new()
                        .build(&mut sync_reader)?;
                    if let Some(expected) = expected {
                        let header =
                            avro_reader
                                .avro_header()
                                .get("avro.schema")
                                .ok_or_else(|| {
                                    DataFusionError::Plan(format!("Missing Avro schema in {path}"))
                                })?;
                        expected.validate_avro(header, &avro_reader.schema(), &path)?;
                    }
                    avro_reader.avro_header().sync()
                };
                let rows = count_avro_ocf_records(&mut sync_reader, sync_marker)?;
                Ok((DataFileFormat::Avro, rows, AggregatedMetadata::default()))
            })
            .await
            .map_err(|e| DataFusionError::External(Box::new(e)))?
        }
        _ => plan_err!("Unsupported add_files source format: {format}"),
    }
}

fn read_avro_varlong<R: std::io::BufRead>(reader: &mut R) -> Result<i64> {
    let mut raw: u64 = 0;
    let mut shift = 0u32;
    let mut byte = [0u8; 1];
    loop {
        reader
            .read_exact(&mut byte)
            .map_err(|e| DataFusionError::Execution(format!("Invalid Avro block header: {e}")))?;
        let b = byte[0];
        if shift == 63 && b > 1 {
            return exec_err!("Avro varint overflow");
        }
        raw |= ((b & 0x7f) as u64) << shift;
        if b & 0x80 == 0 {
            let decoded = ((raw >> 1) as i64) ^ (-((raw & 1) as i64));
            return Ok(decoded);
        }
        shift += 7;
        if shift > 63 {
            return exec_err!("Avro varint overflow");
        }
    }
}

fn skip_buf_bytes<R: std::io::BufRead + std::io::Seek>(
    reader: &mut R,
    mut to_skip: u64,
) -> Result<()> {
    if to_skip == 0 {
        return Ok(());
    }
    let buf_len = reader
        .fill_buf()
        .map_err(|e| DataFusionError::Execution(format!("Failed reading Avro block: {e}")))?
        .len() as u64;
    if to_skip <= buf_len {
        reader.consume(to_skip as usize);
        return Ok(());
    }
    if buf_len > 0 {
        reader.consume(buf_len as usize);
        to_skip -= buf_len;
    }
    let delta = i64::try_from(to_skip)
        .map_err(|_| DataFusionError::Execution("Avro block byte length overflow".into()))?;
    reader
        .seek(std::io::SeekFrom::Current(delta))
        .map_err(|e| DataFusionError::Execution(format!("Failed seeking past Avro block: {e}")))?;
    Ok(())
}

/// Counts records in an Avro OCF stream positioned right after the header by
/// summing block header counts and skipping serialized block payloads without
/// decompressing or decoding rows.
fn count_avro_ocf_records<R: std::io::BufRead + std::io::Seek>(
    reader: &mut R,
    sync_marker: [u8; 16],
) -> Result<u64> {
    let mut rows = 0u64;
    let mut sync_buf = [0u8; 16];
    loop {
        let buf = reader
            .fill_buf()
            .map_err(|e| DataFusionError::Execution(format!("Failed reading Avro block: {e}")))?;
        if buf.is_empty() {
            break;
        }
        let block_count = read_avro_varlong(reader)?;
        let block_count = u64::try_from(block_count).map_err(|_| {
            DataFusionError::Execution(format!(
                "Avro block record count cannot be negative: {block_count}"
            ))
        })?;
        let block_byte_len = read_avro_varlong(reader)?;
        let block_byte_len = u64::try_from(block_byte_len).map_err(|_| {
            DataFusionError::Execution(format!(
                "Avro block byte length cannot be negative: {block_byte_len}"
            ))
        })?;
        rows = rows
            .checked_add(block_count)
            .ok_or_else(|| DataFusionError::Execution("Avro record count overflow".into()))?;
        skip_buf_bytes(reader, block_byte_len)?;
        reader.read_exact(&mut sync_buf).map_err(|e| {
            DataFusionError::Execution(format!("Truncated Avro block sync marker: {e}"))
        })?;
        if sync_buf != sync_marker {
            return exec_err!("Avro block sync marker mismatch");
        }
    }
    Ok(rows)
}

fn decode_partition(value: &str) -> Result<String> {
    let mut bytes = vec![];
    let mut input = value.as_bytes().iter().copied();
    while let Some(byte) = input.next() {
        if byte == b'%' {
            let hi = input.next().and_then(|b| (b as char).to_digit(16));
            let lo = input.next().and_then(|b| (b as char).to_digit(16));
            match (hi, lo) {
                (Some(hi), Some(lo)) => bytes.push((hi * 16 + lo) as u8),
                _ => return plan_err!("Invalid partition path escape"),
            }
        } else {
            bytes.push(byte);
        }
    }
    String::from_utf8(bytes).map_err(|e| DataFusionError::Plan(e.to_string()))
}

async fn prepare_append(
    store: &StoreContext,
    table_url: &url::Url,
    metadata: &TableMetadata,
    spec: &PartitionSpec,
    files: Vec<DataFile>,
    report_partitions: bool,
    mapping_fingerprint: Option<String>,
    output_schema: ImportOutput,
) -> Result<PreparedSnapshotOperation> {
    let schema = metadata
        .current_schema()
        .ok_or_else(|| DataFusionError::Plan("Missing schema".into()))?;
    let snapshot_id = (uuid::Uuid::new_v4().as_u128() as i64) & i64::MAX;
    let sequence_number = if metadata.format_version == FormatVersion::V1 {
        0
    } else {
        metadata
            .last_sequence_number
            .checked_add(1)
            .ok_or_else(|| DataFusionError::Execution("Sequence number overflow".into()))?
    };
    let first_row_id =
        (metadata.format_version == FormatVersion::V3).then_some(metadata.next_row_id.unwrap_or(0));
    let count = files.len() as i64;
    let sum = |get: fn(&DataFile) -> u64| {
        files.iter().try_fold(0u64, |total, file| {
            total
                .checked_add(get(file))
                .ok_or_else(|| DataFusionError::Execution("Imported file totals overflow".into()))
        })
    };
    let rows = sum(|file| file.record_count)?;
    let size = sum(|file| file.file_size_in_bytes)?;
    let partitions = if report_partitions {
        Some(
            files
                .iter()
                .map(|f| &f.partition)
                .collect::<HashSet<_>>()
                .len() as i64,
        )
    } else {
        None
    };
    let mut manifests = vec![];
    let mut list = ManifestListWriter::new();
    let parents = scan_manifests(
        store,
        metadata,
        &ManifestScope {
            snapshots: SnapshotScope::Current,
            content: None,
        },
    )
    .await?;
    let mut next_row_id = first_row_id;
    let mut inputs = Vec::with_capacity(parents.len() + 1);
    if !files.is_empty() {
        let header = ManifestMetadata::new(
            Arc::new(schema.clone()),
            metadata.current_schema_id,
            spec.clone(),
            metadata.format_version,
            ManifestContentType::Data,
        );
        // Spark imports partition manifests directly when snapshot IDs can be inherited.
        let entry_snapshot_id =
            if !spec.is_unpartitioned() && metadata.format_version >= FormatVersion::V2 {
                None
            } else {
                Some(snapshot_id)
            };
        let mut writer = ManifestWriter::new(entry_snapshot_id, None, header);
        for file in files {
            writer.add(file);
        }
        inputs.push(
            ManifestInput::new(writer, sequence_number, snapshot_id, None)
                .map_err(DataFusionError::Execution)?,
        );
    }
    inputs.extend(parents.into_iter().map(ManifestInput::retained));
    let merge = ManifestMerge::from_properties(&metadata.properties)?;
    for bin in merge.bins(inputs) {
        let (mut descriptor, bytes) = merge_bin(
            store,
            bin,
            sequence_number,
            snapshot_id,
            metadata.format_version,
        )
        .await
        .map_err(DataFusionError::Execution)?
        .into_output();
        if let Some(bytes) = bytes {
            let filename = format!("add-files-{}.avro", uuid::Uuid::new_v4());
            let (path, manifest_uri) =
                crate::physical_plan::write_location::resolve_same_store_metadata_artifact(
                    &metadata.properties,
                    table_url,
                    &filename,
                )?;
            descriptor.manifest_path = manifest_uri;
            manifests.push((path, bytes));
        }
        if let Some(next) = &mut next_row_id {
            *next = crate::operations::snapshot::assign_manifest_row_ids(
                std::slice::from_mut(&mut descriptor),
                *next,
            )
            .map_err(DataFusionError::Execution)?;
        }
        list.append(descriptor);
    }
    let parent = metadata.current_snapshot();
    let list_filename = format!("snap-{snapshot_id}-{}.avro", uuid::Uuid::new_v4());
    let (list_path, manifest_list_uri) =
        crate::physical_plan::write_location::resolve_same_store_metadata_artifact(
            &metadata.properties,
            table_url,
            &list_filename,
        )?;
    let bytes = list
        .to_bytes_with_context(ManifestListWriteContext {
            version: metadata.format_version,
            snapshot_id,
            parent_snapshot_id: parent.map(|s| s.snapshot_id()),
            sequence_number,
            first_row_id,
        })
        .map_err(DataFusionError::Execution)?;
    manifests.push((list_path, bytes));
    let mut summary = Summary::new(Operation::Append)
        .with_property("added-data-files", count.to_string())
        .with_property("added-records", rows.to_string())
        .with_property("added-files-size", size.to_string());
    if let Some(fingerprint) = mapping_fingerprint {
        summary = summary.with_property(IMPORT_MAPPING_FINGERPRINT, fingerprint);
    }
    if let Some(partitions) = partitions {
        summary = summary.with_property("changed-partition-count", partitions.to_string());
    }
    for (key, added) in [
        ("total-data-files", count as u64),
        ("total-records", rows),
        ("total-files-size", size),
        ("total-delete-files", 0),
        ("total-position-deletes", 0),
        ("total-equality-deletes", 0),
    ] {
        if parent.is_some_and(|s| !s.summary.additional_properties.contains_key(key)) {
            continue;
        }
        let previous = parent
            .and_then(|s| s.summary.additional_properties.get(key))
            .map(|s| s.parse::<u64>())
            .transpose()
            .map_err(|e| DataFusionError::Execution(e.to_string()))?
            .unwrap_or(0);
        summary = summary.with_property(
            key,
            previous
                .checked_add(added)
                .ok_or_else(|| DataFusionError::Execution("Snapshot totals overflow".into()))?
                .to_string(),
        );
    }
    let mut snapshot = SnapshotBuilder::new()
        .with_snapshot_id(snapshot_id)
        .with_sequence_number(sequence_number)
        .with_schema_id(metadata.current_schema_id)
        .with_manifest_list(manifest_list_uri)
        .with_summary(summary);
    if let Some(parent) = parent {
        snapshot = snapshot.with_parent_snapshot_id(parent.snapshot_id());
    }
    if let (Some(start), Some(next)) = (first_row_id, next_row_id) {
        snapshot = snapshot
            .with_first_row_id(start)
            .with_added_rows(next - start);
    }
    let retention = metadata
        .refs
        .get(MAIN_BRANCH)
        .map(|r| r.retention.clone())
        .unwrap_or(SnapshotRetention::Branch {
            min_snapshots_to_keep: None,
            max_snapshot_age_ms: None,
            max_ref_age_ms: None,
        });
    let updates = vec![
        TableUpdate::AddSnapshot {
            snapshot: snapshot.build().map_err(DataFusionError::Execution)?,
        },
        TableUpdate::SetSnapshotRef {
            ref_name: MAIN_BRANCH.into(),
            reference: SnapshotReference {
                snapshot_id,
                retention,
            },
        },
    ];
    Ok(PreparedSnapshotOperation {
        changed: true,
        requirements: vec![
            TableRequirement::RefSnapshotIdMatch {
                r#ref: MAIN_BRANCH.into(),
                snapshot_id: parent.map(|s| s.snapshot_id()),
            },
            TableRequirement::CurrentSchemaIdMatch {
                current_schema_id: metadata.current_schema_id,
            },
            TableRequirement::DefaultSpecIdMatch {
                default_spec_id: metadata.default_spec_id,
            },
        ],
        updates,
        staged_files: manifests,
        output: output_schema.batch(count, partitions)?,
    })
}

fn mapped_field(field: &NestedField) -> MappedField {
    let fields = match field.field_type.as_ref() {
        Type::Struct(s) => s.fields().iter().map(|f| mapped_field(f)).collect(),
        Type::List(l) => vec![mapped_field(&l.element_field)],
        Type::Map(m) => vec![mapped_field(&m.key_field), mapped_field(&m.value_field)],
        Type::Primitive(_) => vec![],
    };
    MappedField::new(Some(field.id), vec![field.name.clone()], fields)
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::sync::atomic::Ordering;

    use datafusion::arrow::array::{ArrayRef, RecordBatch, StringArray};
    use object_store::ObjectStoreExt;
    use object_store::buffered::DEFAULT_BUFFER_SIZE;
    use object_store::memory::InMemory;

    use super::{ImportOutput, SourceScan, import_file_metrics, validate_source_store};
    use crate::io::test_store::TestStore;

    #[test]
    fn recursive_listings_share_one_concurrency_limit() {
        for (sources, expected) in [(0, (1, 16)), (1, (1, 16)), (3, (3, 5)), (32, (16, 1))] {
            assert_eq!(super::listing_concurrency(sources, 16), expected);
        }
    }

    #[test]
    fn synthetic_unpartitioned_hms_entry_uses_the_table_reader() {
        let schema = Arc::new(datafusion::arrow::datatypes::Schema::empty());
        let add = ImportOutput::AddFiles(schema.clone());
        let registration = ImportOutput::Migrate {
            schema: schema.clone(),
            marks_backup_atomically: false,
        };
        let atomic = ImportOutput::Migrate {
            schema,
            marks_backup_atomically: true,
        };
        assert!(matches!(
            add.source_scan(Some(&[]), true, false),
            SourceScan::Recursive
        ));
        assert!(matches!(
            registration.source_scan(Some(&[]), true, false),
            SourceScan::Recursive
        ));
        assert!(matches!(
            registration.source_scan(Some(&["p".into()]), true, false),
            SourceScan::Direct
        ));
        assert!(matches!(
            atomic.source_scan(Some(&[]), false, false),
            SourceScan::HivePartitions
        ));
        assert!(matches!(
            add.source_scan(Some(&["p".into()]), true, false),
            SourceScan::Direct
        ));
    }

    #[test]
    fn source_store_includes_azure_container() -> Result<(), Box<dyn std::error::Error>> {
        let target = url::Url::parse("abfss://target@account.dfs.core.windows.net/table")?;
        let same = url::Url::parse("abfss://target@account.dfs.core.windows.net/source")?;
        let other = url::Url::parse("abfss://other@account.dfs.core.windows.net/source")?;
        validate_source_store(&same, &target)?;
        assert!(validate_source_store(&other, &target).is_err());
        Ok(())
    }

    #[tokio::test]
    async fn import_counts_with_bounded_object_reads() -> Result<(), Box<dyn std::error::Error>> {
        let values: Vec<_> = (0..256)
            .map(|i| format!("{i:04}{}", "x".repeat(16 * 1024)))
            .collect();
        let column: ArrayRef = Arc::new(StringArray::from(values.clone()));
        let batch = RecordBatch::try_from_iter([("value", column)])?;
        let mut parquet = Vec::new();
        let mut writer = parquet::arrow::ArrowWriter::try_new(&mut parquet, batch.schema(), None)?;
        writer.write(&batch)?;
        writer.close()?;
        let schema = apache_avro::Schema::parse_str(
            r#"{"type":"record","name":"row","fields":[{"name":"value","type":"string"}]}"#,
        )?;
        let mut writer = apache_avro::Writer::new(&schema, Vec::new())?;
        for value in values {
            writer.append_value(apache_avro::types::Value::Record(vec![(
                "value".into(),
                value.into(),
            )]))?;
        }
        let avro = writer.into_inner()?;
        let field = crate::spec::NestedField::optional(
            7,
            "value",
            crate::spec::Type::Primitive(crate::spec::PrimitiveType::String),
        );
        let mapping = crate::spec::NameMapping::new(vec![super::mapped_field(&field)]);
        let schema = crate::spec::Schema::builder()
            .with_fields([Arc::new(field)])
            .build()?;
        let metrics = super::ImportMetrics {
            schema: &schema,
            aliases: mapping.field_names()?,
            config: super::MetricsConfig::counts(),
        };
        for (format, bytes) in [("parquet", parquet), ("avro", avro)] {
            let size = bytes.len();
            assert!(size > DEFAULT_BUFFER_SIZE);
            let inner = Arc::new(InMemory::new());
            let path = format.into();
            inner.put(&path, bytes.into()).await?;
            let meta = inner.head(&path).await?;
            let store = Arc::new(TestStore::new(inner));
            let (_, rows, columns) =
                import_file_metrics(store.clone(), &meta, format, None, Some(&metrics)).await?;
            assert_eq!(rows, batch.num_rows() as u64);
            if format == "avro" {
                assert!(columns.value_counts.is_empty());
                assert!(store.largest_read.load(Ordering::Relaxed) <= DEFAULT_BUFFER_SIZE);
            } else {
                assert_eq!(columns.value_counts.get(&7), Some(&rows));
                assert!(store.bytes_read.load(Ordering::Relaxed) < size);
            }
        }
        Ok(())
    }

    #[tokio::test]
    async fn avro_fast_record_count_handles_empty_compressed_and_corrupt()
    -> Result<(), Box<dyn std::error::Error>> {
        let schema = apache_avro::Schema::parse_str(
            r#"{"type":"record","name":"row","fields":[{"name":"id","type":"int"},{"name":"payload","type":"string"}]}"#,
        )?;

        // Empty Avro file (0 rows, 0 blocks).
        let empty_avro = apache_avro::Writer::new(&schema, Vec::new())?.into_inner()?;
        let store = Arc::new(InMemory::new());
        let empty_path = "empty.avro".into();
        store.put(&empty_path, empty_avro.into()).await?;
        let meta = store.head(&empty_path).await?;
        let (_, rows, _) = import_file_metrics(store.clone(), &meta, "avro", None, None).await?;
        assert_eq!(rows, 0);

        // Multi-block deflate-compressed Avro file.
        let mut writer = apache_avro::Writer::with_codec(
            &schema,
            Vec::new(),
            apache_avro::Codec::Deflate(apache_avro::DeflateSettings::default()),
        )?;
        for i in 0..500i32 {
            writer.append_value(apache_avro::types::Value::Record(vec![
                ("id".into(), apache_avro::types::Value::Int(i)),
                (
                    "payload".into(),
                    format!("row-{i}-{}", "a".repeat(200)).into(),
                ),
            ]))?;
            if i % 100 == 99 {
                writer.flush()?;
            }
        }
        let compressed_avro = writer.into_inner()?;
        let compressed_path = "compressed.avro".into();
        store
            .put(&compressed_path, compressed_avro.clone().into())
            .await?;
        let meta = store.head(&compressed_path).await?;
        let (_, rows, _) = import_file_metrics(store.clone(), &meta, "avro", None, None).await?;
        assert_eq!(rows, 500);

        // Corrupt sync marker at the end of the file must fail loudly.
        let mut bad_sync = compressed_avro.clone();
        let last = bad_sync.len() - 1;
        bad_sync[last] ^= 0xff;
        let bad_sync_path = "bad_sync.avro".into();
        store.put(&bad_sync_path, bad_sync.into()).await?;
        let meta = store.head(&bad_sync_path).await?;
        assert!(
            import_file_metrics(store.clone(), &meta, "avro", None, None)
                .await
                .is_err()
        );

        // Truncated block payload must fail loudly.
        let truncated = compressed_avro[..compressed_avro.len() - 20].to_vec();
        let truncated_path = "truncated.avro".into();
        store.put(&truncated_path, truncated.into()).await?;
        let meta = store.head(&truncated_path).await?;
        assert!(
            import_file_metrics(store, &meta, "avro", None, None)
                .await
                .is_err()
        );
        Ok(())
    }
}
