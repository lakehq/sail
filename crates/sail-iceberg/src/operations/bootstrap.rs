// SPDX-License-Identifier: Apache-2.0

/// Bootstrap helper for creating the first snapshot in a new or empty Iceberg table
///
/// This module provides utilities for bootstrapping Iceberg tables when:
/// 1. The table metadata file doesn't exist (new table)
/// 2. The table metadata exists but has no current snapshot (e.g., after CREATE TABLE)
use std::collections::HashMap;
use std::sync::Arc;

use datafusion::execution::TaskContext;
use datafusion_common::{DataFusionError, Result};
use url::Url;

use crate::io::StoreContext;
use crate::operations::helpers::format_version_for_schema;
use crate::operations::metadata_commit::{
    BaseMetadataCodec, ExpiredMetadata, MetadataFileCommit, MetadataFileStyle,
    MetadataWriteOutcome, PreviousMetadataFile, previous_metadata_log_entry,
};
use crate::operations::{PreparedSnapshotCommit, SnapshotProducer, Transaction};
use crate::physical_plan::commit::IcebergCommitInfo;
use crate::spec::partition::PartitionSpec;
use crate::spec::schema::Schema as IcebergSchema;
use crate::spec::snapshots::{MAIN_BRANCH, SnapshotBuilder};
use crate::spec::{FormatVersion, SortOrder, TableMetadata};
use crate::table::metadata_loader::metadata_file_version_from_path;
use crate::utils::WritePathMode;

/// Strategy for persisting metadata during bootstrap
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PersistStrategy {
    /// Generate and write a new version of the metadata file (standard Iceberg approach)
    NewVersion,
    /// Generate and write a new UUID-style metadata file for catalog-backed tables.
    NewUuidVersion,
}

/// Metadata file naming style for bootstrapping a table with no metadata files.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NewTableMetadataStyle {
    /// Hadoop/path table convention: `metadata/v1.metadata.json`.
    Hadoop,
    /// Catalog table convention: `metadata/00000-<uuid>.metadata.json`.
    Uuid,
}

#[derive(Debug)]
pub struct BootstrapResult {
    pub table_metadata: TableMetadata,
    /// Object-store path for the written metadata file.
    ///
    /// Relative to `store.base` when `write.metadata.path` is configured for a unique commit,
    /// and relative to `store.prefixed` otherwise.
    pub metadata_file: String,
    /// Full metadata file URI or location published to the catalog.
    pub metadata_location: String,
    pub(crate) expired: ExpiredMetadata,
}

struct PreparedMetadataVersion {
    table_metadata: TableMetadata,
    publication: MetadataFileCommit,
    expired: ExpiredMetadata,
}

fn initial_metadata_version(metadata_style: NewTableMetadataStyle) -> i32 {
    match metadata_style {
        NewTableMetadataStyle::Hadoop => 1,
        NewTableMetadataStyle::Uuid => 0,
    }
}

fn prepare_metadata_version(
    table_url: &Url,
    mut table_metadata: TableMetadata,
    version: i32,
    metadata_style: NewTableMetadataStyle,
    base_codec: BaseMetadataCodec,
) -> Result<PreparedMetadataVersion> {
    let style = match metadata_style {
        NewTableMetadataStyle::Hadoop => MetadataFileStyle::Versioned(base_codec),
        NewTableMetadataStyle::Uuid => MetadataFileStyle::Unique,
    };
    let (publication, expired) =
        MetadataFileCommit::prepare_update(table_url, &mut table_metadata, version, style)?;
    Ok(PreparedMetadataVersion {
        table_metadata,
        publication,
        expired,
    })
}

async fn publish_metadata_version(
    store_ctx: &StoreContext,
    prepared: PreparedMetadataVersion,
    mut snapshot: Option<PreparedSnapshotCommit>,
) -> Result<BootstrapResult> {
    let PreparedMetadataVersion {
        table_metadata,
        publication,
        expired,
    } = prepared;
    let conflict = || {
        DataFusionError::Plan(
            "Iceberg bootstrap conflict: metadata version already exists; replan the operation"
                .into(),
        )
    };
    let preflight = match publication.replacement_version_exists(store_ctx).await {
        Ok(false) => Ok(()),
        Ok(true) => Err(conflict()),
        Err(error) => Err(error),
    };
    if let Err(error) = preflight {
        if let Some(snapshot) = snapshot {
            snapshot.cleanup().await;
        }
        return Err(error);
    }
    if let Some(snapshot) = snapshot.as_mut() {
        snapshot.publication_started();
    }
    // Do not retry with writer outputs prepared against a potentially replaced schema/spec.
    match publication.write_replacement(store_ctx).await? {
        MetadataWriteOutcome::Written => {
            if let Some(snapshot) = snapshot {
                snapshot.commit_succeeded();
            }
        }
        MetadataWriteOutcome::Conflict => {
            if let Some(mut snapshot) = snapshot {
                snapshot.publication_did_not_happen();
                snapshot.cleanup().await;
            }
            return Err(conflict());
        }
    }
    // A versioned file can still be awaiting catalog registration.
    let expired = if publication.write_hint(store_ctx).await {
        expired
    } else {
        ExpiredMetadata::default()
    };

    Ok(BootstrapResult {
        expired,
        table_metadata,
        metadata_file: publication.path().to_string(),
        metadata_location: publication.location().to_string(),
    })
}

async fn write_metadata_version(
    table_url: &Url,
    store_ctx: &StoreContext,
    table_metadata: TableMetadata,
    version: i32,
    metadata_style: NewTableMetadataStyle,
    base_codec: BaseMetadataCodec,
) -> Result<BootstrapResult> {
    let prepared = prepare_metadata_version(
        table_url,
        table_metadata,
        version,
        metadata_style,
        base_codec,
    )?;
    publish_metadata_version(store_ctx, prepared, None).await
}

pub(crate) async fn prepare_bootstrap_snapshot(
    table_url: &Url,
    store_ctx: &StoreContext,
    commit_info: &IcebergCommitInfo,
    table_metadata: &TableMetadata,
) -> Result<PreparedSnapshotCommit> {
    prepare_bootstrap_snapshot_for_commit(table_url, store_ctx, Some(commit_info), table_metadata)
        .await
}

pub(crate) async fn prepare_bootstrap_snapshot_for_commit(
    table_url: &Url,
    store_ctx: &StoreContext,
    commit_info: Option<&IcebergCommitInfo>,
    table_metadata: &TableMetadata,
) -> Result<PreparedSnapshotCommit> {
    let iceberg_schema = table_metadata
        .current_schema()
        .cloned()
        .ok_or_else(|| DataFusionError::Plan("No current schema in table metadata".to_string()))?;

    let partition_spec = table_metadata
        .default_partition_spec()
        .cloned()
        .unwrap_or_else(PartitionSpec::unpartitioned_spec);
    let format_version = table_metadata
        .format_version
        .max(format_version_for_schema(&iceberg_schema));
    let mut row_lineage_metadata = table_metadata.clone();
    let row_lineage_start_row_id = row_lineage_metadata.row_lineage_start_row_id();

    let empty_snapshot = SnapshotBuilder::new()
        .with_snapshot_id(0)
        .with_sequence_number(0)
        .with_manifest_list(String::new())
        .with_summary(crate::spec::snapshots::Summary::new(
            crate::spec::Operation::Append,
        ))
        .with_schema_id(iceberg_schema.schema_id())
        .build()
        .map_err(DataFusionError::Execution)?;

    let transaction = Transaction::new(
        table_url.to_string(),
        empty_snapshot,
        table_metadata.last_sequence_number,
    );
    let manifest_metadata = crate::spec::manifest::ManifestMetadata::new(
        Arc::new(iceberg_schema.clone()),
        iceberg_schema.schema_id(),
        partition_spec.clone(),
        format_version,
        crate::spec::ManifestContentType::Data,
    );

    let metadata_location =
        crate::physical_plan::write_location::resolve_same_store_metadata_location_from_properties(
            &table_metadata.properties,
            table_url,
        )?;
    let mut snapshot_producer = SnapshotProducer::new(
        &transaction,
        commit_info
            .map(|info| info.data_files.clone())
            .unwrap_or_default(),
        Some(store_ctx.clone()),
        Some(manifest_metadata),
    )
    .with_bootstrap(true)
    .with_metadata_location(metadata_location)
    .with_partition_specs(table_metadata.partition_specs.clone())
    .with_row_lineage_start_row_id(row_lineage_start_row_id)
    .with_write_path_mode(WritePathMode::Absolute)
    .with_commit_target(
        commit_info
            .map(|info| info.commit_target.clone())
            .unwrap_or_default(),
        Some(table_metadata),
    );

    let update_kind = if let Some(commit_info) = commit_info {
        snapshot_producer = snapshot_producer
            .mark_dynamic_partition_overwrite(commit_info.dynamic_partition_overwrite)
            .with_snapshot_properties(commit_info.snapshot_properties.clone())
            .with_action_summary_properties(
                commit_info
                    .action_summary
                    .as_ref()
                    .map(|summary| summary.properties())
                    .unwrap_or_default(),
            )
            .with_added_delete_files(commit_info.delete_files.clone());
        commit_info.snapshot_update_kind
    } else {
        crate::operations::SnapshotUpdateKind::FullOverwrite
    };
    snapshot_producer
        .prepare(update_kind)
        .await
        .map_err(DataFusionError::Execution)
}

/// Bootstrap a new table when no metadata file exists
///
/// This creates:
/// - A new manifest with the data files
/// - A new manifest list
/// - A new snapshot
/// - A new table metadata file (version 1)
/// - A version-hint file
pub async fn bootstrap_new_table(
    table_url: &Url,
    store_ctx: &StoreContext,
    commit_info: &IcebergCommitInfo,
) -> Result<TableMetadata> {
    Ok(bootstrap_new_table_with_style(
        table_url,
        store_ctx,
        commit_info,
        NewTableMetadataStyle::Hadoop,
    )
    .await?
    .table_metadata)
}

pub async fn bootstrap_new_table_with_style(
    table_url: &Url,
    store_ctx: &StoreContext,
    commit_info: &IcebergCommitInfo,
    metadata_style: NewTableMetadataStyle,
) -> Result<BootstrapResult> {
    bootstrap_new_table_with_style_and_context(
        None,
        table_url,
        store_ctx,
        commit_info,
        metadata_style,
    )
    .await
}

pub(crate) async fn bootstrap_new_table_with_style_and_context(
    ctx: Option<&TaskContext>,
    table_url: &Url,
    store_ctx: &StoreContext,
    commit_info: &IcebergCommitInfo,
    metadata_style: NewTableMetadataStyle,
) -> Result<BootstrapResult> {
    let iceberg_schema: IcebergSchema = commit_info
        .schema
        .clone()
        .ok_or_else(|| DataFusionError::Plan("Missing schema for bootstrap".to_string()))?;
    let partition_spec: PartitionSpec = commit_info
        .partition_spec
        .clone()
        .unwrap_or_else(PartitionSpec::unpartitioned_spec);
    let (format_version, table_properties) =
        crate::properties::metadata_properties_from_table_properties(
            &commit_info.table_properties,
        )?;
    let format_version = format_version.max(format_version_for_schema(&iceberg_schema));

    // Create a minimal transaction context (no parent snapshot)
    let empty_snapshot = SnapshotBuilder::new()
        .with_snapshot_id(0)
        .with_sequence_number(0)
        .with_manifest_list(String::new())
        .with_summary(crate::spec::snapshots::Summary::new(
            crate::spec::Operation::Append,
        ))
        .with_schema_id(iceberg_schema.schema_id())
        .build()
        .map_err(DataFusionError::Execution)?;

    let transaction = Transaction::new(table_url.to_string(), empty_snapshot, 0);
    let manifest_metadata = crate::spec::manifest::ManifestMetadata::new(
        Arc::new(iceberg_schema.clone()),
        iceberg_schema.schema_id(),
        partition_spec.clone(),
        format_version,
        crate::spec::ManifestContentType::Data,
    );
    let row_lineage_start_row_id = (format_version >= FormatVersion::V3).then_some(0);

    // Use SnapshotProducer in bootstrap mode
    let metadata_location =
        crate::physical_plan::write_location::resolve_same_store_metadata_location_from_properties(
            &table_properties,
            table_url,
        )?;
    let snapshot_producer = SnapshotProducer::new(
        &transaction,
        commit_info.data_files.clone(),
        Some(store_ctx.clone()),
        Some(manifest_metadata),
    )
    .with_bootstrap(true)
    .with_metadata_location(metadata_location)
    .mark_dynamic_partition_overwrite(commit_info.dynamic_partition_overwrite)
    .with_snapshot_properties(commit_info.snapshot_properties.clone())
    .with_action_summary_properties(
        commit_info
            .action_summary
            .as_ref()
            .map(|summary| summary.properties())
            .unwrap_or_default(),
    )
    .with_added_delete_files(commit_info.delete_files.clone())
    .with_partition_specs(vec![partition_spec.clone()])
    .with_row_lineage_start_row_id(row_lineage_start_row_id)
    .with_write_path_mode(WritePathMode::Absolute)
    .with_commit_target(commit_info.commit_target.clone(), None);

    let mut prepared_snapshot = snapshot_producer
        .prepare(commit_info.snapshot_update_kind)
        .await
        .map_err(DataFusionError::Execution)?;

    let mut table_metadata = TableMetadata {
        format_version,
        table_uuid: None,
        location: table_url.to_string(),
        last_sequence_number: 0,
        last_updated_ms: 0,
        last_column_id: iceberg_schema.highest_field_id(),
        schemas: vec![iceberg_schema.clone()],
        current_schema_id: iceberg_schema.schema_id(),
        partition_specs: vec![partition_spec.clone()],
        default_spec_id: partition_spec.spec_id(),
        last_partition_id: partition_spec.last_assigned_field_id(),
        properties: table_properties,
        current_snapshot_id: None,
        next_row_id: row_lineage_start_row_id,
        encryption_keys: vec![],
        snapshots: vec![],
        snapshot_log: vec![],
        metadata_log: vec![],
        sort_orders: vec![],
        default_sort_order_id: None,
        refs: std::collections::HashMap::new(),
        statistics: vec![],
        partition_statistics: vec![],
    };
    if let Err(error) = crate::operations::metadata_commit::apply_snapshot_actions(
        &mut table_metadata,
        prepared_snapshot.action_commit().updates(),
    ) {
        prepared_snapshot.cleanup().await;
        return Err(error);
    }
    if let Some(min_rows) = commit_info.write_statistics_min_rows
        && !commit_info.write_table_sketches.is_empty()
        && let Some(new_snapshot) =
            prepared_snapshot
                .action_commit()
                .updates()
                .iter()
                .find_map(|update| match update {
                    crate::spec::TableUpdate::AddSnapshot { snapshot } => Some(snapshot.clone()),
                    _ => None,
                })
        && let Some(crate::spec::TableUpdate::SetStatistics { statistics }) =
            crate::procedure::stats::table::stage_write_statistics(
                ctx,
                store_ctx,
                table_url,
                &table_metadata,
                &new_snapshot,
                crate::procedure::stats::table::WriteStatisticsCommitMode::Replace,
                &commit_info.write_table_sketches,
                commit_info.row_count,
                min_rows,
                &mut prepared_snapshot,
            )
            .await
    {
        table_metadata
            .statistics
            .retain(|file| file.snapshot_id != statistics.snapshot_id);
        table_metadata.statistics.push(statistics);
    }
    table_metadata.last_updated_ms = table_metadata
        .snapshot_log
        .last()
        .map_or_else(crate::utils::timestamp::monotonic_timestamp_ms, |entry| {
            entry.timestamp_ms
        });
    table_metadata.ensure_required_format_fields();

    let prepared_metadata = match prepare_metadata_version(
        table_url,
        table_metadata,
        initial_metadata_version(metadata_style),
        metadata_style,
        BaseMetadataCodec::capture(None)?,
    ) {
        Ok(prepared) => prepared,
        Err(error) => {
            prepared_snapshot.cleanup().await;
            return Err(error);
        }
    };
    publish_metadata_version(store_ctx, prepared_metadata, Some(prepared_snapshot)).await
}

pub async fn bootstrap_empty_table_metadata(
    table_url: &Url,
    store_ctx: &StoreContext,
    iceberg_schema: IcebergSchema,
    partition_spec: PartitionSpec,
    table_properties: &[(String, String)],
    metadata_style: NewTableMetadataStyle,
) -> Result<BootstrapResult> {
    let table_metadata =
        empty_table_metadata(table_url, iceberg_schema, partition_spec, table_properties)?;
    write_metadata_version(
        table_url,
        store_ctx,
        table_metadata,
        initial_metadata_version(metadata_style),
        metadata_style,
        BaseMetadataCodec::capture(None)?,
    )
    .await
}

pub(crate) fn empty_table_metadata(
    table_url: &Url,
    iceberg_schema: IcebergSchema,
    partition_spec: PartitionSpec,
    table_properties: &[(String, String)],
) -> Result<TableMetadata> {
    let (format_version, table_properties) =
        crate::properties::metadata_properties_from_table_properties(table_properties)?;
    let format_version = format_version.max(format_version_for_schema(&iceberg_schema));
    let commit_timestamp_ms = crate::utils::timestamp::monotonic_timestamp_ms();

    let mut table_metadata = TableMetadata {
        format_version,
        table_uuid: None,
        location: table_url.to_string(),
        last_sequence_number: 0,
        last_updated_ms: commit_timestamp_ms,
        last_column_id: iceberg_schema.highest_field_id(),
        schemas: vec![iceberg_schema.clone()],
        current_schema_id: iceberg_schema.schema_id(),
        partition_specs: vec![partition_spec.clone()],
        default_spec_id: partition_spec.spec_id(),
        last_partition_id: partition_spec.last_assigned_field_id(),
        properties: table_properties,
        current_snapshot_id: Some(-1),
        next_row_id: (format_version >= FormatVersion::V3).then_some(0),
        encryption_keys: vec![],
        snapshots: vec![],
        snapshot_log: vec![],
        metadata_log: vec![],
        sort_orders: vec![],
        default_sort_order_id: None,
        refs: HashMap::new(),
        statistics: vec![],
        partition_statistics: vec![],
    };
    table_metadata.ensure_required_format_fields();

    Ok(table_metadata)
}

pub async fn replace_empty_table_metadata(
    table_url: &Url,
    store_ctx: &StoreContext,
    iceberg_schema: IcebergSchema,
    partition_spec: PartitionSpec,
    table_properties: &[(String, String)],
    previous_metadata: &TableMetadata,
    latest_meta_path: &str,
    metadata_style: NewTableMetadataStyle,
) -> Result<BootstrapResult> {
    let previous_entry = previous_metadata_log_entry(
        table_url,
        PreviousMetadataFile::ObjectPath(latest_meta_path),
        previous_metadata.last_updated_ms,
    )?;
    let (requested_format_version, table_properties) =
        crate::properties::metadata_properties_from_table_properties(table_properties)?;
    let format_version = previous_metadata
        .format_version
        .max(requested_format_version)
        .max(format_version_for_schema(&iceberg_schema));
    let commit_timestamp_ms = crate::utils::timestamp::monotonic_timestamp_ms();

    let next_row_id = if format_version >= FormatVersion::V3 {
        let mut row_lineage_metadata = previous_metadata.clone();
        row_lineage_metadata.format_version = format_version;
        row_lineage_metadata.row_lineage_start_row_id()
    } else {
        None
    };

    let last_column_id = previous_metadata
        .last_column_id
        .max(iceberg_schema.highest_field_id());
    let last_partition_id = previous_metadata
        .last_partition_id
        .max(partition_spec.last_assigned_field_id());

    let mut replacement_metadata = previous_metadata.clone();
    replacement_metadata.format_version = format_version;
    replacement_metadata.location = table_url.to_string();
    replacement_metadata.last_updated_ms = commit_timestamp_ms;
    replacement_metadata.last_column_id = last_column_id;
    if !replacement_metadata
        .schemas
        .iter()
        .any(|schema| schema.schema_id() == iceberg_schema.schema_id())
    {
        replacement_metadata.schemas.push(iceberg_schema.clone());
    }
    replacement_metadata.current_schema_id = iceberg_schema.schema_id();
    if !replacement_metadata
        .partition_specs
        .iter()
        .any(|spec| spec.spec_id() == partition_spec.spec_id())
    {
        replacement_metadata
            .partition_specs
            .push(partition_spec.clone());
    }
    replacement_metadata.default_spec_id = partition_spec.spec_id();
    replacement_metadata.last_partition_id = last_partition_id;
    replacement_metadata.properties = table_properties;
    replacement_metadata.current_snapshot_id = Some(-1);
    replacement_metadata.next_row_id = next_row_id;
    replacement_metadata.metadata_log.push(previous_entry);
    replacement_metadata.refs.remove(MAIN_BRANCH);
    if format_version >= FormatVersion::V2 {
        if !replacement_metadata
            .sort_orders
            .iter()
            .any(|sort_order| sort_order.order_id == 0)
        {
            replacement_metadata
                .sort_orders
                .push(SortOrder::unsorted_order());
        }
        replacement_metadata.default_sort_order_id = Some(0);
    } else {
        replacement_metadata.default_sort_order_id = None;
    }
    replacement_metadata.ensure_required_format_fields();

    let version = metadata_file_version_from_path(latest_meta_path)
        .map(|version| version + 1)
        .unwrap_or_else(|| replacement_metadata.metadata_log.len() as i32 + 1);
    write_metadata_version(
        table_url,
        store_ctx,
        replacement_metadata,
        version,
        metadata_style,
        BaseMetadataCodec::capture(Some(previous_metadata))?,
    )
    .await
}

/// Bootstrap the first snapshot for an existing table that has no current snapshot
///
/// This is used when a table was created via CREATE TABLE but has no data yet.
/// The persist_strategy determines how the metadata is written:
/// - NewVersion: Creates a new metadata version (standard Iceberg)
/// - NewUuidVersion: Creates a new UUID-style metadata version for catalog-backed tables
pub async fn bootstrap_first_snapshot(
    table_url: &Url,
    store_ctx: &StoreContext,
    commit_info: &IcebergCommitInfo,
    mut table_metadata: TableMetadata,
    latest_meta_path: &str,
    previous_metadata_file: Option<&str>,
    persist_strategy: PersistStrategy,
) -> Result<BootstrapResult> {
    let base_codec = BaseMetadataCodec::capture(Some(&table_metadata))?;
    let previous_entry = previous_metadata_log_entry(
        table_url,
        previous_metadata_file.map_or(
            PreviousMetadataFile::ObjectPath(latest_meta_path),
            PreviousMetadataFile::CatalogLocation,
        ),
        table_metadata.last_updated_ms,
    )?;
    let iceberg_schema = table_metadata
        .current_schema()
        .cloned()
        .ok_or_else(|| DataFusionError::Plan("No current schema in table metadata".to_string()))?;
    let format_version = table_metadata
        .format_version
        .max(format_version_for_schema(&iceberg_schema));
    table_metadata.format_version = format_version;
    let prepared_snapshot =
        prepare_bootstrap_snapshot(table_url, store_ctx, commit_info, &table_metadata).await?;

    if let Err(error) = crate::operations::metadata_commit::apply_snapshot_actions(
        &mut table_metadata,
        prepared_snapshot.action_commit().updates(),
    ) {
        prepared_snapshot.cleanup().await;
        return Err(error);
    }
    table_metadata.metadata_log.push(previous_entry);
    table_metadata.last_updated_ms = table_metadata
        .snapshot_log
        .last()
        .map_or_else(crate::utils::timestamp::monotonic_timestamp_ms, |entry| {
            entry.timestamp_ms
        });

    let version = metadata_file_version_from_path(latest_meta_path)
        .map(|version| version + 1)
        .unwrap_or_else(|| table_metadata.metadata_log.len() as i32 + 1);
    let metadata_style = match persist_strategy {
        PersistStrategy::NewVersion => NewTableMetadataStyle::Hadoop,
        PersistStrategy::NewUuidVersion => NewTableMetadataStyle::Uuid,
    };
    let prepared_metadata = match prepare_metadata_version(
        table_url,
        table_metadata,
        version,
        metadata_style,
        base_codec,
    ) {
        Ok(prepared) => prepared,
        Err(error) => {
            prepared_snapshot.cleanup().await;
            return Err(error);
        }
    };
    let mut result =
        publish_metadata_version(store_ctx, prepared_metadata, Some(prepared_snapshot)).await?;
    if persist_strategy == PersistStrategy::NewVersion {
        std::mem::take(&mut result.expired).delete(store_ctx).await;
    }
    Ok(result)
}

#[cfg(test)]
#[expect(clippy::expect_used)]
mod tests {
    use std::ops::Range;

    use bytes::Bytes;
    use futures::TryStreamExt;
    use futures::stream::BoxStream;
    use object_store::path::Path;
    use object_store::{
        CopyOptions, GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta, ObjectStore,
        ObjectStoreExt, PutMultipartOptions, PutOptions, PutPayload, PutResult,
    };

    use super::*;
    use crate::spec::metadata::table_metadata::SnapshotLog;
    use crate::spec::snapshots::{SnapshotReference, SnapshotRetention};
    use crate::spec::{
        BlobMetadata, NestedField, NullOrder, Operation, PartitionStatisticsFile, PrimitiveType,
        SortDirection, SortField, SortOrder, StatisticsFile, Transform, Type,
    };

    #[derive(Debug)]
    struct SuffixRejectingStore {
        memory_store: Arc<object_store::memory::InMemory>,
        rejected_suffix: &'static str,
    }

    impl std::fmt::Display for SuffixRejectingStore {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            write!(f, "SuffixRejectingStore")
        }
    }

    #[async_trait::async_trait]
    impl ObjectStore for SuffixRejectingStore {
        async fn put_opts(
            &self,
            location: &Path,
            payload: PutPayload,
            opts: PutOptions,
        ) -> object_store::Result<PutResult> {
            if location.as_ref().ends_with(self.rejected_suffix) {
                return Err(object_store::Error::Generic {
                    store: "fail-put",
                    source: Box::new(std::io::Error::other("injected put failure")),
                });
            }
            self.memory_store.put_opts(location, payload, opts).await
        }

        async fn put_multipart_opts(
            &self,
            location: &Path,
            opts: PutMultipartOptions,
        ) -> object_store::Result<Box<dyn MultipartUpload>> {
            self.memory_store.put_multipart_opts(location, opts).await
        }

        async fn get_opts(
            &self,
            location: &Path,
            options: GetOptions,
        ) -> object_store::Result<GetResult> {
            self.memory_store.get_opts(location, options).await
        }

        async fn get_ranges(
            &self,
            location: &Path,
            ranges: &[Range<u64>],
        ) -> object_store::Result<Vec<Bytes>> {
            self.memory_store.get_ranges(location, ranges).await
        }

        fn delete_stream(
            &self,
            locations: BoxStream<'static, object_store::Result<Path>>,
        ) -> BoxStream<'static, object_store::Result<Path>> {
            self.memory_store.delete_stream(locations)
        }

        fn list(
            &self,
            prefix: Option<&Path>,
        ) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
            self.memory_store.list(prefix)
        }

        async fn list_with_delimiter(
            &self,
            prefix: Option<&Path>,
        ) -> object_store::Result<ListResult> {
            self.memory_store.list_with_delimiter(prefix).await
        }

        async fn copy_opts(
            &self,
            from: &Path,
            to: &Path,
            options: CopyOptions,
        ) -> object_store::Result<()> {
            self.memory_store.copy_opts(from, to, options).await
        }
    }

    #[tokio::test]
    async fn bootstrap_publication_errors_preserve_style_source_and_visibility() {
        use std::sync::atomic::Ordering;

        use sail_common_datafusion::error::CommitStateUnknownError;

        use crate::io::test_store::{PutFault, TestStore, assert_commit_retryability};

        for style in [NewTableMetadataStyle::Hadoop, NewTableMetadataStyle::Uuid] {
            for fault in [PutFault::Reject, PutFault::LostAckUnreadable] {
                let url = Url::parse("memory://bucket/bootstrap/").expect("URL");
                let mut injected = TestStore::new(Arc::new(object_store::memory::InMemory::new()));
                injected.fault = Some((".metadata.json".into(), fault));
                let injected = Arc::new(injected);
                let store = StoreContext::new(injected.clone(), &url).expect("store");
                let metadata: TableMetadata = serde_json::from_value(serde_json::json!({
                    "format-version": FormatVersion::V2,
                    "location": url.as_str(),
                    "table-uuid": "00000000-0000-0000-0000-000000000001",
                    "last-updated-ms": 0, "last-column-id": 0,
                    "schemas": [IcebergSchema::builder().build().expect("schema")],
                    "current-schema-id": 0,
                    "partition-specs": [PartitionSpec::unpartitioned_spec()]
                }))
                .expect("metadata");
                let prepared = prepare_metadata_version(
                    &url,
                    metadata.clone(),
                    1,
                    style,
                    BaseMetadataCodec::capture(None).expect("base codec"),
                )
                .expect("prepare");
                let path = prepared.publication.path().clone();
                let bytes = metadata.to_json().expect("metadata bytes");
                let error = publish_metadata_version(&store, prepared, None)
                    .await
                    .expect_err("publication fault");
                let hadoop = matches!(style, NewTableMetadataStyle::Hadoop);
                assert_commit_retryability(&error, hadoop);
                let source = match &error {
                    DataFusionError::External(source) => Some(source),
                    _ => None,
                }
                .expect("external error");
                let original = if hadoop {
                    std::error::Error::source(
                        source
                            .downcast_ref::<CommitStateUnknownError>()
                            .expect("unknown state"),
                    )
                    .expect("original source")
                } else {
                    source.as_ref()
                };
                assert!(original.is::<object_store::Error>());
                assert!(
                    original
                        .source()
                        .expect("I/O source")
                        .is::<std::io::Error>()
                );
                assert_eq!(injected.puts.load(Ordering::SeqCst), 1);
                assert!(injected.deletes.lock().expect("deletes").is_empty());
                let reader = StoreContext::new(injected.inner.clone(), &url).expect("reader");
                let objects = reader
                    .prefixed
                    .list(None)
                    .try_collect::<Vec<_>>()
                    .await
                    .expect("objects");
                if matches!(fault, PutFault::LostAckUnreadable) {
                    assert_eq!(objects.len(), 1);
                    assert_eq!(objects[0].location, path);
                    let published = reader
                        .prefixed
                        .get(&path)
                        .await
                        .expect("metadata")
                        .bytes()
                        .await
                        .expect("bytes");
                    assert_eq!(published.as_ref(), bytes.as_slice());
                    TableMetadata::from_json(&published).expect("readable metadata");
                } else {
                    assert!(objects.is_empty());
                }
            }
        }
    }

    #[test]
    fn bootstrap_metadata_ignores_version_hint_failure() {
        futures::executor::block_on(async {
            let table_url = Url::parse("file:///tmp/version-hint-failure/").expect("table URL");
            let memory_store = Arc::new(object_store::memory::InMemory::new());
            let store: Arc<dyn ObjectStore> = Arc::new(SuffixRejectingStore {
                memory_store,
                rejected_suffix: "metadata/version-hint.text",
            });
            let store_ctx = StoreContext::new(store, &table_url).expect("store context");
            let schema = IcebergSchema::builder()
                .with_schema_id(1)
                .with_fields([Arc::new(NestedField::required(
                    1,
                    "id",
                    Type::Primitive(PrimitiveType::Int),
                ))])
                .build()
                .expect("schema");

            let bootstrap = bootstrap_empty_table_metadata(
                &table_url,
                &store_ctx,
                schema,
                PartitionSpec::builder().with_spec_id(1).build(),
                &[("format-version".to_string(), "2".to_string())],
                NewTableMetadataStyle::Hadoop,
            )
            .await
            .expect("metadata publication must not depend on the version hint");

            store_ctx
                .prefixed
                .head(&Path::from(bootstrap.metadata_file))
                .await
                .expect("published metadata file");
        });
    }

    #[test]
    fn bootstrap_metadata_failure_preserves_snapshot_artifacts_when_publication_is_unknown() {
        futures::executor::block_on(async {
            let table_url =
                Url::parse("file:///tmp/bootstrap-metadata-failure/").expect("table URL");
            let memory_store = Arc::new(object_store::memory::InMemory::new());
            let store: Arc<dyn ObjectStore> = Arc::new(SuffixRejectingStore {
                memory_store: Arc::clone(&memory_store),
                rejected_suffix: ".metadata.json",
            });
            let store_ctx = StoreContext::new(store, &table_url).expect("store context");
            let schema = IcebergSchema::builder()
                .with_schema_id(1)
                .with_fields([Arc::new(NestedField::required(
                    1,
                    "id",
                    Type::Primitive(PrimitiveType::Int),
                ))])
                .build()
                .expect("schema");
            let commit_info = IcebergCommitInfo {
                table_uri: table_url.to_string(),
                row_count: 0,
                data_files: vec![],
                delete_files: vec![],
                manifest_path: String::new(),
                manifest_list_path: String::new(),
                updates: vec![],
                requirements: vec![],
                dynamic_partition_overwrite: false,
                action_summary: None,
                table_properties: vec![("format-version".to_string(), "2".to_string())],
                snapshot_properties: Default::default(),
                lakehouse_table: None,
                snapshot_update_kind: crate::operations::SnapshotUpdateKind::FastAppend,
                commit_target: Default::default(),
                schema: Some(schema),
                partition_spec: Some(PartitionSpec::builder().with_spec_id(1).build()),
                write_statistics_min_rows: None,
                write_table_sketches: Default::default(),
            };

            let result = bootstrap_new_table_with_style(
                &table_url,
                &store_ctx,
                &commit_info,
                NewTableMetadataStyle::Hadoop,
            )
            .await;

            assert!(result.is_err());
            let remaining = memory_store
                .list(None)
                .try_collect::<Vec<_>>()
                .await
                .expect("list objects after failed bootstrap");
            assert!(
                remaining
                    .iter()
                    .any(|object| object.location.as_ref().contains("metadata/snap-")),
                "snapshot artifacts were removed after uncertain publication: {remaining:?}"
            );
        });
    }

    #[tokio::test]
    async fn first_snapshot_publication_reconciles_faults_without_deleting_unknown_outputs()
    -> Result<(), Box<dyn std::error::Error>> {
        use std::sync::atomic::Ordering;

        use crate::operations::replacement_test_support::{ReplacementFault, ReplacementStore};

        for style in [NewTableMetadataStyle::Hadoop, NewTableMetadataStyle::Uuid] {
            for fault in [
                ReplacementFault::LostAck,
                ReplacementFault::PutThenAlreadyExists,
                ReplacementFault::DifferentBytes,
                ReplacementFault::Missing,
                ReplacementFault::ConditionalConflict,
                ReplacementFault::CompetingVersion,
                ReplacementFault::ReadbackFailure,
                ReplacementFault::PostflightList,
            ] {
                let url = Url::parse("memory:///table/")?;
                let store = Arc::new(ReplacementStore::new(fault));
                store.disabled.store(true, Ordering::SeqCst);
                let context = StoreContext::new(store.clone(), &url)?;
                let schema = IcebergSchema::builder()
                    .with_fields([Arc::new(NestedField::required(
                        1,
                        "id",
                        Type::Primitive(PrimitiveType::Int),
                    ))])
                    .build()?;
                let base = bootstrap_empty_table_metadata(
                    &url,
                    &context,
                    schema,
                    PartitionSpec::unpartitioned_spec(),
                    &[],
                    style,
                )
                .await?;
                let base_path = Path::from(base.metadata_file.as_str());
                let base_bytes = context.prefixed.get(&base_path).await?.bytes().await?;
                let hint_path = Path::from("metadata/version-hint.text");
                let hint_before = context.prefixed.get(&hint_path).await?.bytes().await?;
                let task_path = Path::from("data/task.parquet");
                context
                    .prefixed
                    .put(&task_path, Bytes::from_static(b"task data").into())
                    .await?;
                let commit = IcebergCommitInfo {
                    table_uri: url.to_string(),
                    row_count: 1,
                    data_files: vec![serde_json::from_value(serde_json::json!({
                        "content": "DATA", "file_path": "memory:///table/data/task.parquet",
                        "file_format": "PARQUET", "partition": [], "record_count": 1,
                        "file_size_in_bytes": 9, "partition_spec_id": 0
                    }))?],
                    delete_files: vec![],
                    manifest_path: String::new(),
                    manifest_list_path: String::new(),
                    updates: vec![],
                    requirements: vec![],
                    dynamic_partition_overwrite: false,
                    action_summary: None,
                    table_properties: vec![],
                    snapshot_properties: Default::default(),
                    lakehouse_table: None,
                    snapshot_update_kind: crate::operations::SnapshotUpdateKind::FastAppend,
                    commit_target: Default::default(),
                    schema: None,
                    partition_spec: None,
                    write_statistics_min_rows: None,
                    write_table_sketches: Default::default(),
                };
                store.metadata_puts.store(0, Ordering::SeqCst);
                store.disabled.store(false, Ordering::SeqCst);
                let result = bootstrap_first_snapshot(
                    &url,
                    &context,
                    &commit,
                    base.table_metadata,
                    &base.metadata_file,
                    None,
                    match style {
                        NewTableMetadataStyle::Hadoop => PersistStrategy::NewVersion,
                        NewTableMetadataStyle::Uuid => PersistStrategy::NewUuidVersion,
                    },
                )
                .await;
                let written = matches!(
                    fault,
                    ReplacementFault::LostAck | ReplacementFault::PutThenAlreadyExists
                ) || (style == NewTableMetadataStyle::Uuid
                    && matches!(
                        fault,
                        ReplacementFault::CompetingVersion | ReplacementFault::PostflightList
                    ));
                if written {
                    let result = result?;
                    let bytes = context
                        .prefixed
                        .get(&Path::from(result.metadata_file))
                        .await?
                        .bytes()
                        .await?;
                    let metadata = TableMetadata::from_json(&bytes)?;
                    assert_eq!(
                        serde_json::to_value(&metadata)?,
                        serde_json::to_value(&result.table_metadata)?
                    );
                    let snapshot = metadata
                        .current_snapshot()
                        .ok_or("missing published snapshot")?;
                    let manifests =
                        crate::io::load_manifest_list(&context, snapshot.manifest_list()).await?;
                    assert_eq!(manifests.entries().len(), 1);
                    let manifest =
                        crate::io::load_manifest(&context, &manifests.entries()[0].manifest_path)
                            .await?;
                    assert_eq!(
                        manifest.entries()[0].data_file.file_path,
                        "memory:///table/data/task.parquet"
                    );
                    assert_eq!(manifest.entries()[0].data_file.record_count, 1);
                } else {
                    let error = result
                        .err()
                        .ok_or("conflict or unknown outcome must not succeed")?;
                    if matches!(fault, ReplacementFault::ConditionalConflict) {
                        assert!(error.to_string().contains("replan"));
                    }
                    assert_eq!(
                        context.prefixed.get(&hint_path).await?.bytes().await?,
                        hint_before
                    );
                }
                assert_eq!(
                    context.prefixed.get(&base_path).await?.bytes().await?,
                    base_bytes
                );
                context.prefixed.head(&task_path).await?;
                let files = store.inner.list(None).try_collect::<Vec<_>>().await?;
                let avro_count = files
                    .iter()
                    .filter(|file| file.location.as_ref().ends_with(".avro"))
                    .count();
                assert_eq!(
                    avro_count,
                    if matches!(fault, ReplacementFault::ConditionalConflict) {
                        0
                    } else {
                        2
                    },
                    "only a definite conflict permits manifest cleanup: {style:?}, {fault:?}"
                );
            }
        }
        Ok(())
    }

    #[test]
    fn bootstrap_metadata_preparation_failure_cleans_snapshot_artifacts() {
        futures::executor::block_on(async {
            let table_url = Url::parse("file:///tmp/bootstrap-metadata-preparation-failure/")
                .expect("table URL");
            let memory_store = Arc::new(object_store::memory::InMemory::new());
            let store: Arc<dyn ObjectStore> = memory_store.clone();
            let store_ctx = StoreContext::new(store, &table_url).expect("store context");
            let schema = IcebergSchema::builder()
                .with_schema_id(1)
                .with_fields([Arc::new(NestedField::required(
                    1,
                    "id",
                    Type::Primitive(PrimitiveType::Int),
                ))])
                .build()
                .expect("schema");
            let commit_info = IcebergCommitInfo {
                table_uri: table_url.to_string(),
                row_count: 0,
                data_files: vec![],
                delete_files: vec![],
                manifest_path: String::new(),
                manifest_list_path: String::new(),
                updates: vec![],
                requirements: vec![],
                dynamic_partition_overwrite: false,
                action_summary: None,
                table_properties: vec![
                    ("format-version".to_string(), "2".to_string()),
                    (
                        "write.metadata.compression-codec".to_string(),
                        "zstd".to_string(),
                    ),
                ],
                snapshot_properties: Default::default(),
                lakehouse_table: None,
                snapshot_update_kind: crate::operations::SnapshotUpdateKind::FastAppend,
                commit_target: Default::default(),
                schema: Some(schema),
                partition_spec: Some(PartitionSpec::builder().with_spec_id(1).build()),
                write_statistics_min_rows: None,
                write_table_sketches: Default::default(),
            };

            let error = bootstrap_new_table_with_style(
                &table_url,
                &store_ctx,
                &commit_info,
                NewTableMetadataStyle::Hadoop,
            )
            .await
            .expect_err("unsupported metadata codec must fail before publication");
            assert!(matches!(&error, DataFusionError::Plan(_)));
            assert!(
                error
                    .to_string()
                    .contains("Unsupported Iceberg metadata compression codec")
            );

            let remaining = memory_store
                .list(None)
                .try_collect::<Vec<_>>()
                .await
                .expect("list objects after failed bootstrap");
            assert!(
                remaining.is_empty(),
                "snapshot artifacts remain after metadata preparation failed: {remaining:?}"
            );
        });
    }

    #[test]
    fn replace_preserves_historical_snapshot_metadata_without_main_reference() {
        futures::executor::block_on(async {
            let table_url = Url::parse("file:///tmp/replaced-table/").expect("table URL");
            let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
            let store_ctx = StoreContext::new(store, &table_url).expect("store context");
            let original_schema = IcebergSchema::builder()
                .with_schema_id(1)
                .with_fields([Arc::new(NestedField::required(
                    1,
                    "id",
                    Type::Primitive(PrimitiveType::Int),
                ))])
                .build()
                .expect("original schema");
            let original_spec = PartitionSpec::builder().with_spec_id(1).build();
            let table_properties = vec![("format-version".to_string(), "2".to_string())];
            let bootstrap = bootstrap_empty_table_metadata(
                &table_url,
                &store_ctx,
                original_schema,
                original_spec,
                &table_properties,
                NewTableMetadataStyle::Hadoop,
            )
            .await
            .expect("bootstrap metadata");

            let mut previous = bootstrap.table_metadata;
            let historical_snapshot = SnapshotBuilder::new()
                .with_snapshot_id(17)
                .with_sequence_number(4)
                .with_timestamp_ms(123)
                .with_manifest_list("file:///tmp/replaced-table/metadata/snap-17.avro")
                .with_summary(crate::spec::snapshots::Summary::new(Operation::Append))
                .with_schema_id(1)
                .build()
                .expect("historical snapshot");
            previous.last_sequence_number = historical_snapshot.sequence_number();
            previous.current_snapshot_id = Some(historical_snapshot.snapshot_id());
            previous.snapshots = vec![historical_snapshot.clone()];
            previous.snapshot_log = vec![SnapshotLog {
                timestamp_ms: historical_snapshot.timestamp_ms,
                snapshot_id: historical_snapshot.snapshot_id(),
            }];
            previous.refs.insert(
                MAIN_BRANCH.to_string(),
                SnapshotReference {
                    snapshot_id: historical_snapshot.snapshot_id(),
                    retention: SnapshotRetention::Branch {
                        min_snapshots_to_keep: None,
                        max_snapshot_age_ms: None,
                        max_ref_age_ms: None,
                    },
                },
            );
            previous.refs.insert(
                "before_replace".to_string(),
                SnapshotReference {
                    snapshot_id: historical_snapshot.snapshot_id(),
                    retention: SnapshotRetention::Tag {
                        max_ref_age_ms: Some(86_400_000),
                    },
                },
            );
            previous.sort_orders = vec![SortOrder {
                order_id: 7,
                fields: vec![SortField {
                    source_id: 1,
                    source_ids: vec![],
                    transform: Transform::Identity,
                    direction: SortDirection::Ascending,
                    null_order: NullOrder::Last,
                }],
            }];
            previous.default_sort_order_id = Some(7);
            previous.statistics = vec![StatisticsFile {
                snapshot_id: historical_snapshot.snapshot_id(),
                statistics_path: "file:///tmp/replaced-table/metadata/stats.puffin".to_string(),
                file_size_in_bytes: 101,
                file_footer_size_in_bytes: 11,
                key_metadata: Some("key".to_string()),
                blob_metadata: vec![BlobMetadata {
                    r#type: "apache-datasketches-theta-v1".to_string(),
                    snapshot_id: historical_snapshot.snapshot_id(),
                    sequence_number: historical_snapshot.sequence_number(),
                    fields: vec![1],
                    properties: HashMap::from([("ndv".to_string(), "3".to_string())]),
                }],
            }];
            previous.partition_statistics = vec![PartitionStatisticsFile {
                snapshot_id: historical_snapshot.snapshot_id(),
                statistics_path: "file:///tmp/replaced-table/metadata/partition-stats.parquet"
                    .to_string(),
                file_size_in_bytes: 202,
            }];

            let replacement_schema = IcebergSchema::builder()
                .with_schema_id(2)
                .with_fields([Arc::new(NestedField::required(
                    2,
                    "value",
                    Type::Primitive(PrimitiveType::String),
                ))])
                .build()
                .expect("replacement schema");
            let replacement_spec = PartitionSpec::builder().with_spec_id(2).build();
            let replacement = replace_empty_table_metadata(
                &table_url,
                &store_ctx,
                replacement_schema,
                replacement_spec,
                &table_properties,
                &previous,
                &bootstrap.metadata_file,
                NewTableMetadataStyle::Hadoop,
            )
            .await
            .expect("replacement metadata")
            .table_metadata;

            assert_eq!(replacement.current_snapshot_id, Some(-1));
            assert_eq!(replacement.last_sequence_number, 4);
            assert_eq!(replacement.snapshots, vec![historical_snapshot]);
            assert_eq!(replacement.snapshot_log.len(), 1);
            assert_eq!(replacement.snapshot_log[0].snapshot_id, 17);
            assert!(!replacement.refs.contains_key(MAIN_BRANCH));
            assert_eq!(
                replacement
                    .refs
                    .get("before_replace")
                    .map(|reference| reference.snapshot_id),
                Some(17)
            );
            assert!(
                previous
                    .sort_orders
                    .iter()
                    .all(|sort_order| replacement.sort_orders.contains(sort_order))
            );
            assert_eq!(replacement.default_sort_order_id, Some(0));
            assert!(
                replacement
                    .sort_orders
                    .iter()
                    .any(|sort_order| sort_order.order_id == 0 && sort_order.fields.is_empty())
            );
            assert_eq!(replacement.statistics, previous.statistics);
            assert_eq!(
                replacement.partition_statistics,
                previous.partition_statistics
            );
        });
    }
}
