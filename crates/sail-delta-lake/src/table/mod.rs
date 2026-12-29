// SPDX-License-Identifier: Apache-2.0
// SPDX-FileComment: Credit: https://github.com/delta-io/delta-rs/blob/1f0b4d0965a85400c1effc6e9b4c7ebbb6795978/crates/core/src/table/mod.rs
// SPDX-FileAttributionText: License: https://github.com/delta-io/delta-rs/blob/5575ad16bf641420404611d65f4ad7626e9acb16/LICENSE.txt
// SPDX-FileCopyrightText: Copyright (2020) QP Hou and a number of other contributors.
// SPDX-FileCopyrightText: Portions Copyright (2025) LakeSail, Inc.
// SPDX-FileContributor: Modified by LakeSail, Inc. in 2025

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::fmt;
use std::sync::Arc;

use chrono::{DateTime, NaiveDateTime, TimeZone, Utc};
use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use datafusion::catalog::Session;
use datafusion::datasource::listing::ListingTableUrl;
use datafusion::prelude::SessionConfig;
use datafusion_common::{DataFusionError, Result};
use object_store::{ObjectMeta, ObjectStore};
use sail_catalog::lakehouse::{DeltaRatifiedCommitResponse, ResolveLakehouseTableRequest};
use sail_catalog::manager::CatalogManager;
use sail_common_datafusion::catalog::delta::{
    DeltaCatalogManaged, DeltaCatalogState, is_unity_table_id_key,
};
use sail_common_datafusion::catalog::{
    CommitAuthority, LakehouseExecutionContext, LakehouseOperation, LakehouseTableBinding,
    TableColumnStatus, canonical_storage_key, identity_partition_fields,
};
use sail_common_datafusion::datasource::LakeSnapshotPins;
use sail_common_datafusion::extension::SessionExtensionAccessor;
use sail_common_datafusion::lakesource::LakeSourceMetadata;
use url::Url;

use crate::catalog::coordinator::DeltaCatalogCommitCoordinator;
use crate::catalog_managed::{
    CatalogManagedDeltaTable, catalog_managed_delta_table, is_spark_v2_reserved_table_property,
    metadata_with_catalog_managed, protocol_with_catalog_managed,
};
use crate::datasource::{DeltaScanConfig, df_logical_schema};
pub mod features;
pub use features::{
    ChangeDataFeedSupport, ChangeDataFeedToken, ColumnMappingToken, DeletionVectorToken,
};

use crate::delta_log::{
    LogStoreRef, StorageConfig, complete_checkpoint_file_sets, default_logstore,
    list_delta_log_entries_from, non_ict_timestamps, parse_checkpoint_version_from_location,
    parse_commit_version_from_location, parse_compacted_json_versions_from_location,
    read_last_checkpoint_hint_from_store, resolve_historical_timestamps, resolve_version_timestamp,
    version_uses_in_commit_timestamps,
};
use crate::logical::table_source::DeltaTableSource;
use crate::options::r#gen::DeltaReadOptions;
use crate::schema::{
    attach_column_mapping_metadata, metadata_for_create_with_struct_type, normalize_delta_schema,
    protocol_for_create, schema_has_column_defaults, schema_has_generated_columns,
    schema_has_identity_columns,
};
pub use crate::snapshot::DeltaSnapshot;
use crate::snapshot::{
    CatalogManagedCommitFile, CatalogManagedCommitSet, DeltaSnapshotConfig,
    catalog_managed_commit_version,
};
use crate::spec::{
    ColumnMappingMode, CommitAction, DeltaError, DeltaError as DeltaTableError, DeltaOperation,
    DeltaResult, SaveMode, StructType, contains_timestampntz_arrow, contains_variant_arrow,
    update_materialized_row_tracking_column_names,
};
use crate::transaction::{CommitBuilder, CommitProperties};

/// In memory representation of a Delta Table
///
/// A DeltaTable is a purely logical concept that represents a dataset that can evolve over time.
/// To attain concrete information about a table a snapshot need to be loaded.
/// Most commonly this is the latest state of the table, but may also loaded for a specific
/// version or point in time.
#[derive(Clone)]
pub struct DeltaTable {
    /// The state of the table as of the most recent loaded Delta log entry.
    pub state: Option<Arc<DeltaSnapshot>>,
    /// the load options used during load
    pub config: DeltaSnapshotConfig,
    /// log store
    pub(crate) log_store: LogStoreRef,
}

impl DeltaTable {
    /// Create a new Delta Table struct without loading any data from backing storage.
    ///
    /// NOTE: This is for advanced users. If you don't know why you need to use this method, please
    /// call one of the `open_table` helper methods instead.
    pub fn new(log_store: LogStoreRef, config: DeltaSnapshotConfig) -> Self {
        Self {
            state: None,
            log_store,
            config,
        }
    }

    /// Load DeltaTable with data from latest checkpoint
    pub async fn load(&mut self) -> Result<(), DeltaTableError> {
        self.update_incremental(None).await
    }

    /// Loads the DeltaTable state for the given version.
    pub async fn load_version(&mut self, version: i64) -> Result<(), DeltaTableError> {
        if let Some(snapshot) = &self.state
            && snapshot.version() > version
        {
            self.state = None;
        }
        self.update_incremental(Some(version)).await
    }

    /// Loads the DeltaTable state for the given version authoritatively from the Delta log
    /// without consulting `.crc` checksum fast paths.
    pub(crate) async fn load_version_authoritative(
        &mut self,
        version: i64,
    ) -> Result<(), DeltaTableError> {
        if let Some(snapshot) = &self.state
            && snapshot.version() == version
            && snapshot.has_authoritative_header()
            && snapshot.load_config().require_files == self.config.require_files
        {
            return Ok(());
        }
        let state = DeltaSnapshot::try_new_authoritative(
            self.log_store.as_ref(),
            self.config.clone(),
            Some(version),
        )
        .await?;
        self.state = Some(Arc::new(state));
        Ok(())
    }

    /// Get the timestamp of a given version commit.
    pub(crate) async fn get_version_timestamp(&self, version: i64) -> Result<i64, DeltaTableError> {
        let snapshot = self.snapshot()?;
        resolve_version_timestamp(
            self.log_store.as_ref(),
            version,
            snapshot.version_timestamp(version),
            snapshot.protocol(),
            snapshot.metadata(),
            snapshot.load_config().catalog_managed_commits.as_ref(),
        )
        .await
    }

    // SPDX-SnippetBegin
    // SPDX-License-Identifier: Apache-2.0
    // SPDX-SnippetComment: Credit: https://github.com/delta-io/delta/blob/v4.4.0/spark/src/main/scala/org/apache/spark/sql/delta/SnapshotManagement.scala#L1648-L1682
    pub(crate) async fn check_time_travel_retention(
        &self,
        config: &SessionConfig,
        latest: &DeltaSnapshot,
    ) -> Result<()> {
        let version = self.snapshot()?.version();
        if version == latest.version()
            || !crate::options::session_bool(
                config,
                "spark.databricks.delta.vacuum.enforceTimeTravelWithinDeletedFileRetentionDuration",
                true,
            )?
        {
            return Ok(());
        }
        let retention = latest.table_properties().deleted_file_retention_duration();
        let millis = i64::try_from(retention.as_millis())
            .map_err(|_| DeltaError::generic("Delta retention exceeds i64 milliseconds"))?;
        if self.get_version_timestamp(version).await? < Utc::now().timestamp_millis() - millis {
            return datafusion_common::plan_err!(
                "[DELTA_UNSUPPORTED_TIME_TRAVEL_BEYOND_DELETED_FILE_RETENTION_DURATION] Cannot time travel beyond delta.deletedFileRetentionDuration ({} HOURS)",
                retention.as_secs() / 3600
            );
        }
        Ok(())
    }
    // SPDX-SnippetEnd

    /// Updates the DeltaTable to the latest version by incrementally applying newer versions.
    /// It assumes that the table is already updated to the current version `self.version`.
    pub async fn update_incremental(
        &mut self,
        max_version: Option<i64>,
    ) -> Result<(), DeltaTableError> {
        match self.state.as_mut() {
            Some(state) => {
                Arc::make_mut(state)
                    .update(self.log_store.as_ref(), max_version.map(|v| v as u64))
                    .await?;
                Ok(())
            }
            _ => {
                let state = DeltaSnapshot::try_new(
                    self.log_store.as_ref(),
                    self.config.clone(),
                    max_version,
                    None,
                )
                .await?;
                self.state = Some(Arc::new(state));
                Ok(())
            }
        }
    }

    /// Returns the currently loaded state snapshot.
    pub fn snapshot(&self) -> DeltaResult<&Arc<DeltaSnapshot>> {
        self.state
            .as_ref()
            .ok_or_else(|| DeltaTableError::generic("Table has not yet been initialized"))
    }

    /// Currently loaded version of the table - if any.
    pub fn version(&self) -> Option<i64> {
        self.state.as_ref().map(|s| s.version())
    }

    /// The URI of the underlying data
    pub fn table_uri(&self) -> String {
        self.log_store.root_uri()
    }

    /// get a shared reference to the log store
    pub fn log_store(&self) -> LogStoreRef {
        self.log_store.clone()
    }

    /// Returns the full table properties map (metadata configuration + protocol version/features).
    pub fn get_properties(&self) -> DeltaResult<Vec<(String, String)>> {
        let snapshot = self.snapshot()?;
        Ok(snapshot_table_properties(snapshot.as_ref()))
    }
}

impl fmt::Display for DeltaTable {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        writeln!(f, "DeltaTable({})", self.table_uri())?;
        writeln!(f, "\tversion: {:?}", self.version())
    }
}

impl std::fmt::Debug for DeltaTable {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> Result<(), std::fmt::Error> {
        write!(f, "DeltaTable <{}>", self.table_uri())
    }
}

pub async fn open_table_with_object_store(
    location: Url,
    object_store: Arc<dyn ObjectStore>,
    storage_options: StorageConfig,
) -> DeltaResult<DeltaTable> {
    let log_store =
        create_logstore_with_object_store(object_store.clone(), location, storage_options)?;

    let mut table = DeltaTable::new(log_store, Default::default());
    table.load().await?;

    Ok(table)
}

/// Open and load a Delta table with an explicit kernel load config.
///
/// This is primarily useful for planning-time code paths where we want to avoid eagerly loading
/// file-level metadata on the driver (e.g. `require_files=false`).
pub async fn open_table_with_object_store_and_table_config(
    location: Url,
    object_store: Arc<dyn ObjectStore>,
    storage_options: StorageConfig,
    table_config: DeltaSnapshotConfig,
) -> DeltaResult<DeltaTable> {
    let log_store =
        create_logstore_with_object_store(object_store.clone(), location, storage_options)?;

    let mut table = DeltaTable::new(log_store, table_config);
    table.load().await?;

    Ok(table)
}

/// Open and load a Delta table with an explicit kernel load config at a fixed version.
pub async fn open_table_with_object_store_and_table_config_at_version(
    location: Url,
    object_store: Arc<dyn ObjectStore>,
    storage_options: StorageConfig,
    table_config: DeltaSnapshotConfig,
    version: i64,
) -> DeltaResult<DeltaTable> {
    let log_store =
        create_logstore_with_object_store(object_store.clone(), location, storage_options)?;

    let mut table = DeltaTable::new(log_store, table_config);
    table.load_version(version).await?;

    Ok(table)
}

pub(crate) async fn create_delta_table_with_object_store(
    location: Url,
    object_store: Arc<dyn ObjectStore>,
    storage_options: StorageConfig,
) -> DeltaResult<DeltaTable> {
    let log_store = create_logstore_with_object_store(object_store, location, storage_options)?;

    let table = DeltaTable::new(log_store, Default::default());
    Ok(table)
}

pub(crate) fn create_logstore_with_object_store(
    object_store: Arc<dyn ObjectStore>,
    location: Url,
    storage_config: StorageConfig,
) -> DeltaResult<LogStoreRef> {
    let prefixed_store = storage_config.decorate_store(Arc::clone(&object_store), &location)?;

    let log_store = default_logstore(
        Arc::new(prefixed_store),
        object_store,
        &location,
        &storage_config,
    );

    Ok(log_store)
}

/// Creates a Delta Lake table source for logical planning.
pub async fn create_delta_source(
    ctx: &dyn Session,
    table_url: Url,
    schema: Option<Schema>,
    options: DeltaReadOptions,
    case_sensitive: bool,
    lakehouse_table: Option<LakehouseExecutionContext>,
    pins: Option<&LakeSnapshotPins>,
) -> Result<Arc<dyn datafusion::logical_expr::TableSource>> {
    let catalog_table = lakehouse_table
        .as_ref()
        .map(snapshot_catalog_table)
        .map(|(provider, parts)| (provider.to_owned(), parts.to_vec()));
    let read_options = options.clone();
    let (snapshot, log_store, scan_config) = load_delta_read_state(
        ctx,
        table_url,
        schema,
        options,
        false,
        case_sensitive,
        lakehouse_table,
        DeltaPinAccess::read_write(pins),
    )
    .await?;

    if read_options.read_change_feed {
        return Ok(Arc::new(
            crate::change_data_feed::ChangeDataFeedSource::try_new(
                snapshot,
                log_store,
                &read_options,
            )
            .await?,
        ));
    }
    // Replay flattens partition values and internal metadata into the same schema.
    // Keep user columns such as `stats_parsed` distinct by loading the pinned files.
    let snapshot = if !snapshot.load_config().require_files
        && snapshot
            .metadata()
            .partition_columns()
            .iter()
            .any(|name| crate::physical_plan::is_reserved_replay_column(name))
    {
        let mut config = snapshot.load_config().clone();
        config.require_files = true;
        require_pinned_snapshot(&log_store, config, &snapshot).await?
    } else {
        snapshot
    };
    let mut source = DeltaTableSource::try_new(snapshot, log_store, scan_config)?;
    source.catalog_table = catalog_table;
    // Time-travel views keep their original source even when the underlying table
    // is replaced at the same path and version. Always replay their current log.
    source.reuse_replay_batches =
        read_options.version_as_of.is_none() && read_options.timestamp_as_of.is_none();
    Ok(Arc::new(source))
}

/// Infers the Delta logical schema for planning without constructing a logical read source.
pub async fn infer_delta_logical_schema(
    ctx: &dyn Session,
    table_url: Url,
    schema: Option<Schema>,
    options: DeltaReadOptions,
    case_sensitive: bool,
    lakehouse_table: Option<LakehouseExecutionContext>,
    pins: Option<&LakeSnapshotPins>,
) -> Result<SchemaRef> {
    let metadata = infer_delta_logical_metadata(
        ctx,
        table_url,
        schema,
        options,
        case_sensitive,
        lakehouse_table,
        pins,
    )
    .await?;
    Ok(metadata.schema)
}

/// Infers the Delta logical schema, partitioning, and table configuration for planning.
pub async fn infer_delta_logical_metadata(
    ctx: &dyn Session,
    table_url: Url,
    schema: Option<Schema>,
    options: DeltaReadOptions,
    case_sensitive: bool,
    lakehouse_table: Option<LakehouseExecutionContext>,
    pins: Option<&LakeSnapshotPins>,
) -> Result<LakeSourceMetadata> {
    let read_options = options.clone();
    let (snapshot, log_store, scan_config) = load_delta_read_state(
        ctx,
        table_url,
        schema,
        options,
        true,
        case_sensitive,
        lakehouse_table,
        DeltaPinAccess::read_only(pins),
    )
    .await?;

    let schema = if read_options.read_change_feed {
        use datafusion::logical_expr::TableSource;
        crate::change_data_feed::ChangeDataFeedSource::try_new(
            snapshot.clone(),
            log_store,
            &read_options,
        )
        .await?
        .schema()
    } else {
        df_logical_schema(
            snapshot.as_ref(),
            &scan_config.file_column_name,
            &scan_config.row_index_column_name,
            &scan_config.commit_version_column_name,
            &scan_config.commit_timestamp_column_name,
            scan_config.schema,
        )?
    };
    let properties = snapshot_table_properties(snapshot.as_ref());
    Ok(LakeSourceMetadata {
        cluster_by: None,
        schema,
        properties,
        partition_by: Some(identity_partition_fields(
            snapshot.metadata().partition_columns(),
        )),
    })
}

pub(crate) fn protocol_and_metadata_properties(
    protocol: &crate::spec::Protocol,
    metadata: &crate::spec::Metadata,
) -> Vec<(String, String)> {
    let mut properties: std::collections::BTreeMap<String, String> = metadata
        .configuration()
        .iter()
        .filter(|(k, _)| k.as_str() != "path")
        .map(|(k, v)| (k.clone(), v.clone()))
        .collect();
    properties.insert(
        "delta.minReaderVersion".to_string(),
        protocol.min_reader_version().to_string(),
    );
    properties.insert(
        "delta.minWriterVersion".to_string(),
        protocol.min_writer_version().to_string(),
    );
    for feature in protocol
        .reader_features()
        .unwrap_or_default()
        .iter()
        .chain(protocol.writer_features().unwrap_or_default())
    {
        properties.insert(
            format!("delta.feature.{}", feature.as_str()),
            "supported".to_string(),
        );
    }
    properties.into_iter().collect()
}

pub(crate) fn snapshot_table_properties(snapshot: &DeltaSnapshot) -> Vec<(String, String)> {
    protocol_and_metadata_properties(snapshot.protocol(), snapshot.metadata())
}

pub(crate) async fn delta_table_properties(
    ctx: &dyn Session,
    table_url: Url,
    options: DeltaReadOptions,
    lakehouse_table: Option<LakehouseExecutionContext>,
) -> Result<Vec<(String, String)>> {
    let (snapshot, _, _) = load_delta_read_state(
        ctx,
        table_url,
        None,
        options,
        true,
        false,
        lakehouse_table,
        DeltaPinAccess::None,
    )
    .await?;
    Ok(snapshot_table_properties(snapshot.as_ref()))
}

fn delta_read_snapshot_config(
    metadata_only: bool,
    options: &DeltaReadOptions,
) -> DeltaSnapshotConfig {
    if metadata_only || options.metadata_as_data_read || options.read_change_feed {
        DeltaSnapshotConfig {
            require_files: false,
            ..Default::default()
        }
    } else {
        Default::default()
    }
}

fn effective_catalog_commit_end_version(
    latest_table_version: i64,
    requested_end_version: Option<i64>,
) -> Option<i64> {
    if latest_table_version < 1 {
        return None;
    }
    Some(
        requested_end_version
            .map(|version| version.min(latest_table_version))
            .unwrap_or(latest_table_version),
    )
}

pub(crate) fn catalog_managed_commit_context(
    lakehouse_table: Option<&LakehouseExecutionContext>,
) -> Option<&LakehouseExecutionContext> {
    lakehouse_table.filter(|context| context.commit == CommitAuthority::DeltaRatifiedCommit)
}

/// Returns the execution context when the catalog resolved a managed Delta table reference
/// (including `DeltaCatalogManaged::No`, where `commit` is downgraded to
/// `CommitAuthority::Filesystem` for new tables while existing tables whose published
/// `_delta_log` protocol enables `catalogManaged` still replay and commit through the catalog).
pub(crate) fn resolved_delta_catalog_context(
    lakehouse_table: Option<&LakehouseExecutionContext>,
) -> Option<&LakehouseExecutionContext> {
    lakehouse_table.filter(|context| {
        context.commit == CommitAuthority::DeltaRatifiedCommit || context.delta.is_some()
    })
}

pub(crate) fn existing_catalog_managed_commit_context(
    lakehouse_table: Option<&LakehouseExecutionContext>,
) -> Option<&LakehouseExecutionContext> {
    resolved_delta_catalog_context(lakehouse_table).filter(|context| {
        context.table_identity.table_id.is_some()
            && !matches!(
                context.operation,
                LakehouseOperation::Create | LakehouseOperation::Register
            )
    })
}

/// Rejects commits that attempt to enable the `catalogManaged` table feature on an
/// existing non-catalog-managed Delta table.
pub(crate) fn ensure_not_upgrading_to_catalog_managed(
    snapshot: Option<&DeltaSnapshot>,
    actions: &[crate::spec::CommitAction],
) -> Result<()> {
    if snapshot.is_some_and(|snapshot| !snapshot.protocol().is_catalog_managed())
        && crate::spec::CommitAction::last_protocol(actions)
            .is_some_and(|protocol| protocol.is_catalog_managed())
    {
        return datafusion_common::not_impl_err!(
            "Upgrading an existing Delta table to catalogManaged is not supported"
        );
    }
    Ok(())
}

/// Whether a commit of the actions to the snapshot uses the catalog-managed protocol:
/// the last protocol action in the commit, or else the protocol of the snapshot.
pub(crate) fn is_catalog_managed_commit(
    snapshot: Option<&DeltaSnapshot>,
    actions: &[crate::spec::CommitAction],
) -> bool {
    let protocol = crate::spec::CommitAction::last_protocol(actions)
        .or_else(|| snapshot.map(|snapshot| snapshot.protocol()));
    protocol.is_some_and(|protocol| protocol.is_catalog_managed())
}

async fn load_catalog_managed_delta_bootstrap_info<C>(
    ctx: &C,
    catalog_table: &[String],
) -> Result<Option<CatalogManagedDeltaTable>>
where
    C: SessionExtensionAccessor + ?Sized,
{
    let manager = ctx.extension::<CatalogManager>()?;
    let status = manager
        .get_table(catalog_table)
        .await
        .map_err(|e| DataFusionError::External(Box::new(e)))?;
    Ok(catalog_managed_delta_table(status))
}

fn delta_bootstrap_configuration(properties: Vec<(String, String)>) -> HashMap<String, String> {
    properties
        .into_iter()
        .filter(|(key, _)| !is_spark_v2_reserved_table_property(key) && !is_unity_table_id_key(key))
        .collect()
}

fn catalog_managed_bootstrap_actions(
    info: CatalogManagedDeltaTable,
    table_url: &Url,
) -> Result<(Vec<CommitAction>, DeltaOperation)> {
    let CatalogManagedDeltaTable {
        columns,
        comment,
        location,
        partition_by,
        properties,
        table_id,
    } = info;
    let arrow_schema = Arc::new(Schema::new(
        columns
            .iter()
            .map(TableColumnStatus::field)
            .collect::<Vec<_>>(),
    ));
    let normalized_schema = normalize_delta_schema(&arrow_schema);
    let kernel_schema = StructType::try_from(normalized_schema.as_ref())
        .map_err(|e| DataFusionError::External(Box::new(e)))?;
    let partition_columns = partition_by
        .into_iter()
        .map(|field| {
            if field.transform.is_some() {
                return Err(DataFusionError::Plan(
                    "partition transforms are not supported for Catalog Delta bootstrap"
                        .to_string(),
                ));
            }
            Ok(field.column)
        })
        .collect::<Result<Vec<_>>>()?;
    let mut configuration = delta_bootstrap_configuration(properties);
    let protocol = protocol_for_create(
        false,
        contains_timestampntz_arrow(normalized_schema.as_ref()),
        false,
        schema_has_generated_columns(&kernel_schema),
        schema_has_column_defaults(&kernel_schema),
        schema_has_identity_columns(&kernel_schema),
        contains_variant_arrow(normalized_schema.as_ref()),
        &configuration,
    )
    .map_err(|e| DataFusionError::External(Box::new(e)))?;
    let protocol = protocol_with_catalog_managed(&protocol);
    update_materialized_row_tracking_column_names(&protocol, None, &mut configuration);
    let mut metadata = metadata_for_create_with_struct_type(
        kernel_schema,
        partition_columns,
        Utc::now().timestamp_millis(),
        configuration,
    )
    .map_err(|e| DataFusionError::External(Box::new(e)))?;
    if let Some(comment) = comment {
        metadata = metadata.with_description(Some(comment));
    }
    let metadata = crate::schema::manager::strip_protocol_properties(metadata);
    let metadata = metadata_with_catalog_managed(metadata, &table_id);
    let operation = DeltaOperation::Create {
        mode: SaveMode::ErrorIfExists,
        location: location.unwrap_or_else(|| table_url.to_string()),
        protocol: Box::new(protocol.clone()),
        metadata: Box::new(metadata.clone()),
    };

    Ok((
        vec![
            CommitAction::Protocol(protocol),
            CommitAction::Metadata(metadata),
        ],
        operation,
    ))
}

/// Writes version 0 of a table that the catalog registered before the table has a Delta log.
/// Returns whether the table has version 0 now.
async fn bootstrap_catalog_managed_delta_table<C>(
    ctx: &C,
    lakehouse_table: &LakehouseExecutionContext,
    log_store: LogStoreRef,
) -> Result<bool>
where
    C: SessionExtensionAccessor + ?Sized,
{
    let catalog_table = lakehouse_table.catalog_table();
    let Some(info) = load_catalog_managed_delta_bootstrap_info(ctx, catalog_table).await? else {
        return Ok(false);
    };
    if info.columns.is_empty() {
        return Err(DataFusionError::Plan(
            "Cannot bootstrap catalog-managed Delta table without catalog column metadata"
                .to_string(),
        ));
    }
    let (actions, operation) =
        catalog_managed_bootstrap_actions(info, &log_store.config().location)?;
    let commit_properties = CommitProperties::from_session_config(&ctx.session_config())?;
    match CommitBuilder::from(commit_properties)
        .with_actions(actions)
        .build(None, log_store.clone(), operation)
        .await
    {
        Ok(_) => Ok(true),
        // Another reader or the creator of the table may write version 0 first, and the
        // table is read from that version then.
        Err(error) => match log_store.get_latest_version(-1).await {
            Ok(_) => Ok(true),
            Err(_) => Err(DataFusionError::External(Box::new(error))),
        },
    }
}

/// Returns the catalog commits that a snapshot of a catalog-managed table is loaded with, up
/// to the version, or to the latest version of the table. The `response` has the ratified
/// commits of the table from version 1 when the catalog returned them already, and they are
/// requested from the catalog otherwise.
pub(crate) async fn load_catalog_managed_commits<C>(
    ctx: &C,
    lakehouse_table: &LakehouseExecutionContext,
    version_as_of: Option<i64>,
    response: Option<DeltaRatifiedCommitResponse>,
) -> Result<CatalogManagedCommitSet>
where
    C: SessionExtensionAccessor + ?Sized,
{
    if matches!(version_as_of, Some(version) if version < 1) {
        return Ok(CatalogManagedCommitSet {
            latest_table_version: version_as_of.unwrap_or(0),
            commits: Vec::new(),
        });
    }

    let coordinator = DeltaCatalogCommitCoordinator::new(ctx, lakehouse_table);
    let response = match response {
        Some(response) => response,
        None => coordinator.get_ratified_commits(1, version_as_of).await?,
    };

    let latest_table_version = response.latest_table_version;
    if let Some(version) = version_as_of
        && latest_table_version >= 0
        && version > latest_table_version
    {
        return Err(DataFusionError::External(Box::new(
            DeltaTableError::generic(format!(
                "Catalog-managed Delta table latest ratified version is {latest_table_version}, but version {version} was requested"
            )),
        )));
    }

    let Some(effective_end_version) =
        effective_catalog_commit_end_version(latest_table_version, version_as_of)
    else {
        return Ok(CatalogManagedCommitSet {
            latest_table_version,
            commits: Vec::new(),
        });
    };

    let commits = response.commits;

    // The version in the file name of a commit is the version that the commit was written
    // for, so a commit that the catalog returns for another version is not read.
    if let Some(commit) = commits
        .iter()
        .find(|commit| catalog_managed_commit_version(&commit.file_name) != Some(commit.version))
    {
        return Err(DataFusionError::External(Box::new(
            DeltaTableError::generic(format!(
                "The catalog returned the commit file `{}` for version {} of the Delta table, \
                 which is not the name of a commit file of that version",
                commit.file_name, commit.version
            )),
        )));
    }

    // The catalog returns the ratified commits that are not published yet, and the log replay
    // reads every other version from the published log.
    let by_version = commits
        .into_iter()
        .filter(|commit| commit.version >= 1 && commit.version <= effective_end_version)
        .map(|commit| {
            (
                commit.version,
                CatalogManagedCommitFile {
                    version: commit.version,
                    file_name: commit.file_name,
                    file_size: commit.file_size,
                    file_modification_timestamp: commit.file_modification_timestamp,
                    in_commit_timestamp: (commit.timestamp > 0).then_some(commit.timestamp),
                },
            )
        })
        .collect::<BTreeMap<_, _>>();

    Ok(CatalogManagedCommitSet {
        latest_table_version,
        commits: by_version.into_values().collect(),
    })
}

pub(crate) fn check_layout_write_permission(
    context: Option<&LakehouseExecutionContext>,
) -> Result<()> {
    if !context
        .and_then(|context| context.delta.as_ref())
        .is_some_and(|state| state.data_reorganization_allowed)
    {
        return datafusion_common::plan_err!(
            "[DELTA_UNSUPPORTED_CATALOG_MANAGED_TABLE_OPERATION] dataChange=false requires DATA_REORGANIZATION permission from the managing catalog"
        );
    }
    Ok(())
}

/// A layout rewrite must take its maintenance grant and its write snapshot from the
/// same catalog response. Refreshing only the commits could retain a revoked grant.
pub(crate) async fn refresh_layout_write_context<C>(
    ctx: &C,
    mut context: LakehouseExecutionContext,
) -> Result<LakehouseExecutionContext>
where
    C: SessionExtensionAccessor + ?Sized,
{
    let manager = ctx.extension::<CatalogManager>()?;
    let fresh = manager
        .resolve_lakehouse_table(
            context.catalog_table(),
            ResolveLakehouseTableRequest {
                catalog_table: context.catalog_table.clone(),
                operation: context.operation,
                requested_format: Some(context.format.clone()),
                options: vec![],
            },
        )
        .await
        .map_err(|e| DataFusionError::External(Box::new(e)))?;
    if !LakehouseTableBinding::from_execution(&fresh.execution).matches_access_context(&context) {
        return datafusion_common::plan_err!("Delta table binding changed during layout rewrite");
    }
    context.delta = fresh.execution.delta;
    Ok(context)
}

/// Returns the context of a catalog-managed table with the ratified commits that the catalog
/// has now, for a table that the catalog resolved with its ratified commits.
///
/// A write that is not a blind append fails when another writer commits after the snapshot
/// that the write is planned from. Such a write is planned from the commits that the catalog
/// has when the write is planned, which costs one request, and not from the ones that the
/// catalog returned when the statement resolved the table.
pub(crate) async fn refresh_catalog_managed_commits<C>(
    ctx: &C,
    mut lakehouse_table: LakehouseExecutionContext,
) -> Result<LakehouseExecutionContext>
where
    C: SessionExtensionAccessor + ?Sized,
{
    let carried = catalog_managed_commit_context(Some(&lakehouse_table))
        .and_then(|context| context.delta.as_ref())
        .is_some_and(|state| {
            state.catalog_managed == DeltaCatalogManaged::Yes && state.commits.is_some()
        });
    if !carried {
        return Ok(lakehouse_table);
    }
    let commits = DeltaCatalogCommitCoordinator::new(ctx, &lakehouse_table)
        .get_ratified_commits(1, None)
        .await?;
    if let Some(state) = lakehouse_table.delta.as_mut() {
        state.commits = Some(commits);
    }
    Ok(lakehouse_table)
}

/// Opens a table and loads its snapshot of the version, or its latest snapshot. This is the
/// only way that a snapshot of a table of a catalog is loaded.
///
/// The catalog told whether the table is catalog-managed when it resolved the table. The
/// snapshot of a catalog-managed table is loaded with the ratified commits of the catalog,
/// which are the ones that the catalog returned then, so that every snapshot of a statement
/// is of the same state of the table, and the catalog is not asked again.
///
/// When the catalog did not tell, the protocol of the published Delta log decides. This is
/// the only fallback, and it is also followed when the catalog told that the table is not
/// catalog-managed, since the Delta log is loaded then anyway. A published log that cannot
/// be read does not decide, and the table is loaded only if the catalog has commits for it.
pub(crate) async fn open_catalog_table<C>(
    ctx: &C,
    lakehouse_table: Option<&LakehouseExecutionContext>,
    log_store: LogStoreRef,
    config: DeltaSnapshotConfig,
    version: Option<i64>,
) -> DeltaResult<DeltaTable>
where
    C: SessionExtensionAccessor + ?Sized,
{
    open_catalog_table_inner(ctx, lakehouse_table, log_store, config, version, false).await
}

/// Like [`open_catalog_table`], but returns `Ok(None)` when the Delta log does not exist yet
/// for a path-managed table or a catalog that registers tables before version 0 is written.
/// For a catalog table registered after version 0 is published, a missing Delta log still
/// fails with a missing-log error.
pub(crate) async fn try_open_catalog_table<C>(
    ctx: &C,
    lakehouse_table: Option<&LakehouseExecutionContext>,
    log_store: LogStoreRef,
    config: DeltaSnapshotConfig,
    version: Option<i64>,
) -> Result<Option<DeltaTable>>
where
    C: SessionExtensionAccessor + ?Sized,
{
    let config = DeltaSnapshotConfig {
        catalog_managed_commits: None,
        ..config
    };
    match resolved_delta_catalog_context(lakehouse_table) {
        Some(lakehouse_table) => {
            try_open_resolved_table(ctx, lakehouse_table, log_store, config, version, false).await
        }
        None => match load_table_snapshot(
            ctx,
            log_store,
            config,
            version,
            false,
            None,
            lakehouse_table.map(snapshot_catalog_table),
        )
        .await
        {
            Ok(table) => Ok(Some(table)),
            Err(DeltaTableError::MissingDeltaLog | DeltaTableError::FileNotFound(_)) => Ok(None),
            Err(error) => Err(open_table_error(error)),
        },
    }
}

/// Opens a catalog or path Delta table for metadata inference, returning `Ok(None)` whenever no
/// Delta log exists yet (without failing on tables registered after version 0).
pub(crate) async fn try_open_catalog_table_if_exists<C>(
    ctx: &C,
    lakehouse_table: Option<&LakehouseExecutionContext>,
    log_store: LogStoreRef,
    config: DeltaSnapshotConfig,
    version: Option<i64>,
) -> Result<Option<DeltaTable>>
where
    C: SessionExtensionAccessor + ?Sized,
{
    let config = DeltaSnapshotConfig {
        catalog_managed_commits: None,
        ..config
    };
    match resolved_delta_catalog_context(lakehouse_table) {
        Some(lakehouse_table) => {
            try_open_resolved_table_inner(ctx, lakehouse_table, log_store, config, version, false)
                .await
        }
        None => match load_table_snapshot(
            ctx,
            log_store,
            config,
            version,
            false,
            None,
            lakehouse_table.map(snapshot_catalog_table),
        )
        .await
        {
            Ok(table) => Ok(Some(table)),
            Err(
                DeltaTableError::MissingVersion
                | DeltaTableError::MissingDeltaLog
                | DeltaTableError::TableNotFound(_)
                | DeltaTableError::InvalidTableLocation(_)
                | DeltaTableError::FileNotFound(_)
                | DeltaTableError::ObjectStore(object_store::Error::NotFound { .. }),
            ) => Ok(None),
            Err(DeltaTableError::Io(e)) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
            Err(error) => Err(open_table_error(error)),
        },
    }
}

/// Like [`open_catalog_table`], but loads the snapshot authoritatively from the Delta log
/// (never via `.crc` checksum fast paths) so it can be safely inserted into `LakeSnapshotPins`.
pub(crate) async fn open_catalog_table_authoritative<C>(
    ctx: &C,
    lakehouse_table: Option<&LakehouseExecutionContext>,
    log_store: LogStoreRef,
    config: DeltaSnapshotConfig,
    version: Option<i64>,
) -> DeltaResult<DeltaTable>
where
    C: SessionExtensionAccessor + ?Sized,
{
    open_catalog_table_inner(ctx, lakehouse_table, log_store, config, version, true).await
}

// Catalog names are needed for DDL invalidation even if the filesystem, rather
// than the catalog, coordinates commits (for example, Glue Delta tables).
fn snapshot_catalog_table(context: &LakehouseExecutionContext) -> (&str, &[String]) {
    (
        context.catalog_provider_id.0.as_str(),
        context.catalog_table(),
    )
}

async fn load_table_snapshot<C>(
    ctx: &C,
    log_store: LogStoreRef,
    config: DeltaSnapshotConfig,
    version: Option<i64>,
    authoritative: bool,
    table_id: Option<&str>,
    catalog_table: Option<(&str, &[String])>,
) -> DeltaResult<DeltaTable>
where
    C: SessionExtensionAccessor + ?Sized,
{
    let snapshot = crate::snapshot::cache::load_cached_delta_snapshot(
        ctx,
        &log_store,
        &config,
        version,
        authoritative,
        table_id,
        catalog_table,
    )
    .await?;
    let mut table = DeltaTable::new(log_store, config);
    table.state = Some(snapshot);
    Ok(table)
}

async fn open_catalog_table_inner<C>(
    ctx: &C,
    lakehouse_table: Option<&LakehouseExecutionContext>,
    log_store: LogStoreRef,
    config: DeltaSnapshotConfig,
    version: Option<i64>,
    authoritative: bool,
) -> DeltaResult<DeltaTable>
where
    C: SessionExtensionAccessor + ?Sized,
{
    let config = DeltaSnapshotConfig {
        catalog_managed_commits: None,
        ..config
    };
    match resolved_delta_catalog_context(lakehouse_table) {
        Some(lakehouse_table) => match try_open_resolved_table(
            ctx,
            lakehouse_table,
            log_store,
            config,
            version,
            authoritative,
        )
        .await
        {
            Ok(Some(table)) => Ok(table),
            Ok(None) => Err(DeltaTableError::MissingDeltaLog),
            Err(error) => Err(DeltaTableError::from(error)),
        },
        None => {
            load_table_snapshot(
                ctx,
                log_store,
                config,
                version,
                authoritative,
                None,
                lakehouse_table.map(snapshot_catalog_table),
            )
            .await
        }
    }
}

/// Returns the error of opening a table as the error of a query.
pub(crate) fn open_table_error(error: DeltaTableError) -> DataFusionError {
    DataFusionError::from(error)
}

/// Opens a catalog-resolved Delta table, returning `Ok(None)` only when the catalog registers
/// tables before version 0 is written (`registered_before_log == true`) and no Delta log
/// exists yet. For tables registered after version 0 is published, a missing Delta log fails
/// with [`missing_delta_log_error`].
async fn try_open_resolved_table<C>(
    ctx: &C,
    lakehouse_table: &LakehouseExecutionContext,
    log_store: LogStoreRef,
    config: DeltaSnapshotConfig,
    version: Option<i64>,
    authoritative: bool,
) -> Result<Option<DeltaTable>>
where
    C: SessionExtensionAccessor + ?Sized,
{
    match try_open_resolved_table_inner(
        ctx,
        lakehouse_table,
        log_store.clone(),
        config,
        version,
        authoritative,
    )
    .await?
    {
        Some(table) => Ok(Some(table)),
        None => {
            let state = lakehouse_table.delta.as_ref();
            if state.is_some_and(|state| state.registered_before_log) {
                Ok(None)
            } else {
                let kind = if state
                    .is_some_and(|state| state.catalog_managed == DeltaCatalogManaged::Yes)
                {
                    "catalog-managed table"
                } else {
                    "table"
                };
                Err(missing_delta_log_error(&log_store, lakehouse_table, kind))
            }
        }
    }
}

async fn try_open_resolved_table_inner<C>(
    ctx: &C,
    lakehouse_table: &LakehouseExecutionContext,
    log_store: LogStoreRef,
    config: DeltaSnapshotConfig,
    version: Option<i64>,
    authoritative: bool,
) -> Result<Option<DeltaTable>>
where
    C: SessionExtensionAccessor + ?Sized,
{
    let state = lakehouse_table.delta.clone().unwrap_or_default();
    if state.catalog_managed == DeltaCatalogManaged::Yes {
        return try_load_catalog_managed_table(
            ctx,
            lakehouse_table,
            log_store,
            config,
            version,
            state,
            authoritative,
        )
        .await;
    }

    // The files of the table are loaded at once only when the table is expected not to be
    // catalog-managed, since a catalog-managed table is loaded again with its catalog
    // commits. The latest protocol decides, so only a table that the catalog told about
    // is loaded at an earlier version at once.
    let expected = state.catalog_managed == DeltaCatalogManaged::No;
    let direct = expected || (version.is_none() && !config.require_files);
    let detect_version = version.filter(|_| expected);
    let detect_config = if direct {
        config.clone()
    } else {
        DeltaSnapshotConfig {
            require_files: false,
            ..Default::default()
        }
    };
    let catalog_table_ref = Some(snapshot_catalog_table(lakehouse_table));
    match load_table_snapshot(
        ctx,
        log_store.clone(),
        detect_config,
        detect_version,
        authoritative,
        lakehouse_table.table_identity.table_id.as_deref(),
        catalog_table_ref,
    )
    .await
    {
        Ok(table) => {
            let snapshot = table.snapshot()?.clone();
            if snapshot.protocol().is_catalog_managed() {
                let state = DeltaCatalogState {
                    commits: None,
                    ..state
                };
                try_load_catalog_managed_table(
                    ctx,
                    lakehouse_table,
                    log_store,
                    config,
                    version,
                    state,
                    authoritative,
                )
                .await
            } else if direct
                || (version == Some(snapshot.version())
                    && !config.require_files
                    && !config.require_transactions)
            {
                Ok(Some(table))
            } else {
                let table = load_table_snapshot(
                    ctx,
                    log_store,
                    config,
                    version,
                    authoritative,
                    lakehouse_table.table_identity.table_id.as_deref(),
                    catalog_table_ref,
                )
                .await
                .map_err(open_table_error)?;
                Ok(Some(table))
            }
        }
        Err(DeltaTableError::MissingDeltaLog | DeltaTableError::FileNotFound(_)) => {
            if !expected
                && state.registered_before_log
                && bootstrap_catalog_managed_delta_table(ctx, lakehouse_table, log_store.clone())
                    .await?
            {
                let state = DeltaCatalogState {
                    registered_before_log: false,
                    ..state
                };
                try_load_catalog_managed_table(
                    ctx,
                    lakehouse_table,
                    log_store,
                    config,
                    version,
                    state,
                    authoritative,
                )
                .await
            } else {
                Ok(None)
            }
        }
        // The ratified commits of a catalog-managed table replace its published commits,
        // so a table whose published log cannot be read may still be read with them when
        // the catalog did not tell whether the table is catalog-managed. The error of the
        // published log is reported unless the fallback actually loads a catalog-managed table.
        Err(error) if !expected => {
            match try_load_catalog_managed_table(
                ctx,
                lakehouse_table,
                log_store,
                config,
                version,
                state,
                authoritative,
            )
            .await
            {
                Ok(Some(table))
                    if table
                        .snapshot()
                        .is_ok_and(|snapshot| snapshot.protocol().is_catalog_managed()) =>
                {
                    Ok(Some(table))
                }
                Ok(_) => Err(open_table_error(error)),
                Err(catalog_error) => Err(open_table_error(error).context(format!(
                    "Failed to load the published Delta log of {}, and the catalog commits are not available: {catalog_error}",
                    lakehouse_table.catalog_table().join(".")
                ))),
            }
        }
        Err(error) => Err(open_table_error(error)),
    }
}

/// The error of a table without a Delta log in a catalog that registers a table after
/// version 0 of the table is published, where nothing is written for such a table.
fn missing_delta_log_error(
    log_store: &LogStoreRef,
    lakehouse_table: &LakehouseExecutionContext,
    kind: &str,
) -> DataFusionError {
    DataFusionError::External(Box::new(DeltaTableError::generic(format!(
        "Delta log not found at `{}` for the {kind} `{}`; \
         check the table location and the storage credentials",
        log_store.config().location,
        lakehouse_table.catalog_table().join(".")
    ))))
}

/// Loads the snapshot of a catalog-managed table with the ratified commits of the catalog.
async fn try_load_catalog_managed_table<C>(
    ctx: &C,
    lakehouse_table: &LakehouseExecutionContext,
    log_store: LogStoreRef,
    config: DeltaSnapshotConfig,
    version: Option<i64>,
    state: DeltaCatalogState,
    authoritative: bool,
) -> Result<Option<DeltaTable>>
where
    C: SessionExtensionAccessor + ?Sized,
{
    let commits =
        load_catalog_managed_commits(ctx, lakehouse_table, version, state.commits).await?;
    let snapshot_config = DeltaSnapshotConfig {
        catalog_managed_commits: Some(commits),
        ..config
    };
    let table_id = lakehouse_table.table_identity.table_id.as_deref();
    let catalog_table_ref = Some(snapshot_catalog_table(lakehouse_table));
    match load_table_snapshot(
        ctx,
        log_store.clone(),
        snapshot_config.clone(),
        version,
        authoritative,
        table_id,
        catalog_table_ref,
    )
    .await
    {
        Ok(table) => Ok(Some(table)),
        Err(DeltaTableError::MissingDeltaLog | DeltaTableError::FileNotFound(_)) => {
            if state.registered_before_log
                && bootstrap_catalog_managed_delta_table(ctx, lakehouse_table, log_store.clone())
                    .await?
            {
                let table = load_table_snapshot(
                    ctx,
                    log_store,
                    snapshot_config,
                    version,
                    authoritative,
                    table_id,
                    catalog_table_ref,
                )
                .await
                .map_err(open_table_error)?;
                return Ok(Some(table));
            }
            Ok(None)
        }
        Err(error) => Err(open_table_error(error)),
    }
}

/// Key for pinning one Delta Lake table snapshot per statement.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub(crate) struct DeltaPinKey {
    scheme: String,
    authority: String,
    path: String,
    query: Option<String>,
    fragment: Option<String>,
    catalog_managed: bool,
}

impl DeltaPinKey {
    pub(crate) fn new(table_url: &Url, catalog_managed: bool) -> Self {
        let (scheme, authority) = canonical_storage_key(table_url);
        let path = match table_url.path() {
            "/" => "/".to_string(),
            p => p.trim_end_matches('/').to_string(),
        };
        Self {
            scheme,
            authority,
            path,
            query: table_url.query().map(str::to_string),
            fragment: table_url.fragment().map(str::to_string),
            catalog_managed,
        }
    }
}

#[derive(Clone, Copy)]
pub(crate) enum DeltaPinAccess<'a> {
    None,
    /// Uses an existing pin for a table already read earlier in the statement,
    /// without inserting a write target into the pin map on a cache miss.
    ReadOnly(&'a LakeSnapshotPins),
    /// Reads an existing pin or records the loaded snapshot on a cache miss.
    ReadWrite(&'a LakeSnapshotPins),
}

impl<'a> DeltaPinAccess<'a> {
    pub(crate) fn read_only(pins: Option<&'a LakeSnapshotPins>) -> Self {
        pins.map_or(Self::None, Self::ReadOnly)
    }

    fn read_write(pins: Option<&'a LakeSnapshotPins>) -> Self {
        pins.map_or(Self::None, Self::ReadWrite)
    }

    fn pins(self) -> Option<&'a LakeSnapshotPins> {
        match self {
            Self::None => None,
            Self::ReadOnly(pins) | Self::ReadWrite(pins) => Some(pins),
        }
    }

    fn insert_on_miss(self) -> bool {
        matches!(self, Self::ReadWrite(_))
    }
}

pub(crate) enum PinnedSnapshotReload {
    /// `pinned.version()` was authoritatively reloaded and matches `pinned`'s metadata and protocol.
    Matched(Arc<DeltaSnapshot>),
    /// `pinned.version()` still exists in the log, but its metadata or protocol no longer matches.
    Mismatched,
    /// `pinned.version()` is no longer authoritatively replayable from the Delta log.
    Unavailable(DeltaTableError),
}

/// Authoritatively reloads `pinned.version()` from the Delta log without consulting `.crc`
/// checksum fast paths and classifies whether the table's metadata and protocol still match.
pub(crate) async fn reload_pinned_snapshot(
    log_store: &LogStoreRef,
    config: DeltaSnapshotConfig,
    pinned: &DeltaSnapshot,
) -> PinnedSnapshotReload {
    match DeltaSnapshot::try_new_authoritative(log_store.as_ref(), config, Some(pinned.version()))
        .await
    {
        Ok(snapshot)
            if snapshot.metadata() == pinned.metadata()
                && snapshot.protocol() == pinned.protocol() =>
        {
            PinnedSnapshotReload::Matched(Arc::new(snapshot))
        }
        Ok(_) => PinnedSnapshotReload::Mismatched,
        Err(err) => PinnedSnapshotReload::Unavailable(err),
    }
}

async fn require_pinned_snapshot(
    log_store: &LogStoreRef,
    config: DeltaSnapshotConfig,
    pinned: &DeltaSnapshot,
) -> Result<Arc<DeltaSnapshot>> {
    let cause = match reload_pinned_snapshot(log_store, config, pinned).await {
        PinnedSnapshotReload::Matched(snapshot) => return Ok(snapshot),
        PinnedSnapshotReload::Mismatched => None,
        PinnedSnapshotReload::Unavailable(err) => Some(err),
    };
    Err(pinned_version_unavailable_error(
        &log_store.config().location,
        pinned.version(),
        cause.as_ref(),
    ))
}

pub(crate) fn pinned_version_unavailable_error(
    table_url: &Url,
    version: i64,
    cause: Option<&DeltaTableError>,
) -> DataFusionError {
    let cause = cause.map(|e| format!(" ({e})")).unwrap_or_default();
    DataFusionError::Plan(format!(
        "The Delta Lake table at {table_url} was replaced by another table, \
        or no longer has the version {version} that the statement read \
        earlier, while the statement was planned{cause}. Run the statement \
        again."
    ))
}

pub(crate) async fn load_delta_read_state(
    ctx: &dyn Session,
    table_url: Url,
    schema: Option<Schema>,
    options: DeltaReadOptions,
    metadata_only: bool,
    case_sensitive: bool,
    lakehouse_table: Option<LakehouseExecutionContext>,
    pin_access: DeltaPinAccess<'_>,
) -> Result<(Arc<DeltaSnapshot>, LogStoreRef, DeltaScanConfig)> {
    let reads_catalog_table = lakehouse_table.is_some();
    let url = ListingTableUrl::try_new(table_url.clone(), None)?;
    let object_store = ctx.runtime_env().object_store(&url)?;
    let storage_config = StorageConfig;
    let log_store =
        create_logstore_with_object_store(object_store, table_url.clone(), storage_config)?;

    let catalog_managed = resolved_delta_catalog_context(lakehouse_table.as_ref()).is_some();
    let mut table_config = delta_read_snapshot_config(metadata_only, &options);
    let require_files = table_config.require_files;

    // The reads of a table in a statement read the snapshot that the first of them read,
    // unless they travel in time or read changes. A read that needs the files of the
    // snapshot loads them for the version of a snapshot that was read without them.
    let pins = pin_access.pins().filter(|_| {
        options.version_as_of.is_none()
            && options.timestamp_as_of.is_none()
            && !options.read_change_feed
    });
    let pin_key = pins.map(|_| DeltaPinKey::new(&table_url, catalog_managed));
    let pinned = match (pins, &pin_key) {
        (Some(pins), Some(pin_key)) => pins.get::<DeltaPinKey, DeltaSnapshot>(pin_key)?,
        _ => None,
    };
    let snapshot = match pinned {
        Some(pinned)
            if (pinned.load_config().require_files || !require_files)
                && (metadata_only || pinned.has_authoritative_header()) =>
        {
            pinned
        }
        Some(pinned) => {
            // The read loads the files of the version that the statement read, reusing the
            // pinned snapshot's catalog-managed commits without asking the catalog again.
            table_config.catalog_managed_commits =
                pinned.load_config().catalog_managed_commits.clone();
            let snapshot = require_pinned_snapshot(&log_store, table_config, &pinned).await?;
            if pin_access.insert_on_miss()
                && let (Some(pins), Some(pin_key)) = (pins, pin_key)
            {
                pins.insert(pin_key, Arc::clone(&snapshot))?;
            }
            snapshot
        }
        None => {
            // Any snapshot inserted into `LakeSnapshotPins` or used for data reads
            // (`!metadata_only`, including `metadataAsDataRead = true` and time-travel reads)
            // must be loaded authoritatively from the Delta log (never via `.crc` checksum
            // fast paths) so `reload_pinned_snapshot` and `load_validated_checksum` always
            // cross-check against authoritative protocol/metadata/domainMetadata.
            let will_pin = pin_access.insert_on_miss() && pins.is_some();
            let authoritative = will_pin || !metadata_only;
            let timestamp_as_of = options
                .version_as_of
                .is_none()
                .then_some(options.timestamp_as_of.as_deref())
                .flatten();
            let original_require_files = table_config.require_files;
            let initial_config = if timestamp_as_of.is_some() {
                DeltaSnapshotConfig {
                    require_files: false,
                    ..table_config.clone()
                }
            } else {
                table_config
            };
            let mut deltalake_table = match open_catalog_table_inner(
                &ctx,
                lakehouse_table.as_ref(),
                log_store.clone(),
                initial_config,
                options.version_as_of,
                authoritative,
            )
            .await
            {
                Ok(table) => table,
                Err(err) => {
                    if !reads_catalog_table {
                        let time_travel =
                            options.version_as_of.is_some() || options.timestamp_as_of.is_some();
                        if matches!(
                            err,
                            DeltaTableError::MissingDeltaLog | DeltaTableError::TableNotFound(_)
                        ) || (time_travel
                            && matches!(
                                log_store.get_latest_version(-1).await,
                                Err(DeltaError::MissingVersion)
                            ))
                        {
                            sail_data_source::ensure_read_path_exists(ctx, &url).await?;
                            return Err(DeltaTableError::TableNotFound(log_store.root_uri()).into());
                        }
                    } else if matches!(
                        err,
                        DeltaTableError::MissingDeltaLog | DeltaTableError::TableNotFound(_)
                    ) {
                        return Err(DeltaTableError::TableNotFound(log_store.root_uri()).into());
                    }
                    return Err(open_table_error(err));
                }
            };

            // The table is loaded at the version of the timestamp of the read, which is found
            // from the latest snapshot.
            if let Some(timestamp) = timestamp_as_of {
                load_table_as_of_timestamp(
                    &mut deltalake_table,
                    timestamp,
                    original_require_files,
                    authoritative,
                )
                .await?;
            }

            let snapshot = deltalake_table.snapshot()?.clone();
            if will_pin && let (Some(pins), Some(pin_key)) = (pins, pin_key) {
                pins.insert(pin_key, Arc::clone(&snapshot))?;
            }
            snapshot
        }
    };

    let scan_config = DeltaScanConfig {
        file_metadata: vec![],
        file_column_name: None,
        row_index_column_name: None,
        hash_partition_files: false,
        wrap_partition_values: false,
        enable_parquet_pushdown: true,
        schema: match schema {
            Some(_)
                if reads_catalog_table
                    && (options.version_as_of.is_some() || options.timestamp_as_of.is_some()) =>
            {
                Some(Arc::new(snapshot.schema().clone()))
            }
            Some(ref s) if s.fields().is_empty() => None,
            Some(s) if reads_catalog_table => {
                let refreshed = refresh_catalog_delta_schema(s, snapshot.schema(), case_sensitive);
                // The catalog schema does not carry Delta column mapping metadata, but the
                // physical scan attaches it, so the logical schema must carry it as well.
                let refreshed =
                    if snapshot.effective_column_mapping_mode() == ColumnMappingMode::None {
                        refreshed
                    } else {
                        attach_column_mapping_metadata(&refreshed, snapshot.schema())
                    };
                Some(Arc::new(refreshed))
            }
            Some(s) => Some(Arc::new(s)),
            None => None,
        },
        commit_version_column_name: None,
        commit_timestamp_column_name: None,
        delta_log_replay_strategy: options.delta_log_replay_strategy,
        metadata_aggregate: None,
        row_tracking_columns: None,
    };

    Ok((snapshot, log_store, scan_config))
}

fn match_catalog_fields(
    catalog_fields: &[Arc<Field>],
    snapshot_fields: &[Arc<Field>],
    case_sensitive: bool,
) -> (Vec<Option<usize>>, Vec<bool>) {
    use sail_common::utils::string::spark_case_insensitive_name_key;

    let mut exact_catalog: HashMap<&str, Vec<usize>> = HashMap::with_capacity(catalog_fields.len());
    let mut ci_catalog: HashMap<String, Vec<usize>> = if case_sensitive {
        HashMap::new()
    } else {
        HashMap::with_capacity(catalog_fields.len())
    };
    for (idx, field) in catalog_fields.iter().enumerate() {
        exact_catalog
            .entry(field.name().as_str())
            .or_default()
            .push(idx);
        if !case_sensitive {
            ci_catalog
                .entry(spark_case_insensitive_name_key(field.name()))
                .or_default()
                .push(idx);
        }
    }

    let mut matched_catalog = vec![false; catalog_fields.len()];
    let mut matched_for_snapshot = vec![None; snapshot_fields.len()];

    // Reserve exact matches before allowing case-insensitive fallback.
    for (snap_idx, snapshot_field) in snapshot_fields.iter().enumerate() {
        if let Some(cat_idx) = exact_catalog
            .get(snapshot_field.name().as_str())
            .and_then(|indices| indices.iter().copied().find(|&idx| !matched_catalog[idx]))
        {
            matched_catalog[cat_idx] = true;
            matched_for_snapshot[snap_idx] = Some(cat_idx);
        }
    }

    if !case_sensitive {
        for (snap_idx, snapshot_field) in snapshot_fields.iter().enumerate() {
            if matched_for_snapshot[snap_idx].is_some() {
                continue;
            }
            if let Some(cat_idx) = ci_catalog
                .get(&spark_case_insensitive_name_key(snapshot_field.name()))
                .and_then(|indices| indices.iter().copied().find(|&idx| !matched_catalog[idx]))
            {
                matched_catalog[cat_idx] = true;
                matched_for_snapshot[snap_idx] = Some(cat_idx);
            }
        }
    }

    (matched_for_snapshot, matched_catalog)
}

fn refresh_catalog_delta_schema(
    catalog_schema: Schema,
    snapshot_schema: &Schema,
    case_sensitive: bool,
) -> Schema {
    let (matched_for_snapshot, matched_catalog) = match_catalog_fields(
        catalog_schema.fields(),
        snapshot_schema.fields(),
        case_sensitive,
    );
    let mut refreshed_by_catalog: Vec<Option<Arc<Field>>> =
        vec![None; catalog_schema.fields().len()];
    let mut snapshot_order_fields = Vec::with_capacity(snapshot_schema.fields().len());
    let mut added = false;

    for (snapshot_field, matched_index) in snapshot_schema.fields().iter().zip(matched_for_snapshot)
    {
        let field = if let Some(idx) = matched_index {
            let refreshed = Arc::new(refresh_catalog_delta_field(
                catalog_schema.field(idx),
                snapshot_field.as_ref(),
                case_sensitive,
            ));
            refreshed_by_catalog[idx] = Some(refreshed.clone());
            refreshed
        } else {
            added = true;
            snapshot_field.clone()
        };
        snapshot_order_fields.push(field);
    }

    let pruned = matched_catalog.iter().any(|&matched| !matched);
    let fields = if pruned || added {
        snapshot_order_fields
    } else {
        refreshed_by_catalog.into_iter().flatten().collect()
    };
    Schema::new_with_metadata(fields, catalog_schema.metadata().clone())
}

fn refresh_catalog_delta_field(
    catalog_field: &Field,
    snapshot_field: &Field,
    case_sensitive: bool,
) -> Field {
    let data_type = match (catalog_field.data_type(), snapshot_field.data_type()) {
        (DataType::Struct(catalog_fields), DataType::Struct(snapshot_fields)) => {
            let (matched_for_snapshot, _) =
                match_catalog_fields(catalog_fields, snapshot_fields, case_sensitive);
            let fields = snapshot_fields
                .iter()
                .zip(matched_for_snapshot)
                .map(|(snapshot_child, matched_index)| {
                    if let Some(idx) = matched_index {
                        Arc::new(refresh_catalog_delta_field(
                            catalog_fields[idx].as_ref(),
                            snapshot_child.as_ref(),
                            case_sensitive,
                        ))
                    } else {
                        snapshot_child.clone()
                    }
                })
                .collect::<Vec<_>>();
            DataType::Struct(fields.into())
        }
        (DataType::List(catalog_child), DataType::List(snapshot_child)) => {
            DataType::List(Arc::new(refresh_catalog_delta_field(
                catalog_child,
                snapshot_child,
                case_sensitive,
            )))
        }
        (DataType::LargeList(catalog_child), DataType::LargeList(snapshot_child)) => {
            DataType::LargeList(Arc::new(refresh_catalog_delta_field(
                catalog_child,
                snapshot_child,
                case_sensitive,
            )))
        }
        (
            DataType::FixedSizeList(catalog_child, catalog_size),
            DataType::FixedSizeList(snapshot_child, _),
        ) => DataType::FixedSizeList(
            Arc::new(refresh_catalog_delta_field(
                catalog_child,
                snapshot_child,
                case_sensitive,
            )),
            *catalog_size,
        ),
        (DataType::Map(catalog_entries, sorted), DataType::Map(snapshot_entries, _)) => {
            DataType::Map(
                Arc::new(refresh_catalog_delta_map_entries(
                    catalog_entries,
                    snapshot_entries,
                    case_sensitive,
                )),
                *sorted,
            )
        }
        (DataType::Timestamp(..), DataType::Timestamp(..)) => catalog_field.data_type().clone(),
        _ => snapshot_field.data_type().clone(),
    };
    catalog_field
        .clone()
        .with_name(snapshot_field.name())
        .with_data_type(data_type)
        .with_nullable(snapshot_field.is_nullable())
}

/// Refreshes map entries by position, since the catalog and the Delta log may name
/// the entries, key, and value fields differently. The Delta log names are kept
/// because the Parquet files are read with them.
fn refresh_catalog_delta_map_entries(
    catalog_entries: &Field,
    snapshot_entries: &Field,
    case_sensitive: bool,
) -> Field {
    match (catalog_entries.data_type(), snapshot_entries.data_type()) {
        (DataType::Struct(catalog_fields), DataType::Struct(snapshot_fields))
            if catalog_fields.len() == 2 && snapshot_fields.len() == 2 =>
        {
            let fields = catalog_fields
                .iter()
                .zip(snapshot_fields.iter())
                .map(|(catalog_child, snapshot_child)| {
                    Arc::new(
                        refresh_catalog_delta_field(catalog_child, snapshot_child, case_sensitive)
                            .with_name(snapshot_child.name())
                            .with_nullable(snapshot_child.is_nullable()),
                    )
                })
                .collect::<Vec<_>>();
            snapshot_entries
                .clone()
                .with_data_type(DataType::Struct(fields.into()))
        }
        _ => snapshot_entries.clone(),
    }
}

/// Loads the latest version of the table that was committed at or before the timestamp.
async fn load_table_as_of_timestamp(
    table: &mut DeltaTable,
    timestamp: &str,
    original_require_files: bool,
    authoritative: bool,
) -> Result<()> {
    let datetime = parse_timestamp_as_of(timestamp)?;
    let (target_version, _) = find_commit_for_timestamp(table, datetime)
        .await
        .map_err(|e| {
            if matches!(e, DeltaTableError::MissingVersion) {
                DeltaTableError::generic(format!(
                    "No version of the Delta table exists at or before timestamp {timestamp}"
                ))
            } else {
                e
            }
        })?;
    let mut trimmed = false;
    if let Some(commits) = table.config.catalog_managed_commits.as_mut() {
        let prev_len = commits.commits.len();
        commits
            .commits
            .retain(|commit| commit.version <= target_version);
        if commits.commits.len() != prev_len {
            trimmed = true;
        }
        if commits.latest_table_version >= 0 {
            let capped = commits.latest_table_version.min(target_version);
            if capped != commits.latest_table_version {
                commits.latest_table_version = capped;
                trimmed = true;
            }
        }
    }
    table.config.require_files = original_require_files;
    if original_require_files || trimmed {
        table.state = None;
    }
    if authoritative {
        table.load_version_authoritative(target_version).await?;
    } else {
        table.load_version(target_version).await?;
    }
    Ok(())
}

/// Returns the version and effective time in milliseconds of the latest commit at or before the timestamp.
pub(crate) async fn find_commit_for_timestamp(
    table: &mut DeltaTable,
    datetime: DateTime<Utc>,
) -> DeltaResult<(i64, i64)> {
    table.load().await?;
    let log_store = table.log_store();
    let store = log_store.object_store(None);
    let catalog = table.config.catalog_managed_commits.as_ref();
    let latest_version = table.snapshot()?.version();
    let target_ts = datetime.timestamp_millis();

    let (uses_ict_at_latest, ict_enablement) = {
        let snapshot = table.snapshot()?;
        (
            version_uses_in_commit_timestamps(
                latest_version,
                snapshot.protocol(),
                snapshot.metadata(),
            ),
            snapshot.in_commit_timestamp_enablement(),
        )
    };

    // Fast path for in-commit timestamps: avoid listing the full retained log
    // when the requested timestamp falls at or after the latest commit or
    // the latest checkpoint.
    if uses_ict_at_latest
        && ict_enablement.is_none_or(|(_, enablement_ts)| target_ts >= enablement_ts)
    {
        let latest_ts = table.get_version_timestamp(latest_version).await?;
        if latest_ts <= target_ts {
            return Ok((latest_version, latest_ts));
        }

        let ict_floor = ict_enablement.map(|(version, _)| version).unwrap_or(0);
        if let Some(hint) = read_last_checkpoint_hint_from_store(store.clone()).await
            && hint.version >= ict_floor
            && hint.version <= latest_version
        {
            let tail_entries = list_delta_log_entries_from(store.clone(), hint.version).await?;
            if earliest_searchable_version(&tail_entries, catalog, latest_version)
                == Some(hint.version)
            {
                let cp_ts = table.get_version_timestamp(hint.version).await?;
                if cp_ts <= target_ts {
                    return binary_search_ict_timestamp(
                        table,
                        hint.version,
                        latest_version,
                        target_ts,
                    )
                    .await;
                }
            }
        }
    }

    let entries = list_delta_log_entries_from(store, 0).await?;
    // SPDX-SnippetBegin
    // SPDX-License-Identifier: Apache-2.0
    // SPDX-SnippetComment: Credit: https://github.com/delta-io/delta/blob/v4.4.0/spark/src/main/scala/org/apache/spark/sql/delta/DeltaHistoryManager.scala#L376-L428
    // Cleanup may leave JSON files older than the first replayable snapshot or
    // gaps before a checkpoint/compacted log. Only include the contiguous suffix
    // of replayable versions that have commit files so unreplayable commits cannot
    // skew timestamp normalization or be selected by timestamp lookup.
    let earliest_version = earliest_searchable_version(&entries, catalog, latest_version)
        .ok_or(DeltaError::MissingVersion)?;
    let snapshot = table.snapshot()?;
    let (min_version, max_version) = match ict_enablement {
        Some((version, timestamp)) if target_ts >= timestamp => {
            (earliest_version.max(version), latest_version)
        }
        Some((version, _)) => (earliest_version, version - 1),
        None => (earliest_version, latest_version),
    };
    if min_version > max_version {
        return Err(DeltaError::MissingVersion);
    }
    if !version_uses_in_commit_timestamps(max_version, snapshot.protocol(), snapshot.metadata()) {
        let timestamps = if snapshot
            .protocol()
            .supports_writer_feature(&crate::spec::TableFeature::InCommitTimestamp)
        {
            resolve_historical_timestamps(snapshot, &log_store, entries, min_version..=max_version)
                .await?
        } else {
            non_ict_timestamps(snapshot, &log_store, entries, min_version..=max_version).await?
        };
        return timestamps
            .into_iter()
            .rev()
            .find(|(_, timestamp)| *timestamp <= target_ts)
            .ok_or(DeltaError::MissingVersion);
    }

    binary_search_ict_timestamp(table, min_version, max_version, target_ts).await
    // SPDX-SnippetEnd
}

async fn binary_search_ict_timestamp(
    table: &DeltaTable,
    mut min_version: i64,
    mut max_version: i64,
    target_ts: i64,
) -> DeltaResult<(i64, i64)> {
    // In-commit timestamps are already strictly increasing.
    let mut target = None;
    while min_version <= max_version {
        let pivot = min_version + (max_version - min_version) / 2;
        let pivot_ts = table.get_version_timestamp(pivot).await?;
        if pivot_ts <= target_ts {
            target = Some((pivot, pivot_ts));
            min_version = pivot + 1;
        } else {
            max_version = pivot - 1;
        }
    }
    target.ok_or(DeltaError::MissingVersion)
}

pub(crate) fn earliest_searchable_version(
    entries: &[ObjectMeta],
    catalog: Option<&CatalogManagedCommitSet>,
    latest_version: i64,
) -> Option<i64> {
    let mut commits: BTreeSet<i64> = entries
        .iter()
        .filter_map(|meta| parse_commit_version_from_location(&meta.location))
        .filter(|version| *version <= latest_version)
        .collect();
    let catalog_versions: BTreeSet<i64> = catalog
        .into_iter()
        .flat_map(|set| set.commits.iter().map(|commit| commit.version))
        .filter(|version| *version <= latest_version)
        .collect();
    commits.extend(catalog_versions.iter().copied());
    if !commits.contains(&latest_version) {
        return None;
    }

    let checkpoint_entries = entries
        .iter()
        .filter(|meta| {
            parse_checkpoint_version_from_location(&meta.location)
                .is_some_and(|version| version <= latest_version)
        })
        .cloned();
    let checkpoints: BTreeSet<i64> = complete_checkpoint_file_sets(checkpoint_entries)
        .into_iter()
        .map(|checkpoint| checkpoint.version())
        .collect();

    let mut compactions_by_start: BTreeMap<i64, Vec<i64>> = BTreeMap::new();
    for meta in entries {
        if let Some((start, end)) = parse_compacted_json_versions_from_location(&meta.location)
            && end <= latest_version
            && catalog_versions.range(start..=end).next().is_none()
        {
            compactions_by_start.entry(start).or_default().push(end);
        }
    }

    let mut replayable: BTreeSet<i64> = checkpoints.clone();
    let mut intervals: Vec<(i64, i64)> = Vec::new();
    let mut current_start = 0i64;
    for &cp in &checkpoints {
        if current_start < cp {
            intervals.push((current_start, cp - 1));
        }
        current_start = cp.saturating_add(1);
    }
    if current_start <= latest_version {
        intervals.push((current_start, latest_version));
    }

    for (start, end) in intervals {
        let mut reachable: BTreeSet<i64> = BTreeSet::new();
        let mut frontier: BTreeSet<i64> = BTreeSet::new();
        frontier.insert(start);
        while let Some(pos) = frontier.pop_first() {
            if pos > end {
                break;
            }
            if commits.contains(&pos)
                && reachable.insert(pos)
                && let Some(next) = pos.checked_add(1)
            {
                frontier.insert(next);
            }
            if let Some(ends) = compactions_by_start.get(&pos) {
                for &compaction_end in ends {
                    if compaction_end <= end
                        && reachable.insert(compaction_end)
                        && let Some(next) = compaction_end.checked_add(1)
                    {
                        frontier.insert(next);
                    }
                }
            }
        }
        replayable.extend(reachable);
    }

    if !replayable.contains(&latest_version) {
        return None;
    }
    let mut earliest = latest_version;
    while earliest > 0 {
        let prev = earliest - 1;
        if commits.contains(&prev) && replayable.contains(&prev) {
            earliest = prev;
        } else {
            break;
        }
    }
    Some(earliest)
}

pub(crate) fn parse_timestamp_as_of(timestamp: &str) -> DeltaResult<DateTime<Utc>> {
    let rfc3339_result = DateTime::parse_from_rfc3339(timestamp);
    if let Ok(datetime) = rfc3339_result {
        return Ok(datetime.with_timezone(&Utc));
    }

    let mut last_error = rfc3339_result
        .err()
        .map(|e| format!("RFC3339 parsing error: {e}"));

    for format in [
        "%Y-%m-%d %H:%M:%S%.f",
        "%Y-%m-%dT%H:%M:%S%.f",
        "%Y-%m-%d %H:%M:%S",
        "%Y-%m-%dT%H:%M:%S",
    ] {
        match NaiveDateTime::parse_from_str(timestamp, format) {
            Ok(naive) => return Ok(Utc.from_utc_datetime(&naive)),
            Err(e) => {
                last_error = Some(format!("Failed to parse with format '{format}': {e}"));
            }
        }
    }

    let detail = last_error
        .map(|e| format!(" Details: {e}"))
        .unwrap_or_default();

    Err(DeltaTableError::generic(format!(
        "Invalid timestamp string: {timestamp}. Supported formats are: RFC3339 (e.g. '2024-01-02T03:04:05Z'), '%Y-%m-%d %H:%M:%S%.f', '%Y-%m-%dT%H:%M:%S%.f', '%Y-%m-%d %H:%M:%S', '%Y-%m-%dT%H:%M:%S'.{detail}",
    )))
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::sync::Arc;

    use datafusion::arrow::datatypes::{DataType, Field, Schema, TimeUnit};

    use super::{
        DeltaTable, earliest_searchable_version, effective_catalog_commit_end_version,
        find_commit_for_timestamp, refresh_catalog_delta_schema,
    };
    use crate::schema::attach_column_mapping_metadata;

    #[test]
    fn catalog_schema_refresh_appends_snapshot_fields_without_replacing_existing_types() {
        let catalog_timestamp = DataType::Timestamp(TimeUnit::Microsecond, None);
        let snapshot_timestamp = DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into()));
        let catalog_schema = Schema::new(vec![Field::new(
            "event_time",
            catalog_timestamp.clone(),
            true,
        )]);
        let snapshot_schema = Schema::new(vec![
            Field::new("event_time", snapshot_timestamp, true),
            Field::new("extra", DataType::Int32, true),
        ]);

        let refreshed = refresh_catalog_delta_schema(catalog_schema, &snapshot_schema, false);

        assert_eq!(refreshed.fields().len(), 2);
        assert_eq!(refreshed.field(0).data_type(), &catalog_timestamp);
        assert_eq!(refreshed.field(1).name(), "extra");
    }

    #[test]
    fn catalog_schema_refresh_uses_snapshot_nullability_recursively() {
        let schema = |nullable, timestamp: DataType, source: &str| {
            let metadata = HashMap::from([("source".to_string(), source.to_string())]);
            let field = |name, data_type| {
                Field::new(name, data_type, nullable).with_metadata(metadata.clone())
            };
            let element = Arc::new(field("element", timestamp));
            let nested =
                DataType::Struct(vec![field("items", DataType::List(element.clone()))].into());
            Schema::new_with_metadata(
                vec![
                    field("scalar", DataType::Int32),
                    field("payload", nested.clone()),
                    field(
                        "list",
                        DataType::List(Arc::new(field("element", nested.clone()))),
                    ),
                    field("large_list", DataType::LargeList(element.clone())),
                    field("fixed_list", DataType::FixedSizeList(element, 2)),
                    field(
                        "map",
                        DataType::Map(
                            Arc::new(Field::new(
                                "entries",
                                DataType::Struct(
                                    vec![
                                        field("key", DataType::Utf8).with_nullable(false),
                                        field("value", nested),
                                    ]
                                    .into(),
                                ),
                                false,
                            )),
                            false,
                        ),
                    ),
                ],
                metadata,
            )
        };
        let catalog_timestamp = DataType::Timestamp(TimeUnit::Microsecond, None);
        let snapshot_timestamp = DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into()));
        for nullable in [false, true] {
            let catalog = schema(!nullable, catalog_timestamp.clone(), "catalog");
            let snapshot = schema(nullable, snapshot_timestamp.clone(), "snapshot");
            let expected = schema(nullable, catalog_timestamp.clone(), "catalog");

            assert_eq!(
                refresh_catalog_delta_schema(catalog, &snapshot, false),
                expected
            );
        }
    }

    #[test]
    fn catalog_schema_refresh_appends_nested_snapshot_fields() {
        let catalog_timestamp = DataType::Timestamp(TimeUnit::Microsecond, None);
        let snapshot_timestamp = DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into()));
        let catalog_schema = Schema::new(vec![Field::new(
            "payload",
            DataType::Struct(
                vec![Field::new("event_time", catalog_timestamp.clone(), true)].into(),
            ),
            true,
        )]);
        let snapshot_schema = Schema::new(vec![Field::new(
            "payload",
            DataType::Struct(
                vec![
                    Field::new("event_time", snapshot_timestamp, true),
                    Field::new("extra", DataType::Int32, true),
                ]
                .into(),
            ),
            true,
        )]);

        let refreshed = refresh_catalog_delta_schema(catalog_schema, &snapshot_schema, false);
        assert_eq!(
            refreshed.field(0).data_type(),
            &DataType::Struct(
                vec![
                    Field::new("event_time", catalog_timestamp, true),
                    Field::new("extra", DataType::Int32, true),
                ]
                .into()
            )
        );
    }

    #[test]
    fn catalog_schema_refresh_prunes_renamed_or_dropped_nested_fields() {
        let catalog_schema = Schema::new(vec![Field::new(
            "s",
            DataType::Struct(
                vec![
                    Field::new("a", DataType::Int32, true),
                    Field::new("dropped", DataType::Utf8, true),
                ]
                .into(),
            ),
            true,
        )]);
        let snapshot_schema = Schema::new(vec![Field::new(
            "s",
            DataType::Struct(
                vec![
                    Field::new("a_renamed", DataType::Int64, true),
                    Field::new("b", DataType::Int64, true),
                ]
                .into(),
            ),
            true,
        )]);

        let refreshed = refresh_catalog_delta_schema(catalog_schema, &snapshot_schema, false);
        assert_eq!(
            refreshed.field(0).data_type(),
            &DataType::Struct(
                vec![
                    Field::new("a_renamed", DataType::Int64, true),
                    Field::new("b", DataType::Int64, true),
                ]
                .into()
            )
        );
    }

    #[test]
    fn catalog_schema_refresh_nested_struct_tracks_matched_children_and_case_sensitivity() {
        let catalog_schema = Schema::new(vec![Field::new(
            "s",
            DataType::Struct(
                vec![
                    Field::new("a", DataType::Int32, true)
                        .with_metadata(HashMap::from([("comment".into(), "doc".into())])),
                ]
                .into(),
            ),
            true,
        )]);
        let snapshot_schema = Schema::new(vec![Field::new(
            "s",
            DataType::Struct(
                vec![
                    Field::new("a", DataType::Int64, true),
                    Field::new("A", DataType::Int64, true),
                ]
                .into(),
            ),
            true,
        )]);

        // A single catalog child field must never be matched twice across distinct snapshot children.
        for case_sensitive in [false, true] {
            let refreshed = refresh_catalog_delta_schema(
                catalog_schema.clone(),
                &snapshot_schema,
                case_sensitive,
            );
            assert_eq!(
                refreshed.field(0).data_type(),
                &DataType::Struct(
                    vec![
                        Field::new("a", DataType::Int64, true)
                            .with_metadata(HashMap::from([("comment".into(), "doc".into())])),
                        Field::new("A", DataType::Int64, true),
                    ]
                    .into()
                )
            );
        }

        // Exact matches are reserved before case-insensitive fallback, so a sibling
        // differing only in case does not steal catalog metadata when appearing earlier.
        let reversed_snapshot = Schema::new(vec![Field::new(
            "s",
            DataType::Struct(
                vec![
                    Field::new("A", DataType::Int64, true),
                    Field::new("a", DataType::Int64, true),
                ]
                .into(),
            ),
            true,
        )]);
        for case_sensitive in [false, true] {
            let refreshed = refresh_catalog_delta_schema(
                catalog_schema.clone(),
                &reversed_snapshot,
                case_sensitive,
            );
            assert_eq!(
                refreshed.field(0).data_type(),
                &DataType::Struct(
                    vec![
                        Field::new("A", DataType::Int64, true),
                        Field::new("a", DataType::Int64, true)
                            .with_metadata(HashMap::from([("comment".into(), "doc".into())])),
                    ]
                    .into()
                )
            );
        }

        // Top-level schema refresh follows the same exact-match reservation rule.
        let top_catalog = Schema::new(vec![
            Field::new("a", DataType::Int32, true)
                .with_metadata(HashMap::from([("comment".into(), "doc".into())])),
        ]);
        let top_snapshot = Schema::new(vec![
            Field::new("A", DataType::Int64, true),
            Field::new("a", DataType::Int64, true),
        ]);
        for case_sensitive in [false, true] {
            let refreshed =
                refresh_catalog_delta_schema(top_catalog.clone(), &top_snapshot, case_sensitive);
            assert_eq!(
                refreshed,
                Schema::new(vec![
                    Field::new("A", DataType::Int64, true),
                    Field::new("a", DataType::Int64, true)
                        .with_metadata(HashMap::from([("comment".into(), "doc".into())])),
                ])
            );
        }
    }

    #[test]
    fn catalog_schema_refresh_canonicalizes_mapped_fields() {
        let mapped = |name: &str, physical: &str, id: u32, data_type: DataType| {
            Field::new(name, data_type, true).with_metadata(HashMap::from([
                ("delta.columnMapping.id".to_string(), id.to_string()),
                (
                    "delta.columnMapping.physicalName".to_string(),
                    physical.to_string(),
                ),
            ]))
        };
        let snapshot_schema = Schema::new(vec![
            mapped("EventID", "col-id", 1, DataType::Int32),
            mapped(
                "Payload",
                "col-payload",
                2,
                DataType::Struct(vec![mapped("Amount", "col-amount", 3, DataType::Int32)].into()),
            ),
        ]);
        let catalog_schema = Schema::new(vec![
            Field::new("eventid", DataType::Int32, true),
            Field::new(
                "payload",
                DataType::Struct(vec![Field::new("amount", DataType::Int32, true)].into()),
                true,
            ),
        ]);

        let refreshed = refresh_catalog_delta_schema(catalog_schema, &snapshot_schema, false);
        let refreshed = attach_column_mapping_metadata(&refreshed, &snapshot_schema);

        assert_eq!(refreshed, snapshot_schema);
    }

    #[test]
    fn catalog_schema_refresh_uses_snapshot_map_entry_names() {
        let catalog_map = DataType::Map(
            Arc::new(Field::new(
                "entries",
                DataType::Struct(
                    vec![
                        Field::new("keys", DataType::Utf8, false),
                        Field::new("values", DataType::Utf8, true),
                    ]
                    .into(),
                ),
                false,
            )),
            false,
        );
        let snapshot_map = DataType::Map(
            Arc::new(Field::new(
                "key_value",
                DataType::Struct(
                    vec![
                        Field::new("key", DataType::Utf8, false),
                        Field::new("value", DataType::Utf8, true),
                    ]
                    .into(),
                ),
                false,
            )),
            false,
        );
        let catalog_schema = Schema::new(vec![Field::new("properties", catalog_map, true)]);
        let snapshot_schema =
            Schema::new(vec![Field::new("properties", snapshot_map.clone(), true)]);

        let refreshed = refresh_catalog_delta_schema(catalog_schema, &snapshot_schema, false);

        assert_eq!(refreshed.fields().len(), 1);
        assert_eq!(refreshed.field(0).data_type(), &snapshot_map);
    }

    #[test]
    fn catalog_schema_refresh_keeps_catalog_map_value_types() {
        let catalog_timestamp = DataType::Timestamp(TimeUnit::Microsecond, None);
        let snapshot_timestamp = DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into()));
        let map_type = |entries: &str, key: &str, value: &str, value_type: DataType| {
            DataType::Map(
                Arc::new(Field::new(
                    entries,
                    DataType::Struct(
                        vec![
                            Field::new(key, DataType::Utf8, false),
                            Field::new(value, value_type, true),
                        ]
                        .into(),
                    ),
                    false,
                )),
                false,
            )
        };
        let catalog_schema = Schema::new(vec![Field::new(
            "events",
            map_type("entries", "keys", "values", catalog_timestamp.clone()),
            true,
        )]);
        let snapshot_schema = Schema::new(vec![Field::new(
            "events",
            map_type("key_value", "key", "value", snapshot_timestamp),
            true,
        )]);

        let refreshed = refresh_catalog_delta_schema(catalog_schema, &snapshot_schema, false);

        assert_eq!(
            refreshed.field(0).data_type(),
            &map_type("key_value", "key", "value", catalog_timestamp)
        );
    }

    #[test]
    fn catalog_schema_refresh_matches_snapshot_order_on_column_insert_or_rename() {
        let catalog_schema = Schema::new(vec![
            Field::new("a", DataType::Int32, true),
            Field::new("b", DataType::Int32, true),
        ]);
        let inserted_first = Schema::new(vec![
            Field::new("c", DataType::Int32, true),
            Field::new("a", DataType::Int32, true),
            Field::new("b", DataType::Int32, true),
        ]);
        let refreshed =
            refresh_catalog_delta_schema(catalog_schema.clone(), &inserted_first, false);
        let names: Vec<&str> = refreshed
            .fields()
            .iter()
            .map(|f| f.name().as_str())
            .collect();
        assert_eq!(names, vec!["c", "a", "b"]);

        let renamed_middle = Schema::new(vec![
            Field::new("a", DataType::Int32, true),
            Field::new("b_new", DataType::Int32, true),
        ]);
        let refreshed_rename =
            refresh_catalog_delta_schema(catalog_schema.clone(), &renamed_middle, false);
        let rename_names: Vec<&str> = refreshed_rename
            .fields()
            .iter()
            .map(|f| f.name().as_str())
            .collect();
        assert_eq!(rename_names, vec!["a", "b_new"]);

        let case_changed = Schema::new(vec![
            Field::new("b", DataType::Int32, true),
            Field::new("A", DataType::Int32, true),
        ]);
        let refreshed_cs = refresh_catalog_delta_schema(catalog_schema, &case_changed, true);
        let cs_names: Vec<&str> = refreshed_cs
            .fields()
            .iter()
            .map(|f| f.name().as_str())
            .collect();
        assert_eq!(cs_names, vec!["b", "A"]);
    }

    #[test]
    fn effective_catalog_commit_end_version_caps_requested_version() {
        assert_eq!(effective_catalog_commit_end_version(10, None), Some(10));
        assert_eq!(effective_catalog_commit_end_version(10, Some(7)), Some(7));
        assert_eq!(effective_catalog_commit_end_version(3, Some(7)), Some(3));
        assert_eq!(effective_catalog_commit_end_version(0, None), None);
        assert_eq!(effective_catalog_commit_end_version(-1, None), None);
    }

    fn dummy_entry(path: &str) -> object_store::ObjectMeta {
        object_store::ObjectMeta {
            location: object_store::path::Path::from(path),
            last_modified: chrono::Utc::now(),
            size: 1,
            e_tag: None,
            version: None,
        }
    }

    #[test]
    fn earliest_searchable_version_excludes_unreplayable_commits_before_checkpoint() {
        let entries = vec![
            dummy_entry("_delta_log/00000000000000000000.json"),
            dummy_entry("_delta_log/00000000000000000002.json"),
            dummy_entry("_delta_log/00000000000000000003.checkpoint.parquet"),
            dummy_entry("_delta_log/00000000000000000003.json"),
            dummy_entry("_delta_log/00000000000000000004.json"),
            dummy_entry("_delta_log/00000000000000000005.json"),
        ];
        assert_eq!(earliest_searchable_version(&entries, None, 5), Some(3));
    }

    #[test]
    fn earliest_searchable_version_supports_compacted_logs_without_checkpoint() {
        let entries = vec![
            dummy_entry("_delta_log/00000000000000000000.00000000000000000002.compacted.json"),
            dummy_entry("_delta_log/00000000000000000003.json"),
            dummy_entry("_delta_log/00000000000000000004.json"),
            dummy_entry("_delta_log/00000000000000000005.json"),
        ];
        assert_eq!(earliest_searchable_version(&entries, None, 5), Some(3));

        let mut with_v2_commit = entries;
        with_v2_commit.push(dummy_entry("_delta_log/00000000000000000002.json"));
        assert_eq!(
            earliest_searchable_version(&with_v2_commit, None, 5),
            Some(2)
        );
    }

    #[test]
    fn earliest_searchable_version_rejects_unreplayable_latest_version() {
        let entries = vec![
            dummy_entry("_delta_log/00000000000000000000.json"),
            dummy_entry("_delta_log/00000000000000000002.json"),
            dummy_entry("_delta_log/00000000000000000003.json"),
        ];
        assert_eq!(earliest_searchable_version(&entries, None, 3), None);
    }

    #[tokio::test]
    async fn find_commit_for_timestamp_handles_unreplayable_gap_and_compacted_log()
    -> datafusion_common::Result<()> {
        use chrono::{DateTime, Utc};
        use datafusion_common::DataFusionError;
        use object_store::ObjectStoreExt;
        use object_store::local::LocalFileSystem;
        use url::Url;

        use crate::checkpoint::{create_checkpoint_for, create_log_compaction_for};
        use crate::delta_log::{LogStoreRef, StorageConfig, default_logstore};
        use crate::snapshot::{DeltaSnapshot, DeltaSnapshotConfig};
        use crate::spec::{
            Add, CommitAction, DataType as DeltaDataType, DeltaError, DeltaOperation, Metadata,
            Protocol, SaveMode, StructField, StructType, commit_path,
        };
        use crate::transaction::CommitBuilder;

        struct TempDir(std::path::PathBuf);
        impl TempDir {
            fn new(prefix: &str) -> std::io::Result<Self> {
                let path = std::env::temp_dir().join(format!("{prefix}-{}", uuid::Uuid::new_v4()));
                std::fs::create_dir_all(&path)?;
                Ok(Self(path))
            }
            fn path(&self) -> &std::path::Path {
                &self.0
            }
        }
        impl Drop for TempDir {
            fn drop(&mut self) {
                let _ = std::fs::remove_dir_all(&self.0);
            }
        }

        async fn build_six_version_table(
            dir: &std::path::Path,
        ) -> datafusion_common::Result<(LogStoreRef, Url)> {
            let store = Arc::new(LocalFileSystem::new_with_prefix(dir)?);
            let url = Url::from_directory_path(dir).map_err(|()| {
                DataFusionError::Internal("failed to build directory url".to_string())
            })?;
            let log_store = default_logstore(store.clone(), store, &url, &StorageConfig);
            let protocol = Protocol::new(1, 2, None, None);
            let metadata = Metadata::try_new(
                Some("ts_test".to_string()),
                None,
                StructType::try_new([StructField::not_null("id", DeltaDataType::LONG)])?,
                vec![],
                0,
                HashMap::new(),
            )?;
            CommitBuilder::default()
                .with_actions(vec![
                    CommitAction::Protocol(protocol.clone()),
                    CommitAction::Metadata(metadata.clone()),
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
            for version in 1..=5 {
                let snapshot = Arc::new(
                    DeltaSnapshot::try_new(
                        log_store.as_ref(),
                        DeltaSnapshotConfig::default(),
                        None,
                        None,
                    )
                    .await?,
                );
                let add = Add {
                    path: format!("part-{version}.parquet"),
                    partition_values: HashMap::new(),
                    size: 100,
                    modification_time: 1_700_000_000_000 + version * 1_000,
                    data_change: true,
                    stats: Some(r#"{"numRecords":1}"#.to_string()),
                    tags: None,
                    deletion_vector: None,
                    base_row_id: None,
                    default_row_commit_version: None,
                    clustering_provider: None,
                    commit_version: None,
                    commit_timestamp: None,
                };
                CommitBuilder::default()
                    .with_actions(vec![CommitAction::Add(add)])
                    .build(
                        Some(snapshot),
                        log_store.clone(),
                        DeltaOperation::Write {
                            mode: SaveMode::Append,
                            partition_by: None,
                            predicate: None,
                            overwrite_scope: None,
                        },
                    )
                    .await?;
            }
            Ok((log_store, url))
        }

        // Layout 1: Retained JSON versions {0, 2, 3, 4, 5} with a checkpoint at 3.
        let gap_dir = TempDir::new("sail-delta-ts-gap")?;
        let (gap_log_store, _) = build_six_version_table(gap_dir.path()).await?;
        create_checkpoint_for(3, gap_log_store.as_ref(), uuid::Uuid::new_v4()).await?;
        let gap_store = gap_log_store.object_store(None);
        gap_store.delete(&commit_path(1)).await?;
        // Set explicit mtimes so v2 has a later mtime than v3..v5 if mistakenly included.
        let set_mtime = |dir: &std::path::Path, version: i64, secs: i64| -> std::io::Result<()> {
            let file_path = dir.join(format!("_delta_log/{version:020}.json"));
            let file = std::fs::File::options().write(true).open(file_path)?;
            let time = std::time::UNIX_EPOCH + std::time::Duration::from_secs(secs as u64);
            file.set_modified(time)
        };
        set_mtime(gap_dir.path(), 0, 1_700_000_000)?;
        set_mtime(gap_dir.path(), 2, 1_700_000_500)?;
        set_mtime(gap_dir.path(), 3, 1_700_000_100)?;
        set_mtime(gap_dir.path(), 4, 1_700_000_200)?;
        set_mtime(gap_dir.path(), 5, 1_700_000_300)?;

        let utc_ts = |secs: i64| -> datafusion_common::Result<DateTime<Utc>> {
            DateTime::<Utc>::from_timestamp(secs, 0)
                .ok_or_else(|| DataFusionError::Internal(format!("invalid timestamp {secs}")))
        };

        let mut gap_table = DeltaTable::new(gap_log_store, DeltaSnapshotConfig::default());
        let (v, ts) = find_commit_for_timestamp(&mut gap_table, utc_ts(1_700_000_150)?).await?;
        assert_eq!(v, 3);
        assert_eq!(ts, 1_700_000_100_000);

        let before_v3 = find_commit_for_timestamp(&mut gap_table, utc_ts(1_700_000_050)?).await;
        assert!(matches!(before_v3, Err(DeltaError::MissingVersion)));

        // Layout 2: Compacted [0, 2] JSON + commits 3..=5 without a checkpoint.
        let compacted_dir = TempDir::new("sail-delta-ts-compacted")?;
        let (compacted_log_store, _) = build_six_version_table(compacted_dir.path()).await?;
        create_log_compaction_for(0, 2, compacted_log_store.as_ref(), 0).await?;
        let compacted_store = compacted_log_store.object_store(None);
        for version in 0..=2 {
            compacted_store.delete(&commit_path(version)).await?;
        }
        set_mtime(compacted_dir.path(), 3, 1_700_000_100)?;
        set_mtime(compacted_dir.path(), 4, 1_700_000_200)?;
        set_mtime(compacted_dir.path(), 5, 1_700_000_300)?;

        let mut compacted_table =
            DeltaTable::new(compacted_log_store, DeltaSnapshotConfig::default());
        let (v, ts) =
            find_commit_for_timestamp(&mut compacted_table, utc_ts(1_700_000_250)?).await?;
        assert_eq!(v, 4);
        assert_eq!(ts, 1_700_000_200_000);

        let before_v3 =
            find_commit_for_timestamp(&mut compacted_table, utc_ts(1_700_000_050)?).await;
        assert!(matches!(before_v3, Err(DeltaError::MissingVersion)));

        Ok(())
    }
}
