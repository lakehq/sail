// SPDX-License-Identifier: Apache-2.0
// SPDX-FileComment: Credit: https://github.com/delta-io/delta-rs/blob/1f0b4d0965a85400c1effc6e9b4c7ebbb6795978/crates/core/src/table/mod.rs
// SPDX-FileAttributionText: License: https://github.com/delta-io/delta-rs/blob/5575ad16bf641420404611d65f4ad7626e9acb16/LICENSE.txt
// SPDX-FileCopyrightText: Copyright (2020) QP Hou and a number of other contributors.
// SPDX-FileCopyrightText: Portions Copyright (2025) LakeSail, Inc.
// SPDX-FileContributor: Modified by LakeSail, Inc. in 2025

use std::collections::{BTreeMap, HashMap};
use std::fmt;
use std::sync::Arc;

use chrono::{DateTime, NaiveDateTime, TimeZone, Utc};
use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use datafusion::catalog::Session;
use datafusion::datasource::listing::ListingTableUrl;
use datafusion_common::{DataFusionError, Result};
use object_store::ObjectStore;
use sail_catalog::lakehouse::DeltaRatifiedCommitResponse;
use sail_catalog::manager::CatalogManager;
use sail_common_datafusion::catalog::delta::{
    DeltaCatalogManaged, DeltaCatalogState, is_unity_table_id_key,
};
use sail_common_datafusion::catalog::{
    CommitAuthority, LakehouseExecutionContext, LakehouseOperation, TableColumnStatus,
    canonical_storage_scheme, identity_partition_fields,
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

use crate::delta_log::{LogStoreRef, StorageConfig, default_logstore, resolve_version_timestamp};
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

    /// Updates the DeltaTable to the latest version by incrementally applying newer versions.
    /// It assumes that the table is already updated to the current version `self.version`.
    pub async fn update_incremental(
        &mut self,
        max_version: Option<i64>,
    ) -> Result<(), DeltaTableError> {
        match self.state.as_mut() {
            Some(state) => {
                Arc::make_mut(state)
                    .update_with_catalog_managed_commits(
                        self.log_store.as_ref(),
                        max_version,
                        self.config.catalog_managed_commits.as_ref(),
                    )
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
    lakehouse_table: Option<LakehouseExecutionContext>,
    pins: Option<&LakeSnapshotPins>,
) -> Result<Arc<dyn datafusion::logical_expr::TableSource>> {
    let read_options = options.clone();
    let (snapshot, log_store, scan_config) = load_delta_read_state(
        ctx,
        table_url,
        schema,
        options,
        false,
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
    Ok(Arc::new(DeltaTableSource::try_new(
        snapshot,
        log_store,
        scan_config,
    )?))
}

/// Infers the Delta logical schema for planning without constructing a logical read source.
pub async fn infer_delta_logical_schema(
    ctx: &dyn Session,
    table_url: Url,
    schema: Option<Schema>,
    options: DeltaReadOptions,
    lakehouse_table: Option<LakehouseExecutionContext>,
    pins: Option<&LakeSnapshotPins>,
) -> Result<SchemaRef> {
    let metadata =
        infer_delta_logical_metadata(ctx, table_url, schema, options, lakehouse_table, pins)
            .await?;
    Ok(metadata.schema)
}

/// Infers the Delta logical schema, partitioning, and table configuration for planning.
pub async fn infer_delta_logical_metadata(
    ctx: &dyn Session,
    table_url: Url,
    schema: Option<Schema>,
    options: DeltaReadOptions,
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
    let properties = snapshot
        .metadata()
        .configuration()
        .iter()
        .map(|(key, value)| (key.clone(), value.clone()))
        .collect();
    Ok(LakeSourceMetadata {
        schema,
        properties,
        partition_by: Some(identity_partition_fields(
            snapshot.metadata().partition_columns(),
        )),
    })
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
        lakehouse_table,
        DeltaPinAccess::None,
    )
    .await?;
    let mut properties = snapshot.metadata().configuration().clone();
    properties.remove("path");
    let protocol = snapshot.protocol();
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
    Ok(properties.into_iter().collect())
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
        None => match load_table_snapshot(log_store, config, version, false).await {
            Ok(table) => Ok(Some(table)),
            Err(DeltaTableError::MissingDeltaLog | DeltaTableError::FileNotFound(_)) => Ok(None),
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

async fn load_table_snapshot(
    log_store: LogStoreRef,
    config: DeltaSnapshotConfig,
    version: Option<i64>,
    authoritative: bool,
) -> DeltaResult<DeltaTable> {
    if authoritative {
        let snapshot =
            DeltaSnapshot::try_new_authoritative(log_store.as_ref(), config.clone(), version)
                .await?;
        let mut table = DeltaTable::new(log_store, config);
        table.state = Some(Arc::new(snapshot));
        Ok(table)
    } else {
        let mut table = DeltaTable::new(log_store, config);
        table.update_incremental(version).await?;
        Ok(table)
    }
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
        None => load_table_snapshot(log_store, config, version, authoritative).await,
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
    match load_table_snapshot(
        log_store.clone(),
        detect_config,
        detect_version,
        authoritative,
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
                let table = load_table_snapshot(log_store, config, version, authoritative)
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
    match load_table_snapshot(
        log_store.clone(),
        snapshot_config.clone(),
        version,
        authoritative,
    )
    .await
    {
        Ok(table) => Ok(Some(table)),
        Err(DeltaTableError::MissingDeltaLog | DeltaTableError::FileNotFound(_)) => {
            if state.registered_before_log
                && bootstrap_catalog_managed_delta_table(ctx, lakehouse_table, log_store.clone())
                    .await?
            {
                let table = load_table_snapshot(log_store, snapshot_config, version, authoritative)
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
    location: String,
    query: Option<String>,
    fragment: Option<String>,
    catalog_managed: bool,
}

impl DeltaPinKey {
    pub(crate) fn new(table_url: &Url, catalog_managed: bool) -> Self {
        let location = if !table_url.cannot_be_a_base() {
            let scheme = canonical_storage_scheme(table_url.scheme());
            let authority = table_url.authority();
            let path = table_url.path().trim_end_matches('/');
            format!("{scheme}://{authority}{path}")
        } else {
            table_url.as_str().trim_end_matches('/').to_string()
        };
        Self {
            location,
            query: table_url.query().map(str::to_owned),
            fragment: table_url.fragment().map(str::to_owned),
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
    fn read_only(pins: Option<&'a LakeSnapshotPins>) -> Self {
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
        Some(pinned) if pinned.load_config().require_files || !require_files => pinned,
        Some(pinned) => {
            // The read loads the files of the version that the statement read, reusing the
            // pinned snapshot's catalog-managed commits without asking the catalog again.
            table_config.catalog_managed_commits =
                pinned.load_config().catalog_managed_commits.clone();
            let snapshot = match reload_pinned_snapshot(&log_store, table_config, &pinned).await {
                PinnedSnapshotReload::Matched(snapshot) => snapshot,
                PinnedSnapshotReload::Mismatched => {
                    return Err(pinned_version_unavailable_error(
                        &table_url,
                        pinned.version(),
                        None,
                    ));
                }
                PinnedSnapshotReload::Unavailable(err) => {
                    return Err(pinned_version_unavailable_error(
                        &table_url,
                        pinned.version(),
                        Some(&err),
                    ));
                }
            };
            if pin_access.insert_on_miss()
                && let (Some(pins), Some(pin_key)) = (pins, pin_key)
            {
                pins.insert(pin_key, Arc::clone(&snapshot))?;
            }
            snapshot
        }
        None => {
            // Any snapshot inserted into `LakeSnapshotPins` must be loaded authoritatively
            // from the Delta log (never via `.crc` checksum fast paths) so subsequent
            // `reload_pinned_snapshot` calls always compare authoritative metadata/protocol.
            let will_pin = pin_access.insert_on_miss() && pins.is_some();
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
            let mut deltalake_table = open_catalog_table_inner(
                &ctx,
                lakehouse_table.as_ref(),
                log_store.clone(),
                initial_config,
                options.version_as_of,
                will_pin,
            )
            .await
            .map_err(open_table_error)?;

            // The table is loaded at the version of the timestamp of the read, which is found
            // from the latest snapshot.
            if let Some(timestamp) = timestamp_as_of {
                load_table_as_of_timestamp(&mut deltalake_table, timestamp, original_require_files)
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
        file_column_name: None,
        row_index_column_name: None,
        hash_partition_files: false,
        wrap_partition_values: false,
        enable_parquet_pushdown: true,
        schema: match schema {
            Some(ref s) if s.fields().is_empty() => None,
            Some(s) if reads_catalog_table => {
                let refreshed = refresh_catalog_delta_schema(s, snapshot.schema());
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
    };

    Ok((snapshot, log_store, scan_config))
}

fn refresh_catalog_delta_schema(catalog_schema: Schema, snapshot_schema: &Schema) -> Schema {
    let mut fields = catalog_schema.fields().iter().cloned().collect::<Vec<_>>();
    for snapshot_field in snapshot_schema.fields() {
        if let Some(index) = fields
            .iter()
            .position(|field| field.name().eq_ignore_ascii_case(snapshot_field.name()))
        {
            fields[index] = Arc::new(refresh_catalog_delta_field(
                fields[index].as_ref(),
                snapshot_field.as_ref(),
            ));
        } else {
            fields.push(snapshot_field.clone());
        }
    }
    Schema::new_with_metadata(fields, catalog_schema.metadata().clone())
}

fn refresh_catalog_delta_field(catalog_field: &Field, snapshot_field: &Field) -> Field {
    let data_type = match (catalog_field.data_type(), snapshot_field.data_type()) {
        (DataType::Struct(catalog_fields), DataType::Struct(snapshot_fields)) => {
            let mut fields = catalog_fields.iter().cloned().collect::<Vec<_>>();
            for snapshot_child in snapshot_fields {
                if let Some(index) = fields.iter().position(|catalog_child| {
                    catalog_child
                        .name()
                        .eq_ignore_ascii_case(snapshot_child.name())
                }) {
                    fields[index] = Arc::new(refresh_catalog_delta_field(
                        fields[index].as_ref(),
                        snapshot_child.as_ref(),
                    ));
                } else {
                    fields.push(snapshot_child.clone());
                }
            }
            DataType::Struct(fields.into())
        }
        (DataType::List(catalog_child), DataType::List(snapshot_child)) => DataType::List(
            Arc::new(refresh_catalog_delta_field(catalog_child, snapshot_child)),
        ),
        (DataType::LargeList(catalog_child), DataType::LargeList(snapshot_child)) => {
            DataType::LargeList(Arc::new(refresh_catalog_delta_field(
                catalog_child,
                snapshot_child,
            )))
        }
        (
            DataType::FixedSizeList(catalog_child, catalog_size),
            DataType::FixedSizeList(snapshot_child, _),
        ) => DataType::FixedSizeList(
            Arc::new(refresh_catalog_delta_field(catalog_child, snapshot_child)),
            *catalog_size,
        ),
        (DataType::Map(catalog_entries, sorted), DataType::Map(snapshot_entries, _)) => {
            DataType::Map(
                Arc::new(refresh_catalog_delta_map_entries(
                    catalog_entries,
                    snapshot_entries,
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
fn refresh_catalog_delta_map_entries(catalog_entries: &Field, snapshot_entries: &Field) -> Field {
    match (catalog_entries.data_type(), snapshot_entries.data_type()) {
        (DataType::Struct(catalog_fields), DataType::Struct(snapshot_fields))
            if catalog_fields.len() == 2 && snapshot_fields.len() == 2 =>
        {
            let fields = catalog_fields
                .iter()
                .zip(snapshot_fields.iter())
                .map(|(catalog_child, snapshot_child)| {
                    Arc::new(
                        refresh_catalog_delta_field(catalog_child, snapshot_child)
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
) -> Result<()> {
    let datetime = parse_timestamp_as_of(timestamp)?;
    let target_version = find_version_for_timestamp(table, datetime)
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
    table.load_version(target_version).await?;
    Ok(())
}

/// Finds the latest version of the table that was committed at or before a given timestamp.
async fn find_version_for_timestamp(
    table: &mut DeltaTable,
    datetime: DateTime<Utc>,
) -> DeltaResult<i64> {
    let log_store = table.log_store();
    let latest_version = match table
        .config
        .catalog_managed_commits
        .as_ref()
        .and_then(|commits| commits.latest_replay_version())
    {
        Some(version) => version,
        None => log_store.get_latest_version(0).await?,
    };
    if table.version() != Some(latest_version) {
        table.load_version(latest_version).await?;
    }
    let snapshot = table.snapshot()?;
    let (mut min_version, mut max_version) =
        if let Some((enablement_version, enablement_timestamp)) =
            snapshot.in_commit_timestamp_enablement()
        {
            if datetime.timestamp_millis() >= enablement_timestamp {
                (enablement_version, latest_version)
            } else if enablement_version == 0 {
                return Err(DeltaError::MissingVersion);
            } else {
                (0, enablement_version - 1)
            }
        } else {
            (0, latest_version)
        };

    let target_ts = datetime.timestamp_millis();
    let mut target_version = -1;

    // Binary search to find the correct version
    while min_version <= max_version {
        let pivot = min_version + (max_version - min_version) / 2;
        let pivot_ts = table.get_version_timestamp(pivot).await?;

        if pivot_ts <= target_ts {
            // This version is a potential candidate, try to find a newer one
            target_version = pivot;
            min_version = pivot + 1;
        } else {
            // This version is too new, search in older versions
            max_version = pivot - 1;
        }
    }

    if target_version == -1 {
        // If no version was found, it means the provided timestamp is before the first commit.
        Err(DeltaError::MissingVersion)
    } else {
        Ok(target_version)
    }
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
    use object_store::memory::InMemory;
    use object_store::path::Path as ObjectPath;
    use object_store::{ObjectStore, ObjectStoreExt};
    use url::Url;
    use uuid::Uuid;

    use super::{
        DeltaPinKey, DeltaTable, effective_catalog_commit_end_version, refresh_catalog_delta_schema,
    };
    use crate::delta_log::{LogSegmentResolver, StorageConfig, default_logstore};
    use crate::schema::attach_column_mapping_metadata;
    use crate::snapshot::{
        CatalogManagedCommitFile, CatalogManagedCommitSet, DeltaSnapshot, DeltaSnapshotConfig,
    };
    use crate::spec::{
        Action, Add, DataType as DeltaDataType, DeltaError, Metadata, Protocol, StructField,
        StructType, TableFeature, VersionChecksum, checksum_path, commit_path,
    };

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

        let refreshed = refresh_catalog_delta_schema(catalog_schema, &snapshot_schema);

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

            assert_eq!(refresh_catalog_delta_schema(catalog, &snapshot), expected);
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

        let refreshed = refresh_catalog_delta_schema(catalog_schema, &snapshot_schema);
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

        let refreshed = refresh_catalog_delta_schema(catalog_schema, &snapshot_schema);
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

        let refreshed = refresh_catalog_delta_schema(catalog_schema, &snapshot_schema);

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

        let refreshed = refresh_catalog_delta_schema(catalog_schema, &snapshot_schema);

        assert_eq!(
            refreshed.field(0).data_type(),
            &map_type("key_value", "key", "value", catalog_timestamp)
        );
    }

    #[test]
    fn effective_catalog_commit_end_version_caps_requested_version() {
        assert_eq!(effective_catalog_commit_end_version(10, None), Some(10));
        assert_eq!(effective_catalog_commit_end_version(10, Some(7)), Some(7));
        assert_eq!(effective_catalog_commit_end_version(3, Some(7)), Some(3));
        assert_eq!(effective_catalog_commit_end_version(0, None), None);
        assert_eq!(effective_catalog_commit_end_version(-1, None), None);
    }

    #[test]
    fn delta_pin_key_canonicalizes_scheme_aliases_and_preserves_distinct_parts()
    -> Result<(), url::ParseError> {
        let key = |raw: &str, catalog_managed: bool| -> Result<DeltaPinKey, url::ParseError> {
            Ok(DeltaPinKey::new(&Url::parse(raw)?, catalog_managed))
        };

        // Scheme aliases and trailing slashes map to identical keys across cloud providers.
        let equivalent_groups = [
            vec![
                "s3://bucket/table",
                "s3a://bucket/table",
                "s3n://bucket/table",
                "S3A://bucket/table/",
                "s3n://bucket/table///",
            ],
            vec!["s3://bucket", "s3a://bucket/", "s3n://bucket///"],
            vec![
                "abfs://container@account.dfs.core.windows.net/table",
                "abfss://container@account.dfs.core.windows.net/table",
                "abfss://container@account.dfs.core.windows.net/table/",
            ],
            vec![
                "wasb://container@account.blob.core.windows.net/table",
                "wasbs://container@account.blob.core.windows.net/table",
                "wasbs://container@account.blob.core.windows.net/table/",
            ],
            vec![
                "gs://bucket/table",
                "gcs://bucket/table",
                "gcs://bucket/table/",
            ],
            vec!["file:///tmp/delta/table", "file:///tmp/delta/table/"],
            vec!["s3://bucket/table?v=1", "s3a://bucket/table/?v=1"],
            vec!["s3://bucket/table#frag", "s3a://bucket/table/#frag"],
        ];
        for group in equivalent_groups {
            let mut pins = HashMap::new();
            let canonical = key(group[0], false)?;
            pins.insert(canonical.clone(), "pinned");
            for alias in &group[1..] {
                let alias_key = key(alias, false)?;
                assert_eq!(alias_key, canonical, "expected {alias} == {}", group[0]);
                assert_eq!(
                    pins.get(&alias_key),
                    Some(&"pinned"),
                    "expected HashMap hit for {alias} against {}",
                    group[0]
                );
            }
        }

        // Distinct buckets/authorities (including authority case), paths, queries, fragments,
        // storage families, and catalog-managed mode must produce distinct keys.
        let base = key("s3://MyBucket/dir/table", false)?;
        assert_ne!(base, key("s3://mybucket/dir/table", false)?);
        assert_ne!(base, key("s3a://mybucket/dir/table", false)?);
        assert_ne!(base, key("s3://OtherBucket/dir/table", false)?);
        assert_ne!(base, key("s3://MyBucket/dir/other", false)?);
        assert_ne!(base, key("s3://MyBucket/dir/table/sub", false)?);
        assert_ne!(base, key("gs://MyBucket/dir/table", false)?);
        assert_ne!(base, key("s3://MyBucket/dir/table?v=1", false)?);
        assert_ne!(base, key("s3://MyBucket/dir/table?", false)?);
        assert_ne!(
            key("s3://MyBucket/dir/table?v=1", false)?,
            key("s3://MyBucket/dir/table?v=2", false)?
        );
        assert_ne!(base, key("s3://MyBucket/dir/table#a", false)?);
        assert_ne!(base, key("s3://MyBucket/dir/table#", false)?);
        assert_ne!(
            key("s3://MyBucket/dir/table#a", false)?,
            key("s3://MyBucket/dir/table#b", false)?
        );
        assert_ne!(base, key("s3://MyBucket/dir/table", true)?);
        assert_ne!(
            key("abfs://Container@Account.dfs.core.windows.net/table", false)?,
            key(
                "abfss://container@account.dfs.core.windows.net/table",
                false
            )?
        );
        assert_ne!(
            key("abfs://c@account.dfs.core.windows.net/table", false)?,
            key("wasb://c@account.dfs.core.windows.net/table", false)?
        );
        assert_ne!(
            key("gs://MyBucket/table", false)?,
            key("gcs://mybucket/table", false)?
        );

        Ok(())
    }

    #[tokio::test]
    async fn update_incremental_advances_catalog_managed_table_from_clamped_version()
    -> Result<(), Box<dyn std::error::Error>> {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let log_store = default_logstore(
            store.clone(),
            store.clone(),
            &Url::parse("memory:///")?,
            &StorageConfig,
        );

        let protocol = Protocol::new(
            3,
            7,
            Some(vec![TableFeature::CatalogManaged]),
            Some(vec![TableFeature::CatalogManaged]),
        );
        let schema = StructType::try_new([StructField::not_null("id", DeltaDataType::LONG)])?;
        let meta_v0 = Metadata::try_new(
            None,
            Some("v0".to_string()),
            schema,
            Vec::new(),
            0,
            HashMap::new(),
        )?;
        let meta_v1 = meta_v0.clone().with_description(Some("v1".to_string()));
        let meta_v2 = meta_v0.clone().with_description(Some("v2".to_string()));

        let v0_bytes = format!(
            "{}\n{}\n",
            serde_json::to_string(&Action::Protocol(protocol))?,
            serde_json::to_string(&Action::Metadata(meta_v0))?,
        );
        let v1_name = "00000000000000000001.11111111-1111-1111-1111-111111111111.json";
        let v1_bytes = format!(
            "{}\n{}\n",
            serde_json::to_string(&Action::Metadata(meta_v1))?,
            serde_json::to_string(&Action::Add(Add {
                path: "part-1.parquet".to_string(),
                size: 100,
                modification_time: 1,
                data_change: true,
                ..Default::default()
            }))?,
        );
        let v2_name = "00000000000000000002.22222222-2222-2222-2222-222222222222.json";
        let v2_bytes = format!(
            "{}\n{}\n",
            serde_json::to_string(&Action::Metadata(meta_v2))?,
            serde_json::to_string(&Action::Add(Add {
                path: "part-2.parquet".to_string(),
                size: 200,
                modification_time: 2,
                data_change: true,
                ..Default::default()
            }))?,
        );

        store
            .put(
                &ObjectPath::from("_delta_log/00000000000000000000.json"),
                v0_bytes.into(),
            )
            .await?;
        store
            .put(
                &ObjectPath::from(format!("_delta_log/_staged_commits/{v1_name}")),
                v1_bytes.into(),
            )
            .await?;
        store
            .put(
                &ObjectPath::from(format!("_delta_log/_staged_commits/{v2_name}")),
                v2_bytes.into(),
            )
            .await?;

        let commits = CatalogManagedCommitSet {
            latest_table_version: 2,
            commits: vec![
                CatalogManagedCommitFile {
                    version: 1,
                    file_name: v1_name.to_string(),
                    file_size: 0,
                    file_modification_timestamp: 1,
                    in_commit_timestamp: None,
                },
                CatalogManagedCommitFile {
                    version: 2,
                    file_name: v2_name.to_string(),
                    file_size: 0,
                    file_modification_timestamp: 2,
                    in_commit_timestamp: None,
                },
            ],
        };

        for require_files in [true, false] {
            let config = DeltaSnapshotConfig {
                require_files,
                catalog_managed_commits: Some(commits.clone()),
                ..Default::default()
            };
            let mut table = DeltaTable::new(log_store.clone(), config);

            table.load_version(0).await?;
            let snap0 = table.snapshot()?;
            assert_eq!(snap0.version(), 0);
            assert_eq!(snap0.metadata().description(), Some("v0"));
            let commits0 = snap0
                .load_config()
                .catalog_managed_commits
                .as_ref()
                .ok_or("missing catalog commits at v0")?;
            assert_eq!(commits0.latest_table_version, 0);
            assert!(commits0.commits.is_empty());

            // Advance from clamped v0 to v1 via update_incremental(Some(1)).
            table.load_version(1).await?;
            let snap1 = table.snapshot()?;
            assert_eq!(snap1.version(), 1);
            assert_eq!(snap1.metadata().description(), Some("v1"));
            assert_eq!(snap1.adds().len(), usize::from(require_files));
            let commits1 = snap1
                .load_config()
                .catalog_managed_commits
                .as_ref()
                .ok_or("missing catalog commits at v1")?;
            assert_eq!(commits1.latest_table_version, 1);
            assert_eq!(commits1.commits.len(), 1);
            assert_eq!(commits1.commits[0].version, 1);

            // Failed downward update_incremental leaves snapshot intact and clamped to v1.
            assert!(table.update_incremental(Some(0)).await.is_err());
            let snap1_after_err = table.snapshot()?;
            assert_eq!(snap1_after_err.version(), 1);
            let commits1_after_err = snap1_after_err
                .load_config()
                .catalog_managed_commits
                .as_ref()
                .ok_or("missing catalog commits after failed downgrade")?;
            assert_eq!(commits1_after_err.latest_table_version, 1);
            assert_eq!(commits1_after_err.commits.len(), 1);

            // Advance from clamped v1 to latest (v2) via update_incremental(None).
            table.update_incremental(None).await?;
            let snap2 = table.snapshot()?;
            assert_eq!(snap2.version(), 2);
            assert_eq!(snap2.metadata().description(), Some("v2"));
            assert_eq!(snap2.adds().len(), if require_files { 2 } else { 0 });
            let commits2 = snap2
                .load_config()
                .catalog_managed_commits
                .as_ref()
                .ok_or("missing catalog commits at v2")?;
            assert_eq!(commits2.latest_table_version, 2);
            assert_eq!(commits2.commits.len(), 2);
        }

        Ok(())
    }

    #[tokio::test]
    async fn catalog_managed_load_rejects_unratified_version_even_with_orphan_crc_or_checkpoint()
    -> Result<(), Box<dyn std::error::Error>> {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let log_store = default_logstore(
            store.clone(),
            store.clone(),
            &Url::parse("memory:///")?,
            &StorageConfig,
        );

        let protocol = Protocol::new(
            3,
            7,
            Some(vec![TableFeature::CatalogManaged]),
            Some(vec![TableFeature::CatalogManaged]),
        );
        let schema = StructType::try_new([StructField::not_null("id", DeltaDataType::LONG)])?;
        let meta_v0 = Metadata::try_new(
            None,
            Some("v0".to_string()),
            schema,
            Vec::new(),
            0,
            HashMap::new(),
        )?;
        let meta_v1 = meta_v0.clone().with_description(Some("v1".to_string()));
        let meta_v2 = meta_v0.clone().with_description(Some("v2".to_string()));

        let v0_bytes = format!(
            "{}\n{}\n",
            serde_json::to_string(&Action::Protocol(protocol.clone()))?,
            serde_json::to_string(&Action::Metadata(meta_v0))?,
        );
        let v1_bytes = format!("{}\n", serde_json::to_string(&Action::Metadata(meta_v1))?);
        let v2_bytes = format!(
            "{}\n",
            serde_json::to_string(&Action::Metadata(meta_v2.clone()))?
        );

        store.put(&commit_path(0), v0_bytes.into()).await?;
        store.put(&commit_path(1), v1_bytes.into()).await?;

        let commits = CatalogManagedCommitSet {
            latest_table_version: 1,
            commits: Vec::new(),
        };

        // Case 1: orphan 00002.crc exists on disk past latest_table_version = 1.
        let orphan_crc = VersionChecksum {
            txn_id: None,
            table_size_bytes: 0,
            num_files: 0,
            num_metadata: 1,
            num_protocol: 1,
            in_commit_timestamp_opt: None,
            set_transactions: None,
            domain_metadata: None,
            metadata: meta_v2,
            protocol,
            file_size_histogram: None,
            all_files: None,
        };
        store
            .put(&checksum_path(2), serde_json::to_vec(&orphan_crc)?.into())
            .await?;

        async fn assert_unratified_v2_rejected(
            log_store: &crate::delta_log::LogStoreRef,
            commits: &CatalogManagedCommitSet,
        ) -> Result<(), Box<dyn std::error::Error>> {
            for require_files in [false, true] {
                let config = DeltaSnapshotConfig {
                    require_files,
                    catalog_managed_commits: Some(commits.clone()),
                    ..Default::default()
                };

                let mut table = DeltaTable::new(log_store.clone(), config.clone());
                table.load_version(1).await?;
                assert_eq!(table.snapshot()?.version(), 1);
                assert_eq!(table.snapshot()?.metadata().description(), Some("v1"));
                assert!(matches!(
                    table.load_version(2).await,
                    Err(DeltaError::MissingVersion)
                ));

                let mut fresh_table = DeltaTable::new(log_store.clone(), config.clone());
                assert!(matches!(
                    fresh_table.load_version(2).await,
                    Err(DeltaError::MissingVersion)
                ));
                assert!(matches!(
                    DeltaSnapshot::try_new(log_store.as_ref(), config, Some(2), None).await,
                    Err(DeltaError::MissingVersion)
                ));
            }
            let resolver = LogSegmentResolver::new(log_store.as_ref(), 2, None, Some(commits));
            assert!(matches!(
                resolver.resolve_for_header().await,
                Err(DeltaError::MissingVersion)
            ));
            assert!(matches!(
                resolver.resolve_for_full_state().await,
                Err(DeltaError::MissingVersion)
            ));
            Ok(())
        }

        assert_unratified_v2_rejected(&log_store, &commits).await?;

        // Case 2: replace orphan 00002.crc with a real orphan 00002.checkpoint.parquet (and _last_checkpoint).
        store.delete(&checksum_path(2)).await?;
        store.put(&commit_path(2), v2_bytes.into()).await?;
        crate::checkpoint::create_checkpoint_for(2, log_store.as_ref(), Uuid::new_v4()).await?;
        store.delete(&commit_path(2)).await?;

        assert_unratified_v2_rejected(&log_store, &commits).await?;

        Ok(())
    }
}
