// SPDX-License-Identifier: Apache-2.0

mod cache;
mod namespace;
mod options;
mod runtime;

pub use cache::*;
use datafusion::arrow::datatypes::SchemaRef;
pub use namespace::*;
pub use options::*;
pub use runtime::*;
use sail_common_datafusion::catalog::delta::{DeltaCatalogCommit, DeltaCatalogMetadataSync};
use sail_common_datafusion::catalog::{DatabaseStatus, TableStatus, TableStorageCredentials};

use crate::error::{CatalogError, CatalogResult};
use crate::lakehouse::{
    BeginTableAccessRequest, DeltaCommitOutcome, DeltaInPlaceReplacePlan,
    DeltaInPlaceReplaceRequest, DeltaRatifiedCommitRequest, DeltaRatifiedCommitResponse,
    LakehouseCapability, LakehouseCommitOutcome, LakehouseCommitRequest, LakehouseCreatePlan,
    LakehouseCreateRequest, LakehouseResolvedTable, LakehouseScanPlanningRequest,
    LakehouseScanPlanningResponse, PublishIcebergTableRequest, RegisterStagedDeltaTableRequest,
    ResolveLakehouseTableRequest, StagedTableReplacement, TableAccessSession,
    TableStorageCredentialsRequest, TableStorageCredentialsUpdate,
    plan_lakehouse_create_from_requirement, resolve_lakehouse_table_status,
};

/// Storage publication performed only after the catalog has reserved and prevalidated the
/// replacement. An uncertain result must use `CatalogError::CommitStateUnknown`.
///
/// Returning `Ok(Some(metadata))` updates catalog definition metadata from the finalized
/// storage commit while the catalog lock or reservation is still held.
pub type TablePublication = std::pin::Pin<
    Box<
        dyn std::future::Future<
                Output = CatalogResult<
                    Option<sail_common_datafusion::catalog::TableReplacementMetadata>,
                >,
            > + Send
            + 'static,
    >,
>;

/// The current snapshot reported by the catalog that registered the table.
pub struct RegisteredIcebergSnapshot {
    pub id: i64,
    pub summary: std::collections::HashMap<String, String>,
}

/// Metadata reported by the catalog when an Iceberg table is unregistered.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UnregisteredIcebergTable {
    pub metadata_location: String,
    pub current_snapshot_id: Option<i64>,
}

/// Names from a catalog that can enumerate both kinds without loading their definitions.
#[derive(Default)]
pub struct TableAndViewNames {
    pub tables: Vec<String>,
    pub views: Vec<String>,
}

/// A trait that defines the interface for a catalog.
/// A catalog contains *databases*, where each database has a multi-level name
/// that represents a *namespace*.
/// A database contains *objects* such as *tables* and *views*.
#[async_trait::async_trait]
pub trait CatalogProvider: Send + Sync {
    /// The name of the catalog in the session.
    /// Note that the same catalog can be registered under different names
    /// in different sessions.
    fn get_name(&self) -> &str;

    /// The namespace used for unqualified objects when this is not the current catalog.
    fn default_namespace(&self) -> Namespace {
        Namespace {
            head: "default".into(),
            tail: vec![],
        }
    }

    /// Returns the canonical namespace for `database` within this catalog.
    ///
    /// Providers that resolve multiple namespace forms to the same underlying database
    /// (for example, Unity Catalog expanding a 1-segment `[schema]` to
    /// `[default_catalog, schema]`) override this so session-scoped caches such as
    /// vended storage credentials treat all aliases as one canonical owner.
    fn canonical_namespace(&self, database: &Namespace) -> Namespace {
        database.clone()
    }

    /// Whether each session has its own catalog of this name, with its own tables, as
    /// for a catalog that keeps its tables in the memory of the session. A catalog of
    /// the same name in another session is otherwise the same catalog.
    fn is_session_local(&self) -> bool {
        false
    }

    /// Check whether any table or active reservation already uses this location.
    /// A local directory may also match via a normalized or symlinked path.
    /// Returns `Ok(None)` when the location is already taken (so the caller
    /// should allocate a distinct location), or `Ok(Some(reservation))` when
    /// available; when `reserve` is true, the returned handle owns the
    /// reservation until publication or drop.
    async fn reserve_managed_table_location(
        &self,
        _database: &Namespace,
        _table: &str,
        _location: &str,
        _local_dir: Option<&std::path::Path>,
        _reserve: bool,
    ) -> CatalogResult<Option<sail_common_datafusion::catalog::ManagedLocationReservation>> {
        Ok(Some(
            sail_common_datafusion::catalog::ManagedLocationReservation::noop(),
        ))
    }

    /// Whether database and table identifiers in this catalog are matched ASCII
    /// case-insensitively (for example, Unity Catalog folds object names to lowercase).
    /// Case-sensitive catalogs (such as Iceberg REST) return `false`.
    fn case_insensitive_identifiers(&self) -> bool {
        false
    }

    /// Whether vended storage credentials are enabled for this catalog.
    /// Defaults to `false` so ambient environment credentials are used unless explicitly enabled.
    fn vended_credentials_enabled(&self) -> bool {
        false
    }

    /// Creates a new database in the catalog.
    async fn create_database(
        &self,
        database: &Namespace,
        options: CreateDatabaseOptions,
    ) -> CatalogResult<DatabaseStatus>;

    /// Gets the status of a database in the catalog.
    async fn get_database(&self, database: &Namespace) -> CatalogResult<DatabaseStatus>;

    /// Lists all databases in the catalog.
    /// If `prefix` is provided, only databases whose namespace starts with the prefix
    /// are returned.
    async fn list_databases(
        &self,
        prefix: Option<&Namespace>,
    ) -> CatalogResult<Vec<DatabaseStatus>>;

    /// Optionally finds all databases matching `target` ASCII case-insensitively across all
    /// namespace depths in a single pass.
    ///
    /// Returns `Ok(None)` by default so `CatalogManager` walks namespace segments via
    /// [`Self::list_databases`]. Providers that allow multi-level namespaces without materialized
    /// parent namespaces (such as `MemoryCatalogProvider`) override this so case-insensitive
    /// lookups still find those namespaces.
    async fn find_databases_for_case_insensitive_lookup(
        &self,
        _target: &Namespace,
    ) -> CatalogResult<Option<Vec<DatabaseStatus>>> {
        Ok(None)
    }

    /// Optionally finds distinct ancestor namespace prefixes matching `prefix` ASCII
    /// case-insensitively across existing descendant databases.
    ///
    /// Returns `Ok(None)` by default. Providers that allow multi-level namespaces without
    /// materialized parent namespaces (such as `MemoryCatalogProvider`) override this so
    /// `SHOW DATABASES IN <PARENT>` and child namespace creation resolve unmaterialized
    /// parent prefixes case-insensitively.
    async fn find_database_prefixes_for_case_insensitive_lookup(
        &self,
        _prefix: &Namespace,
    ) -> CatalogResult<Option<Vec<Namespace>>> {
        Ok(None)
    }

    /// Drops a database in the catalog.
    async fn drop_database(
        &self,
        database: &Namespace,
        options: DropDatabaseOptions,
    ) -> CatalogResult<()>;

    /// Alters a database (namespace) in the catalog.
    async fn alter_database(
        &self,
        _database: &Namespace,
        _options: AlterDatabaseOptions,
    ) -> CatalogResult<()> {
        Err(CatalogError::NotSupported(format!(
            "ALTER DATABASE for catalog {}",
            self.get_name()
        )))
    }

    /// Creates a table in the catalog.
    async fn create_table(
        &self,
        database: &Namespace,
        table: &str,
        options: CreateTableOptions,
    ) -> CatalogResult<TableStatus>;

    /// Creates a table in the catalog and returns any initial storage credentials
    /// vended by the create response.
    async fn create_table_with_credentials(
        &self,
        database: &Namespace,
        table: &str,
        options: CreateTableOptions,
    ) -> CatalogResult<(TableStatus, TableStorageCredentialsUpdate)> {
        self.create_table(database, table, options)
            .await
            .map(|status| (status, TableStorageCredentialsUpdate::NotLoaded))
    }

    /// Publishes an Iceberg metadata pointer together with display metadata derived from
    /// committed Iceberg table metadata.
    async fn publish_iceberg_table(
        &self,
        database: &Namespace,
        table: &str,
        request: PublishIcebergTableRequest,
    ) -> CatalogResult<()> {
        let _ = (database, table, request);
        Err(CatalogError::UnsupportedCapability(
            "Iceberg table publication".to_string(),
        ))
    }

    /// Pre-flight check for [`Self::register_iceberg_table`] so callers can fail fast
    /// before issuing speculative case-insensitive lookup requests.
    async fn check_register_iceberg_table_supported(&self) -> CatalogResult<()> {
        Err(CatalogError::UnsupportedCapability(
            "server-side Iceberg table registration".into(),
        ))
    }

    /// Register a metadata file on the catalog server and return its current snapshot summary.
    async fn register_iceberg_table(
        &self,
        _database: &Namespace,
        _table: &str,
        _metadata_file: &str,
    ) -> CatalogResult<Option<RegisteredIcebergSnapshot>> {
        Err(CatalogError::UnsupportedCapability(
            "server-side Iceberg table registration".into(),
        ))
    }

    /// Unregister an Iceberg table from the catalog without deleting underlying data or metadata files.
    async fn unregister_iceberg_table(
        &self,
        _database: &Namespace,
        _table: &str,
    ) -> CatalogResult<UnregisteredIcebergTable> {
        Err(CatalogError::UnsupportedCapability(
            "server-side Iceberg table unregistration".into(),
        ))
    }

    /// Registers a catalog-staged Delta table after version 0 has been committed at its
    /// staging location.
    async fn register_staged_delta_table(
        &self,
        database: &Namespace,
        table: &str,
        request: RegisterStagedDeltaTableRequest,
    ) -> CatalogResult<TableStatus> {
        let _ = (database, table, request);
        Err(CatalogError::NotSupported(
            "staged Delta table registration".to_string(),
        ))
    }

    /// Validates and prepares an in-place Delta table replacement that keeps the existing
    /// catalog entry and storage location.
    ///
    /// Returns `Ok(None)` when this catalog does not support in-place Delta replacement
    /// or when the target table does not yet exist for `CREATE OR REPLACE`.
    async fn prepare_delta_in_place_replace(
        &self,
        database: &Namespace,
        table: &str,
        request: DeltaInPlaceReplaceRequest,
    ) -> CatalogResult<Option<DeltaInPlaceReplacePlan>> {
        let _ = (database, table, request);
        Ok(None)
    }

    /// Stage a table replacement without changing visible catalog or storage state.
    ///
    /// Returns `Ok(None)` when this catalog does not support staged replacement.
    async fn stage_table_replacement(
        &self,
        database: &Namespace,
        table: &str,
        options: StageTableOptions,
    ) -> CatalogResult<Option<StagedTableReplacement>> {
        let _ = (database, table, options);
        Ok(None)
    }

    /// Reserve the staged identity, publish storage, and install prepared status without a
    /// second fallible catalog mutation. Finalization must outlive caller cancellation.
    async fn publish_table_replacement(
        &self,
        replacement: sail_common_datafusion::catalog::TableReplacement,
        publication: TablePublication,
    ) -> CatalogResult<()> {
        let _ = (replacement, publication);
        Err(CatalogError::UnsupportedCapability(
            "atomic Iceberg table replacement".to_string(),
        ))
    }

    /// Whether catalog `CREATE TABLE` needs the lake source to create storage metadata before
    /// registering the catalog object. Providers that can reject create options should do so here
    /// before storage metadata is materialized.
    // TODO: Remove this compatibility hook after LakehouseCreatePlan owns all
    // create/register paths.
    fn create_table_metadata_requirement(
        &self,
        options: &CreateTableOptions,
    ) -> CatalogResult<CreateTableMetadataRequirement> {
        let _ = options;
        Ok(CreateTableMetadataRequirement::None)
    }

    fn lakehouse_capabilities(&self) -> Vec<LakehouseCapability> {
        Vec::new()
    }

    /// Returns the table status together with its lakehouse resolution.
    /// Providers whose resolution needs more than the table status should load both
    /// from one catalog response.
    async fn get_lakehouse_table(
        &self,
        database: &Namespace,
        table: &str,
        request: ResolveLakehouseTableRequest,
    ) -> CatalogResult<(TableStatus, LakehouseResolvedTable)> {
        let status = self.get_table(database, table).await?;
        let resolved = self
            .resolve_lakehouse_table(database, table, &status, request)
            .await?;
        Ok((status, resolved))
    }

    /// Returns the lakehouse resolution of a table whose status the catalog returned.
    /// A provider asks the catalog here for what the table status does not tell.
    async fn resolve_lakehouse_table(
        &self,
        database: &Namespace,
        table: &str,
        status: &TableStatus,
        request: ResolveLakehouseTableRequest,
    ) -> CatalogResult<LakehouseResolvedTable> {
        let _ = (database, table);
        Ok(resolve_lakehouse_table_status(
            self.get_name(),
            request.catalog_table,
            status,
            request.operation,
            &self.lakehouse_capabilities(),
        ))
    }

    async fn plan_lakehouse_create(
        &self,
        database: &Namespace,
        table: &str,
        request: LakehouseCreateRequest,
    ) -> CatalogResult<LakehouseCreatePlan> {
        let _ = (database, table);
        let requirement = self.create_table_metadata_requirement(&request.options)?;
        Ok(plan_lakehouse_create_from_requirement(
            self.get_name(),
            request.catalog_table,
            &request.options,
            requirement,
            &self.lakehouse_capabilities(),
        ))
    }

    async fn begin_table_access(
        &self,
        database: &Namespace,
        table: &str,
        request: BeginTableAccessRequest,
    ) -> CatalogResult<TableAccessSession> {
        let _ = (database, table, request);
        Err(CatalogError::UnsupportedCapability(
            "table access sessions".to_string(),
        ))
    }

    /// Gets the temporary storage credentials that the catalog issues for the table.
    /// Returns nothing if the catalog does not issue storage credentials for the table,
    /// in which case the storage is accessed with the credentials of the environment.
    async fn get_table_storage_credentials(
        &self,
        database: &Namespace,
        table: &str,
        request: TableStorageCredentialsRequest,
    ) -> CatalogResult<Option<TableStorageCredentials>> {
        let _ = (database, table, request);
        Ok(None)
    }

    async fn plan_lakehouse_scan(
        &self,
        database: &Namespace,
        table: &str,
        request: LakehouseScanPlanningRequest,
    ) -> CatalogResult<LakehouseScanPlanningResponse> {
        let _ = (database, table, request);
        Err(CatalogError::UnsupportedCapability(
            "lakehouse scan planning".to_string(),
        ))
    }

    async fn commit_lakehouse_table(
        &self,
        database: &Namespace,
        table: &str,
        request: LakehouseCommitRequest,
    ) -> CatalogResult<LakehouseCommitOutcome> {
        let _ = (database, table, request);
        Err(CatalogError::UnsupportedCapability(
            "lakehouse table commits".to_string(),
        ))
    }

    /// Commits a staged commit of a catalog-managed Delta table to the catalog.
    async fn commit_delta_table(
        &self,
        database: &Namespace,
        table: &str,
        commit: DeltaCatalogCommit,
    ) -> CatalogResult<DeltaCommitOutcome> {
        let _ = (database, table, commit);
        Err(CatalogError::UnsupportedCapability(
            "Delta table commits".to_string(),
        ))
    }

    async fn get_delta_ratified_commits(
        &self,
        database: &Namespace,
        table: &str,
        request: DeltaRatifiedCommitRequest,
    ) -> CatalogResult<DeltaRatifiedCommitResponse> {
        let _ = (database, table, request);
        Err(CatalogError::UnsupportedCapability(
            "Delta ratified commits".to_string(),
        ))
    }

    /// Synchronizes post-commit Delta metadata for a non-catalog-managed (for example, external)
    /// Delta table after the Delta transaction log has been committed on storage.
    ///
    /// Returns `Ok(true)` when the provider handled synchronization (including when the catalog
    /// intentionally leaves the Delta transaction log as the sole metadata authority), or
    /// `Ok(false)` when callers should fall back to `alter_table` / `alter_table_with_schema`.
    async fn sync_delta_table_metadata(
        &self,
        _database: &Namespace,
        _table: &str,
        _sync: DeltaCatalogMetadataSync,
    ) -> CatalogResult<bool> {
        Ok(false)
    }

    /// Gets the status of a table in the catalog.
    async fn get_table(&self, database: &Namespace, table: &str) -> CatalogResult<TableStatus>;

    /// Whether this catalog tracks registered file partitions for partitioned file tables.
    fn tracks_file_partitions(&self) -> bool {
        false
    }

    /// Returns registered file locations, including a single root for an unpartitioned table,
    /// or `None` to discover files at the location in the table status. Values are in source
    /// partition column order; `None` means unrestricted. Callers check returned values.
    async fn list_file_partitions(
        &self,
        _database: &Namespace,
        _table: &str,
        _partition_values: &[Option<String>],
    ) -> CatalogResult<Option<Vec<CatalogFilePartition>>> {
        Ok(None)
    }

    /// Registers file partitions in the catalog, inheriting table storage metadata.
    /// Existing partitions are ignored when `if_not_exists` is true.
    async fn create_file_partitions(
        &self,
        _database: &Namespace,
        _table: &str,
        _partitions: Vec<CreateFilePartitionOptions>,
        _if_not_exists: bool,
    ) -> CatalogResult<()> {
        Ok(())
    }

    /// Drops file partitions from the catalog without deleting storage files.
    /// Missing partitions are ignored when `if_exists` is true.
    async fn drop_file_partitions(
        &self,
        _database: &Namespace,
        _table: &str,
        _partition_values: Vec<Vec<String>>,
        _if_exists: bool,
    ) -> CatalogResult<()> {
        Ok(())
    }

    /// Lists all tables in a database in the catalog.
    async fn list_tables(&self, database: &Namespace) -> CatalogResult<Vec<TableStatus>>;

    /// Return both kinds together when the provider supports a name-only listing.
    /// Otherwise the manager uses the separate table and view listings.
    async fn list_table_and_view_names(
        &self,
        _database: &Namespace,
    ) -> CatalogResult<Option<TableAndViewNames>> {
        Ok(None)
    }

    /// Lists tables in `database` when resolving a single target `table` name case-insensitively.
    ///
    /// Defaults to [`Self::list_tables`]. Providers that track per-table uncertain commit states
    /// can override this so an unrelated uncertain table in the same database does not block
    /// lookups of other tables, while still failing when `table` matches an uncertain table
    /// case-insensitively.
    async fn list_tables_for_case_insensitive_lookup(
        &self,
        database: &Namespace,
        _table: &str,
    ) -> CatalogResult<Vec<TableStatus>> {
        self.list_tables(database).await
    }

    /// Drops a table in the catalog.
    async fn drop_table(
        &self,
        database: &Namespace,
        table: &str,
        options: DropTableOptions,
    ) -> CatalogResult<()>;

    /// Pre-flight check for [`Self::rename_table`] so callers can fail fast
    /// before issuing speculative case-insensitive lookup requests.
    async fn check_rename_table_supported(&self) -> CatalogResult<()> {
        Err(CatalogError::NotSupported(format!(
            "RENAME TABLE for catalog {}",
            self.get_name()
        )))
    }

    async fn rename_table(
        &self,
        _database: &Namespace,
        _table: &str,
        _destination_database: &Namespace,
        _destination_table: &str,
    ) -> CatalogResult<()> {
        Err(CatalogError::NotSupported(format!(
            "RENAME TABLE for catalog {}",
            self.get_name()
        )))
    }

    /// Validates catalog restrictions before lakehouse storage metadata is changed.
    fn validate_alter_table(
        &self,
        _format: Option<&str>,
        _options: &AlterTableOptions,
    ) -> CatalogResult<()> {
        Ok(())
    }

    /// Alters a table in the catalog.
    async fn alter_table(
        &self,
        database: &Namespace,
        table: &str,
        options: AlterTableOptions,
    ) -> CatalogResult<()>;

    /// Synchronizes a lakehouse alteration with its committed storage schema.
    /// Catalogs that cache columns should reconcile them before applying the options.
    async fn alter_table_with_schema(
        &self,
        database: &Namespace,
        table: &str,
        options: AlterTableOptions,
        _schema: SchemaRef,
    ) -> CatalogResult<()> {
        self.alter_table(database, table, options).await
    }

    /// Applies all changes in one catalog mutation, including metadata-pointer preconditions.
    async fn alter_table_atomically(
        &self,
        _database: &Namespace,
        _table: &str,
        _options: Vec<AlterTableOptions>,
    ) -> CatalogResult<()> {
        Err(CatalogError::NotSupported(
            "Atomic table alterations are not supported by this catalog".to_string(),
        ))
    }

    /// Creates a view in the catalog.
    async fn create_view(
        &self,
        database: &Namespace,
        view: &str,
        options: CreateViewOptions,
    ) -> CatalogResult<TableStatus>;

    /// Gets the status of a view in the catalog.
    async fn get_view(&self, database: &Namespace, view: &str) -> CatalogResult<TableStatus>;

    /// Lists all views in a database in the catalog.
    async fn list_views(&self, database: &Namespace) -> CatalogResult<Vec<TableStatus>>;

    /// Drops a view in the catalog.
    async fn drop_view(
        &self,
        database: &Namespace,
        view: &str,
        options: DropViewOptions,
    ) -> CatalogResult<()>;

    /// Pre-flight check for [`Self::rename_view`] so callers can fail fast
    /// before issuing speculative case-insensitive lookup requests.
    async fn check_rename_view_supported(&self) -> CatalogResult<()> {
        Err(CatalogError::NotSupported(format!(
            "RENAME VIEW for catalog {}",
            self.get_name()
        )))
    }

    /// Renames a view in the catalog.
    async fn rename_view(
        &self,
        _database: &Namespace,
        _view: &str,
        _destination_database: &Namespace,
        _destination_view: &str,
    ) -> CatalogResult<()> {
        Err(CatalogError::NotSupported(format!(
            "RENAME VIEW for catalog {}",
            self.get_name()
        )))
    }

    /// Pre-flight check for [`Self::register_iceberg_view`] so callers can fail fast
    /// before issuing speculative case-insensitive lookup requests.
    async fn check_register_iceberg_view_supported(&self) -> CatalogResult<()> {
        Err(CatalogError::UnsupportedCapability(
            "server-side Iceberg view registration".into(),
        ))
    }

    /// Register an Iceberg view metadata file on the catalog server and return its status.
    async fn register_iceberg_view(
        &self,
        _database: &Namespace,
        _view: &str,
        _metadata_file: &str,
    ) -> CatalogResult<TableStatus> {
        Err(CatalogError::UnsupportedCapability(
            "server-side Iceberg view registration".into(),
        ))
    }
}
