// SPDX-License-Identifier: Apache-2.0

use datafusion::arrow::datatypes::SchemaRef;
use sail_common_datafusion::catalog::{ManagedLocationReservation, TableReplacement};

use super::{
    MetadataMirrorCapabilities, MirrorColumnFeatures, MirrorReadbackPolicy, MirrorRevision,
    MirrorTableCreate, MirrorTableEntry, MirrorTableUpdate, MirrorWriteResult,
};
use crate::error::{CatalogError, CatalogResult};
use crate::lakehouse::StagedTableReplacement;
use crate::provider::{
    AlterTableOptions, CreateTableOptions, Namespace, StageTableOptions, TablePublication,
};

/// Thin storage-adapter port implemented by metadata-mirror catalogs
/// (Memory, HMS, AWS Glue, Unity External).
///
/// Providers implement the 5 thin primitives (`load_mirror_entry`,
/// `cas_update_mirror_entry`, `create_mirror_entry`, `delete_mirror_entry_if_revision`,
/// `reserve_location`), while [`super::MetadataMirrorCoordinator`] owns the shared
/// projection, idempotent retry, readback reconciliation, drift repair, staged Iceberg
/// replacement, and revision-checked rollback state machines.
#[async_trait::async_trait]
pub trait MetadataMirrorPort: Send + Sync {
    /// Declares this mirror catalog's Iceberg/storage-mirror capability profile.
    fn mirror_capabilities(&self) -> MetadataMirrorCapabilities {
        MetadataMirrorCapabilities::default()
    }

    // --- Five thin storage primitives ---

    /// Primitive 1: Load lightweight metadata and concurrency revision for a mirror
    /// entry without extra RPCs or full schema/status decoding.
    /// Returns `Ok(None)` when no entry exists with that name in `database`.
    async fn load_mirror_entry(
        &self,
        database: &Namespace,
        table: &str,
    ) -> CatalogResult<Option<MirrorTableEntry>>;

    /// Hydrates full [`sail_common_datafusion::catalog::TableStatus`] and any initial
    /// storage credentials on a [`MirrorTableEntry`] previously returned by
    /// `load_mirror_entry`, reusing `provider_snapshot` to avoid extra reads.
    async fn hydrate_mirror_entry(
        &self,
        _database: &Namespace,
        _table: &str,
        entry: MirrorTableEntry,
    ) -> CatalogResult<MirrorTableEntry> {
        Ok(entry)
    }

    /// Primitive 2: Optimistically update an existing mirror entry conditioned on
    /// `expected_revision`.
    async fn cas_update_mirror_entry(
        &self,
        database: &Namespace,
        table: &str,
        expected_revision: &MirrorRevision,
        update: MirrorTableUpdate,
    ) -> CatalogResult<MirrorWriteResult>;

    /// Primitive 3: Create a new mirror entry with a single non-retried attempt.
    ///
    /// Implementations must return `MirrorWriteResult::Rejected(CatalogError::AlreadyExists(..))`
    /// if the entry already exists (leaving `if_not_exists` and replace orchestration to the
    /// coordinator), reject replace modes in [`MirrorTableCreate::Definition`] with
    /// `InvalidArgument`, and classify local pre-RPC validation/build failures as `Rejected`.
    async fn create_mirror_entry(
        &self,
        database: &Namespace,
        table: &str,
        entry: MirrorTableCreate,
    ) -> CatalogResult<MirrorWriteResult>;

    /// Primitive 4: Atomically delete a mirror entry only if its current revision still
    /// equals `expected_revision`. Returns `Ok(true)` if deleted, `Ok(false)` if missing
    /// or already modified by another writer, or `Err(CatalogError::UnsupportedCapability)`
    /// if the backend cannot atomically enforce conditional deletion.
    async fn delete_mirror_entry_if_revision(
        &self,
        database: &Namespace,
        table: &str,
        expected_revision: &MirrorRevision,
    ) -> CatalogResult<bool>;

    /// Primitive 5: Check whether any table or active reservation already uses `location`,
    /// optionally returning a RAII reservation handle when `reserve` is true.
    async fn reserve_location(
        &self,
        _database: &Namespace,
        _table: &str,
        _location: &str,
        _local_dir: Option<&std::path::Path>,
        _reserve: bool,
    ) -> CatalogResult<Option<ManagedLocationReservation>> {
        Ok(Some(ManagedLocationReservation::noop()))
    }

    // --- Provider-specific validation & profile hooks ---

    /// Validates catalog-specific `ALTER TABLE` restrictions before storage mutation.
    fn validate_alter_table(&self, _options: &AlterTableOptions) -> CatalogResult<()> {
        Ok(())
    }

    /// Validates catalog-specific `CREATE TABLE` / replacement options before staging.
    fn validate_create_options(
        &self,
        _options: &CreateTableOptions,
        _is_replacement: bool,
    ) -> CatalogResult<()> {
        Ok(())
    }

    /// Verifies that `database` exists before staging a replacement.
    async fn ensure_database_exists(&self, _database: &Namespace) -> CatalogResult<()> {
        Ok(())
    }

    /// Readback reconciliation policy when a mirror write returns [`MirrorWriteResult::Uncertain`].
    fn readback_policy(&self) -> MirrorReadbackPolicy {
        MirrorReadbackPolicy::ConfirmTargetOrUnknown
    }

    /// Returns `true` for catalog-owned private property keys that must be preserved
    /// across storage-truth projections and drift reconciliations.
    fn is_catalog_private_property(&self, _key: &str) -> bool {
        false
    }

    /// Returns the column-level features preserved by this mirror for `entry`
    /// (for example, HMS preserves nullability and defaults for Spark datasource tables
    /// via `spark.sql.sources.schema`, but not for native Iceberg `sd.cols`).
    fn mirror_column_features(&self, _entry: &MirrorTableEntry) -> MirrorColumnFeatures {
        MirrorColumnFeatures::default()
    }

    /// Applies a schema-synchronized alteration for catalogs that mirror column definitions.
    async fn alter_table_with_schema(
        &self,
        _database: &Namespace,
        _table: &str,
        _options: AlterTableOptions,
        _schema: SchemaRef,
    ) -> CatalogResult<()> {
        Err(CatalogError::NotSupported(
            "schema-synchronized table alteration".to_string(),
        ))
    }

    /// Applies multiple table alterations atomically (including metadata-pointer CAS).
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

    /// Whether this mirror catalog implements provider-native replacement staging
    /// (such as Memory catalog's path-authority replacements and file-table migrations).
    fn supports_native_replacement(&self) -> bool {
        false
    }

    /// Optional provider-native replacement staging (for example, Memory catalog's
    /// path-authority replacements and file-table migrations).
    async fn stage_native_replacement(
        &self,
        _database: &Namespace,
        _table: &str,
        _options: StageTableOptions,
    ) -> CatalogResult<Option<StagedTableReplacement>> {
        Ok(None)
    }

    /// Optional provider-native replacement publication (for example, Memory catalog's
    /// path-authority publication that holds table locks across storage I/O).
    async fn publish_native_replacement(
        &self,
        _replacement: TableReplacement,
        _publication: TablePublication,
    ) -> CatalogResult<()> {
        Err(CatalogError::UnsupportedCapability(
            "atomic Iceberg table replacement".to_string(),
        ))
    }

    /// Whether this mirror catalog stages Iceberg metadata-location CAS replacements
    /// through [`super::MetadataMirrorCoordinator::stage_iceberg_replacement`].
    fn supports_iceberg_cas_replacement(&self) -> bool {
        self.mirror_capabilities().iceberg_pointer_gc
    }

    /// Whether this mirror catalog publishes Iceberg CAS replacements via
    /// [`super::MetadataMirrorCoordinator::publish_table_replacement`] (as opposed to
    /// [`super::MetadataMirrorCoordinator::publish_iceberg_table`]).
    fn supports_iceberg_cas_publication(&self) -> bool {
        false
    }
}
