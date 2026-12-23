// SPDX-License-Identifier: Apache-2.0

mod cache;
mod namespace;
mod options;
mod ports;
mod runtime;

pub use cache::*;
pub use namespace::*;
pub use options::*;
pub use ports::*;
pub use runtime::*;
use sail_common_datafusion::catalog::{DatabaseStatus, TableStatus};

use crate::error::{CatalogError, CatalogResult};
pub use crate::mirror::{
    MetadataMirrorCapabilities, MetadataMirrorCoordinator, MetadataMirrorPort,
};

/// Storage publication performed only after the catalog has reserved and prevalidated the
/// replacement. An uncertain result must use `CatalogError::CommitStateUnknown`.
pub type TablePublication =
    std::pin::Pin<Box<dyn std::future::Future<Output = CatalogResult<()>> + Send + 'static>>;

/// The current snapshot reported by the catalog that registered the table.
pub struct RegisteredIcebergSnapshot {
    pub id: i64,
    pub summary: std::collections::HashMap<String, String>,
}

/// Core interface implemented by every catalog provider.
///
/// Format- and protocol-specific capabilities (metadata mirroring, catalog-managed Delta
/// commits, Iceberg REST protocol, multi-table transactions, file partitions, credential
/// vending, and lakehouse table resolution) are exposed orthogonally through [`Self::ports`].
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

    /// Whether database and table identifiers in this catalog are matched ASCII
    /// case-insensitively (for example, Unity Catalog folds object names to lowercase).
    /// Case-sensitive catalogs (such as Iceberg REST) return `false`.
    fn case_insensitive_identifiers(&self) -> bool {
        false
    }

    /// Exposes the orthogonal capability ports supported by this catalog provider.
    fn ports(&self) -> CatalogPorts<'_> {
        CatalogPorts::default()
    }

    /// Optional Tokio runtime handle on which async operations (including port calls)
    /// must execute. Overridden by [`RuntimeAwareCatalogProvider`] and forwarded by
    /// delegating wrappers.
    fn execution_runtime(&self) -> Option<&tokio::runtime::Handle> {
        None
    }

    /// Optional cache invalidator invoked after mutating port operations.
    /// Overridden by [`CachingCatalogProvider`] and forwarded by delegating wrappers.
    fn cache_invalidator(&self) -> Option<CatalogCacheInvalidator> {
        None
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

    /// Drops a database in the catalog.
    async fn drop_database(
        &self,
        database: &Namespace,
        options: DropDatabaseOptions,
    ) -> CatalogResult<()>;

    /// Creates a table in the catalog.
    async fn create_table(
        &self,
        database: &Namespace,
        table: &str,
        options: CreateTableOptions,
    ) -> CatalogResult<TableStatus>;

    /// Gets the status of a table in the catalog.
    async fn get_table(&self, database: &Namespace, table: &str) -> CatalogResult<TableStatus>;

    /// Lists all tables in a database in the catalog.
    async fn list_tables(&self, database: &Namespace) -> CatalogResult<Vec<TableStatus>>;

    /// Drops a table in the catalog.
    async fn drop_table(
        &self,
        database: &Namespace,
        table: &str,
        options: DropTableOptions,
    ) -> CatalogResult<()>;

    /// Renames a table within the catalog.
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

    /// Alters a table in the catalog.
    async fn alter_table(
        &self,
        database: &Namespace,
        table: &str,
        options: AlterTableOptions,
    ) -> CatalogResult<()>;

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
}
