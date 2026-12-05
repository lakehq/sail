// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use datafusion::arrow::datatypes::SchemaRef;
use sail_common_datafusion::catalog::delta::DeltaCatalogCommit;
use sail_common_datafusion::catalog::{
    DatabaseStatus, ScopedTableStorageCredentials, TableStatus, TableStorageCredentials,
};
use tokio::runtime::Handle;

use super::{
    AlterTableOptions, CatalogProvider, CreateDatabaseOptions, CreateTableMetadataRequirement,
    CreateTableOptions, CreateViewOptions, DropDatabaseOptions, DropTableOptions, DropViewOptions,
    Namespace, RegisteredIcebergSnapshot, StageTableOptions,
};
use crate::error::{CatalogError, CatalogResult};
use crate::lakehouse::{
    BeginTableAccessRequest, DeltaCommitOutcome, DeltaRatifiedCommitRequest,
    DeltaRatifiedCommitResponse, LakehouseCapability, LakehouseCommitOutcome,
    LakehouseCommitRequest, LakehouseCreatePlan, LakehouseCreateRequest, LakehouseResolvedTable,
    LakehouseScanPlanningRequest, LakehouseScanPlanningResponse, ResolveLakehouseTableRequest,
    TableAccessSession, TableStorageCredentialsRequest,
};

pub struct RuntimeAwareCatalogProvider<P: CatalogProvider> {
    inner: Arc<P>,
    handle: Handle,
}

impl<P: CatalogProvider> RuntimeAwareCatalogProvider<P> {
    pub fn try_new<F>(initializer: F, handle: Handle) -> CatalogResult<Self>
    where
        F: FnOnce() -> CatalogResult<P>,
    {
        let _guard = handle.enter();
        let inner = Arc::new(initializer()?);
        Ok(Self { inner, handle })
    }
}

#[async_trait::async_trait]
impl<P: CatalogProvider + 'static> CatalogProvider for RuntimeAwareCatalogProvider<P> {
    fn get_name(&self) -> &str {
        self.inner.get_name()
    }

    fn default_namespace(&self) -> Namespace {
        self.inner.default_namespace()
    }

    fn canonical_namespace(&self, database: &Namespace) -> Namespace {
        self.inner.canonical_namespace(database)
    }

    fn is_session_local(&self) -> bool {
        self.inner.is_session_local()
    }

    fn case_insensitive_identifiers(&self) -> bool {
        self.inner.case_insensitive_identifiers()
    }

    async fn create_database(
        &self,
        database: &Namespace,
        options: CreateDatabaseOptions,
    ) -> CatalogResult<DatabaseStatus> {
        let inner = self.inner.clone();
        let database = database.clone();
        self.handle
            .spawn(async move { inner.create_database(&database, options).await })
            .await
            .map_err(|e| {
                CatalogError::External(format!("Failed to execute create_database: {e}"))
            })?
    }

    async fn get_database(&self, database: &Namespace) -> CatalogResult<DatabaseStatus> {
        let inner = self.inner.clone();
        let database = database.clone();
        self.handle
            .spawn(async move { inner.get_database(&database).await })
            .await
            .map_err(|e| CatalogError::External(format!("Failed to execute get_database: {e}")))?
    }

    async fn list_databases(
        &self,
        prefix: Option<&Namespace>,
    ) -> CatalogResult<Vec<DatabaseStatus>> {
        let inner = self.inner.clone();
        let prefix = prefix.cloned();
        self.handle
            .spawn(async move { inner.list_databases(prefix.as_ref()).await })
            .await
            .map_err(|e| CatalogError::External(format!("Failed to execute list_databases: {e}")))?
    }

    async fn drop_database(
        &self,
        database: &Namespace,
        options: DropDatabaseOptions,
    ) -> CatalogResult<()> {
        let inner = self.inner.clone();
        let database = database.clone();
        self.handle
            .spawn(async move { inner.drop_database(&database, options).await })
            .await
            .map_err(|e| CatalogError::External(format!("Failed to execute drop_database: {e}")))?
    }

    async fn create_table(
        &self,
        database: &Namespace,
        table: &str,
        options: CreateTableOptions,
    ) -> CatalogResult<TableStatus> {
        let inner = self.inner.clone();
        let database = database.clone();
        let table = table.to_string();
        self.handle
            .spawn(async move { inner.create_table(&database, &table, options).await })
            .await
            .map_err(|e| CatalogError::External(format!("Failed to execute create_table: {e}")))?
    }

    async fn create_table_with_credentials(
        &self,
        database: &Namespace,
        table: &str,
        options: CreateTableOptions,
    ) -> CatalogResult<(TableStatus, Option<Vec<ScopedTableStorageCredentials>>)> {
        let inner = self.inner.clone();
        let database = database.clone();
        let table = table.to_string();
        self.handle
            .spawn(async move {
                inner
                    .create_table_with_credentials(&database, &table, options)
                    .await
            })
            .await
            .map_err(|e| {
                CatalogError::External(format!(
                    "Failed to execute create_table_with_credentials: {e}"
                ))
            })?
    }

    async fn register_iceberg_table(
        &self,
        database: &Namespace,
        table: &str,
        metadata_file: &str,
    ) -> CatalogResult<Option<RegisteredIcebergSnapshot>> {
        let inner = self.inner.clone();
        let database = database.clone();
        let table = table.to_owned();
        let metadata_file = metadata_file.to_owned();
        self.handle
            .spawn(async move {
                inner
                    .register_iceberg_table(&database, &table, &metadata_file)
                    .await
            })
            .await
            .map_err(|error| CatalogError::CommitStateUnknown(error.to_string().into()))?
    }

    async fn stage_table_replacement(
        &self,
        database: &Namespace,
        table: &str,
        options: StageTableOptions,
    ) -> CatalogResult<sail_common_datafusion::catalog::TableReplacement> {
        let inner = self.inner.clone();
        let database = database.clone();
        let table = table.to_string();
        self.handle
            .spawn(async move {
                inner
                    .stage_table_replacement(&database, &table, options)
                    .await
            })
            .await
            .map_err(|error| CatalogError::External(error.to_string()))?
    }

    async fn publish_table_replacement(
        &self,
        replacement: sail_common_datafusion::catalog::TableReplacement,
        publication: crate::provider::TablePublication,
    ) -> CatalogResult<()> {
        let inner = self.inner.clone();
        self.handle
            .spawn(async move {
                inner
                    .publish_table_replacement(replacement, publication)
                    .await
            })
            .await
            .map_err(|error| CatalogError::CommitStateUnknown(error.to_string().into()))?
    }

    fn create_table_metadata_requirement(
        &self,
        options: &CreateTableOptions,
    ) -> CatalogResult<CreateTableMetadataRequirement> {
        self.inner.create_table_metadata_requirement(options)
    }

    fn lakehouse_capabilities(&self) -> Vec<LakehouseCapability> {
        self.inner.lakehouse_capabilities()
    }

    async fn get_lakehouse_table(
        &self,
        database: &Namespace,
        table: &str,
        request: ResolveLakehouseTableRequest,
    ) -> CatalogResult<(TableStatus, LakehouseResolvedTable)> {
        let inner = self.inner.clone();
        let database = database.clone();
        let table = table.to_string();
        self.handle
            .spawn(async move { inner.get_lakehouse_table(&database, &table, request).await })
            .await
            .map_err(|e| {
                CatalogError::External(format!("Failed to execute get_lakehouse_table: {e}"))
            })?
    }

    async fn resolve_lakehouse_table(
        &self,
        database: &Namespace,
        table: &str,
        status: &TableStatus,
        request: ResolveLakehouseTableRequest,
    ) -> CatalogResult<LakehouseResolvedTable> {
        let inner = self.inner.clone();
        let database = database.clone();
        let table = table.to_string();
        let status = status.clone();
        self.handle
            .spawn(async move {
                inner
                    .resolve_lakehouse_table(&database, &table, &status, request)
                    .await
            })
            .await
            .map_err(|e| {
                CatalogError::External(format!("Failed to execute resolve_lakehouse_table: {e}"))
            })?
    }

    async fn plan_lakehouse_create(
        &self,
        database: &Namespace,
        table: &str,
        request: LakehouseCreateRequest,
    ) -> CatalogResult<LakehouseCreatePlan> {
        let inner = self.inner.clone();
        let database = database.clone();
        let table = table.to_string();
        self.handle
            .spawn(async move {
                inner
                    .plan_lakehouse_create(&database, &table, request)
                    .await
            })
            .await
            .map_err(|e| {
                CatalogError::External(format!("Failed to execute plan_lakehouse_create: {e}"))
            })?
    }

    async fn begin_table_access(
        &self,
        database: &Namespace,
        table: &str,
        request: BeginTableAccessRequest,
    ) -> CatalogResult<TableAccessSession> {
        let inner = self.inner.clone();
        let database = database.clone();
        let table = table.to_string();
        self.handle
            .spawn(async move { inner.begin_table_access(&database, &table, request).await })
            .await
            .map_err(|e| {
                CatalogError::External(format!("Failed to execute begin_table_access: {e}"))
            })?
    }

    async fn get_table_storage_credentials(
        &self,
        database: &Namespace,
        table: &str,
        request: TableStorageCredentialsRequest,
    ) -> CatalogResult<Option<TableStorageCredentials>> {
        let inner = self.inner.clone();
        let database = database.clone();
        let table = table.to_string();
        self.handle
            .spawn(async move {
                inner
                    .get_table_storage_credentials(&database, &table, request)
                    .await
            })
            .await
            .map_err(|e| {
                CatalogError::External(format!(
                    "Failed to execute get_table_storage_credentials: {e}"
                ))
            })?
    }

    async fn plan_lakehouse_scan(
        &self,
        database: &Namespace,
        table: &str,
        request: LakehouseScanPlanningRequest,
    ) -> CatalogResult<LakehouseScanPlanningResponse> {
        let inner = self.inner.clone();
        let database = database.clone();
        let table = table.to_string();
        self.handle
            .spawn(async move { inner.plan_lakehouse_scan(&database, &table, request).await })
            .await
            .map_err(|e| {
                CatalogError::External(format!("Failed to execute plan_lakehouse_scan: {e}"))
            })?
    }

    async fn commit_lakehouse_table(
        &self,
        database: &Namespace,
        table: &str,
        request: LakehouseCommitRequest,
    ) -> CatalogResult<LakehouseCommitOutcome> {
        let inner = self.inner.clone();
        let database = database.clone();
        let table = table.to_string();
        self.handle
            .spawn(async move {
                inner
                    .commit_lakehouse_table(&database, &table, request)
                    .await
            })
            .await
            .map_err(|e| {
                CatalogError::External(format!("Failed to execute commit_lakehouse_table: {e}"))
            })?
    }

    async fn commit_delta_table(
        &self,
        database: &Namespace,
        table: &str,
        commit: DeltaCatalogCommit,
    ) -> CatalogResult<DeltaCommitOutcome> {
        let inner = self.inner.clone();
        let database = database.clone();
        let table = table.to_string();
        // The catalog may have ratified the commit of a task that did not finish.
        self.handle
            .spawn(async move { inner.commit_delta_table(&database, &table, commit).await })
            .await
            .unwrap_or_else(|e| {
                Ok(DeltaCommitOutcome::Unknown(format!(
                    "Failed to execute commit_delta_table: {e}"
                )))
            })
    }

    async fn get_delta_ratified_commits(
        &self,
        database: &Namespace,
        table: &str,
        request: DeltaRatifiedCommitRequest,
    ) -> CatalogResult<DeltaRatifiedCommitResponse> {
        let inner = self.inner.clone();
        let database = database.clone();
        let table = table.to_string();
        self.handle
            .spawn(async move {
                inner
                    .get_delta_ratified_commits(&database, &table, request)
                    .await
            })
            .await
            .map_err(|e| {
                CatalogError::External(format!("Failed to execute get_delta_ratified_commits: {e}"))
            })?
    }

    async fn list_file_partitions(
        &self,
        database: &Namespace,
        table: &str,
        partition_values: &[Option<String>],
    ) -> CatalogResult<Option<Vec<super::CatalogFilePartition>>> {
        let inner = self.inner.clone();
        let database = database.clone();
        let table = table.to_string();
        let partition_values = partition_values.to_vec();
        self.handle
            .spawn(async move {
                inner
                    .list_file_partitions(&database, &table, &partition_values)
                    .await
            })
            .await
            .map_err(|e| {
                CatalogError::External(format!("Failed to execute list_file_partitions: {e}"))
            })?
    }

    async fn get_table(&self, database: &Namespace, table: &str) -> CatalogResult<TableStatus> {
        let inner = self.inner.clone();
        let database = database.clone();
        let table = table.to_string();
        self.handle
            .spawn(async move { inner.get_table(&database, &table).await })
            .await
            .map_err(|e| CatalogError::External(format!("Failed to execute get_table: {e}")))?
    }

    async fn list_tables(&self, database: &Namespace) -> CatalogResult<Vec<TableStatus>> {
        let inner = self.inner.clone();
        let database = database.clone();
        self.handle
            .spawn(async move { inner.list_tables(&database).await })
            .await
            .map_err(|e| CatalogError::External(format!("Failed to execute list_tables: {e}")))?
    }

    async fn drop_table(
        &self,
        database: &Namespace,
        table: &str,
        options: DropTableOptions,
    ) -> CatalogResult<()> {
        let inner = self.inner.clone();
        let database = database.clone();
        let table = table.to_string();
        self.handle
            .spawn(async move { inner.drop_table(&database, &table, options).await })
            .await
            .map_err(|e| CatalogError::External(format!("Failed to execute drop_table: {e}")))?
    }

    fn validate_alter_table(&self, options: &AlterTableOptions) -> CatalogResult<()> {
        self.inner.validate_alter_table(options)
    }

    async fn rename_table(
        &self,
        database: &Namespace,
        table: &str,
        destination_database: &Namespace,
        destination_table: &str,
    ) -> CatalogResult<()> {
        let inner = self.inner.clone();
        let database = database.clone();
        let table = table.to_string();
        let destination_database = destination_database.clone();
        let destination_table = destination_table.to_string();
        self.handle
            .spawn(async move {
                inner
                    .rename_table(&database, &table, &destination_database, &destination_table)
                    .await
            })
            .await
            .map_err(|e| CatalogError::External(format!("Failed to execute rename_table: {e}")))?
    }

    async fn alter_table(
        &self,
        database: &Namespace,
        table: &str,
        options: AlterTableOptions,
    ) -> CatalogResult<()> {
        let inner = self.inner.clone();
        let database = database.clone();
        let table = table.to_string();
        self.handle
            .spawn(async move { inner.alter_table(&database, &table, options).await })
            .await
            .map_err(|e| CatalogError::External(format!("Failed to execute alter_table: {e}")))?
    }

    async fn alter_table_with_schema(
        &self,
        database: &Namespace,
        table: &str,
        options: AlterTableOptions,
        schema: SchemaRef,
    ) -> CatalogResult<()> {
        let inner = self.inner.clone();
        let database = database.clone();
        let table = table.to_string();
        self.handle
            .spawn(async move {
                inner
                    .alter_table_with_schema(&database, &table, options, schema)
                    .await
            })
            .await
            .map_err(|e| {
                CatalogError::External(format!("Failed to execute alter_table_with_schema: {e}"))
            })?
    }

    async fn alter_table_atomically(
        &self,
        database: &Namespace,
        table: &str,
        options: Vec<AlterTableOptions>,
    ) -> CatalogResult<()> {
        let inner = self.inner.clone();
        let database = database.clone();
        let table = table.to_string();
        self.handle
            .spawn(async move {
                inner
                    .alter_table_atomically(&database, &table, options)
                    .await
            })
            .await
            .map_err(|e| {
                CatalogError::External(format!("Failed to execute alter_table_atomically: {e}"))
            })?
    }

    async fn create_view(
        &self,
        database: &Namespace,
        view: &str,
        options: CreateViewOptions,
    ) -> CatalogResult<TableStatus> {
        let inner = self.inner.clone();
        let database = database.clone();
        let view = view.to_string();
        self.handle
            .spawn(async move { inner.create_view(&database, &view, options).await })
            .await
            .map_err(|e| CatalogError::External(format!("Failed to execute create_view: {e}")))?
    }

    async fn get_view(&self, database: &Namespace, view: &str) -> CatalogResult<TableStatus> {
        let inner = self.inner.clone();
        let database = database.clone();
        let view = view.to_string();
        self.handle
            .spawn(async move { inner.get_view(&database, &view).await })
            .await
            .map_err(|e| CatalogError::External(format!("Failed to execute get_view: {e}")))?
    }

    async fn list_views(&self, database: &Namespace) -> CatalogResult<Vec<TableStatus>> {
        let inner = self.inner.clone();
        let database = database.clone();
        self.handle
            .spawn(async move { inner.list_views(&database).await })
            .await
            .map_err(|e| CatalogError::External(format!("Failed to execute list_views: {e}")))?
    }

    async fn drop_view(
        &self,
        database: &Namespace,
        view: &str,
        options: DropViewOptions,
    ) -> CatalogResult<()> {
        let inner = self.inner.clone();
        let database = database.clone();
        let view = view.to_string();
        self.handle
            .spawn(async move { inner.drop_view(&database, &view, options).await })
            .await
            .map_err(|e| CatalogError::External(format!("Failed to execute drop_view: {e}")))?
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    struct DummySessionLocalCatalog(bool);

    #[async_trait::async_trait]
    impl CatalogProvider for DummySessionLocalCatalog {
        fn get_name(&self) -> &str {
            "dummy"
        }

        fn is_session_local(&self) -> bool {
            self.0
        }

        async fn create_database(
            &self,
            _database: &Namespace,
            _options: CreateDatabaseOptions,
        ) -> CatalogResult<DatabaseStatus> {
            unimplemented!()
        }

        async fn get_database(&self, _database: &Namespace) -> CatalogResult<DatabaseStatus> {
            unimplemented!()
        }

        async fn list_databases(
            &self,
            _prefix: Option<&Namespace>,
        ) -> CatalogResult<Vec<DatabaseStatus>> {
            unimplemented!()
        }

        async fn drop_database(
            &self,
            _database: &Namespace,
            _options: DropDatabaseOptions,
        ) -> CatalogResult<()> {
            unimplemented!()
        }

        async fn create_table(
            &self,
            _database: &Namespace,
            _table: &str,
            _options: CreateTableOptions,
        ) -> CatalogResult<TableStatus> {
            unimplemented!()
        }

        async fn get_table(
            &self,
            _database: &Namespace,
            _table: &str,
        ) -> CatalogResult<TableStatus> {
            unimplemented!()
        }

        async fn list_tables(&self, _database: &Namespace) -> CatalogResult<Vec<TableStatus>> {
            unimplemented!()
        }

        async fn drop_table(
            &self,
            _database: &Namespace,
            _table: &str,
            _options: DropTableOptions,
        ) -> CatalogResult<()> {
            unimplemented!()
        }

        async fn alter_table(
            &self,
            _database: &Namespace,
            _table: &str,
            _options: AlterTableOptions,
        ) -> CatalogResult<()> {
            unimplemented!()
        }

        async fn create_view(
            &self,
            _database: &Namespace,
            _view: &str,
            _options: CreateViewOptions,
        ) -> CatalogResult<TableStatus> {
            unimplemented!()
        }

        async fn get_view(&self, _database: &Namespace, _view: &str) -> CatalogResult<TableStatus> {
            unimplemented!()
        }

        async fn list_views(&self, _database: &Namespace) -> CatalogResult<Vec<TableStatus>> {
            unimplemented!()
        }

        async fn drop_view(
            &self,
            _database: &Namespace,
            _view: &str,
            _options: DropViewOptions,
        ) -> CatalogResult<()> {
            unimplemented!()
        }
    }

    #[tokio::test]
    async fn test_runtime_aware_catalog_provider_forwards_is_session_local() -> CatalogResult<()> {
        let handle = Handle::current();
        let local = RuntimeAwareCatalogProvider::try_new(
            || Ok(DummySessionLocalCatalog(true)),
            handle.clone(),
        )?;
        assert!(local.is_session_local());
        let shared =
            RuntimeAwareCatalogProvider::try_new(|| Ok(DummySessionLocalCatalog(false)), handle)?;
        assert!(!shared.is_session_local());
        Ok(())
    }
}
