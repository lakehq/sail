// SPDX-License-Identifier: Apache-2.0

use std::future::Future;
use std::sync::Arc;

use datafusion::arrow::datatypes::SchemaRef;
use sail_common::runtime::HandleExt;
use sail_common_datafusion::catalog::delta::{DeltaCatalogCommit, DeltaCatalogMetadataSync};
use sail_common_datafusion::catalog::{DatabaseStatus, TableStatus, TableStorageCredentials};
use tokio::runtime::Handle;

use super::{
    AlterDatabaseOptions, AlterTableOptions, CatalogProvider, CreateDatabaseOptions,
    CreateTableMetadataRequirement, CreateTableOptions, CreateViewOptions, DropDatabaseOptions,
    DropTableOptions, DropViewOptions, Namespace, RegisteredIcebergSnapshot, StageTableOptions,
    TableAndViewNames, UnregisteredIcebergTable,
};
use crate::error::{CatalogError, CatalogResult};
use crate::lakehouse::{
    BeginTableAccessRequest, DeltaCommitOutcome, DeltaInPlaceReplacePlan,
    DeltaInPlaceReplaceRequest, DeltaRatifiedCommitRequest, DeltaRatifiedCommitResponse,
    LakehouseCapability, LakehouseCommitOutcome, LakehouseCommitRequest, LakehouseCreatePlan,
    LakehouseCreateRequest, LakehouseResolvedTable, LakehouseScanPlanningRequest,
    LakehouseScanPlanningResponse, PublishIcebergTableRequest, RegisterStagedDeltaTableRequest,
    ResolveLakehouseTableRequest, StagedTableReplacement, TableAccessSession,
    TableStorageCredentialsRequest, TableStorageCredentialsUpdate,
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

impl<P: CatalogProvider + 'static> RuntimeAwareCatalogProvider<P> {
    async fn run_read<T, F, Fut>(&self, op: &'static str, f: F) -> CatalogResult<T>
    where
        T: Send + 'static,
        F: FnOnce(Arc<P>) -> Fut + Send + 'static,
        Fut: Future<Output = CatalogResult<T>> + Send,
    {
        let inner = Arc::clone(&self.inner);
        self.handle
            .run(async move { f(inner).await })
            .await
            .map_err(|e| CatalogError::External(format!("Failed to execute {op}: {e}")))?
    }

    async fn run_write<T, F, Fut>(&self, op: &'static str, f: F) -> CatalogResult<T>
    where
        T: Send + 'static,
        F: FnOnce(Arc<P>) -> Fut + Send + 'static,
        Fut: Future<Output = CatalogResult<T>> + Send,
    {
        let inner = Arc::clone(&self.inner);
        self.handle
            .spawn_detached(async move { f(inner).await })
            .await
            .map_err(|e| CatalogError::External(format!("Failed to execute {op}: {e}")))?
    }

    async fn run_commit<T, F, Fut>(&self, f: F) -> CatalogResult<T>
    where
        T: Send + 'static,
        F: FnOnce(Arc<P>) -> Fut + Send + 'static,
        Fut: Future<Output = CatalogResult<T>> + Send,
    {
        let inner = Arc::clone(&self.inner);
        self.handle
            .spawn_detached(async move { f(inner).await })
            .await
            .map_err(|error| CatalogError::CommitStateUnknown(error.to_string().into()))?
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

    async fn reserve_managed_table_location(
        &self,
        database: &Namespace,
        table: &str,
        location: &str,
        local_dir: Option<&std::path::Path>,
        reserve: bool,
    ) -> CatalogResult<Option<sail_common_datafusion::catalog::ManagedLocationReservation>> {
        self.inner
            .reserve_managed_table_location(database, table, location, local_dir, reserve)
            .await
    }

    fn case_insensitive_identifiers(&self) -> bool {
        self.inner.case_insensitive_identifiers()
    }

    fn vended_credentials_enabled(&self) -> bool {
        self.inner.vended_credentials_enabled()
    }

    async fn create_database(
        &self,
        database: &Namespace,
        options: CreateDatabaseOptions,
    ) -> CatalogResult<DatabaseStatus> {
        let database = database.clone();
        self.run_write("create_database", move |inner| async move {
            inner.create_database(&database, options).await
        })
        .await
    }

    async fn get_database(&self, database: &Namespace) -> CatalogResult<DatabaseStatus> {
        let database = database.clone();
        self.run_read("get_database", move |inner| async move {
            inner.get_database(&database).await
        })
        .await
    }

    async fn list_databases(
        &self,
        prefix: Option<&Namespace>,
    ) -> CatalogResult<Vec<DatabaseStatus>> {
        let prefix = prefix.cloned();
        self.run_read("list_databases", move |inner| async move {
            inner.list_databases(prefix.as_ref()).await
        })
        .await
    }

    async fn find_databases_for_case_insensitive_lookup(
        &self,
        target: &Namespace,
    ) -> CatalogResult<Option<Vec<DatabaseStatus>>> {
        let target = target.clone();
        self.run_read(
            "find_databases_for_case_insensitive_lookup",
            move |inner| async move {
                inner
                    .find_databases_for_case_insensitive_lookup(&target)
                    .await
            },
        )
        .await
    }

    async fn find_database_prefixes_for_case_insensitive_lookup(
        &self,
        prefix: &Namespace,
    ) -> CatalogResult<Option<Vec<Namespace>>> {
        let prefix = prefix.clone();
        self.run_read(
            "find_database_prefixes_for_case_insensitive_lookup",
            move |inner| async move {
                inner
                    .find_database_prefixes_for_case_insensitive_lookup(&prefix)
                    .await
            },
        )
        .await
    }

    async fn drop_database(
        &self,
        database: &Namespace,
        options: DropDatabaseOptions,
    ) -> CatalogResult<()> {
        let database = database.clone();
        self.run_write("drop_database", move |inner| async move {
            inner.drop_database(&database, options).await
        })
        .await
    }

    async fn alter_database(
        &self,
        database: &Namespace,
        options: AlterDatabaseOptions,
    ) -> CatalogResult<()> {
        let database = database.clone();
        self.run_commit(move |inner| async move { inner.alter_database(&database, options).await })
            .await
    }

    async fn create_table(
        &self,
        database: &Namespace,
        table: &str,
        options: CreateTableOptions,
    ) -> CatalogResult<TableStatus> {
        let database = database.clone();
        let table = table.to_string();
        if options.mode.is_replace() {
            self.run_commit(move |inner| async move {
                inner.create_table(&database, &table, options).await
            })
            .await
        } else {
            self.run_write("create_table", move |inner| async move {
                inner.create_table(&database, &table, options).await
            })
            .await
        }
    }

    async fn create_table_with_credentials(
        &self,
        database: &Namespace,
        table: &str,
        options: CreateTableOptions,
    ) -> CatalogResult<(TableStatus, TableStorageCredentialsUpdate)> {
        let database = database.clone();
        let table = table.to_string();
        if options.mode.is_replace() {
            self.run_commit(move |inner| async move {
                inner
                    .create_table_with_credentials(&database, &table, options)
                    .await
            })
            .await
        } else {
            self.run_write("create_table_with_credentials", move |inner| async move {
                inner
                    .create_table_with_credentials(&database, &table, options)
                    .await
            })
            .await
        }
    }

    async fn check_register_iceberg_table_supported(&self) -> CatalogResult<()> {
        self.run_read(
            "check_register_iceberg_table_supported",
            move |inner| async move { inner.check_register_iceberg_table_supported().await },
        )
        .await
    }

    async fn register_iceberg_table(
        &self,
        database: &Namespace,
        table: &str,
        metadata_file: &str,
    ) -> CatalogResult<Option<RegisteredIcebergSnapshot>> {
        let database = database.clone();
        let table = table.to_owned();
        let metadata_file = metadata_file.to_owned();
        self.run_commit(move |inner| async move {
            inner
                .register_iceberg_table(&database, &table, &metadata_file)
                .await
        })
        .await
    }

    async fn unregister_iceberg_table(
        &self,
        database: &Namespace,
        table: &str,
    ) -> CatalogResult<UnregisteredIcebergTable> {
        let database = database.clone();
        let table = table.to_owned();
        self.run_commit(move |inner| async move {
            inner.unregister_iceberg_table(&database, &table).await
        })
        .await
    }

    async fn register_staged_delta_table(
        &self,
        database: &Namespace,
        table: &str,
        request: RegisterStagedDeltaTableRequest,
    ) -> CatalogResult<TableStatus> {
        let database = database.clone();
        let table = table.to_string();
        self.run_commit(move |inner| async move {
            inner
                .register_staged_delta_table(&database, &table, request)
                .await
        })
        .await
    }

    async fn prepare_delta_in_place_replace(
        &self,
        database: &Namespace,
        table: &str,
        request: DeltaInPlaceReplaceRequest,
    ) -> CatalogResult<Option<DeltaInPlaceReplacePlan>> {
        let database = database.clone();
        let table = table.to_string();
        self.run_write("prepare_delta_in_place_replace", move |inner| async move {
            inner
                .prepare_delta_in_place_replace(&database, &table, request)
                .await
        })
        .await
    }

    async fn stage_table_replacement(
        &self,
        database: &Namespace,
        table: &str,
        options: StageTableOptions,
    ) -> CatalogResult<Option<StagedTableReplacement>> {
        let database = database.clone();
        let table = table.to_string();
        self.run_write("stage_table_replacement", move |inner| async move {
            inner
                .stage_table_replacement(&database, &table, options)
                .await
        })
        .await
    }

    async fn publish_iceberg_table(
        &self,
        database: &Namespace,
        table: &str,
        request: PublishIcebergTableRequest,
    ) -> CatalogResult<()> {
        let database = database.clone();
        let table = table.to_string();
        self.run_commit(move |inner| async move {
            inner
                .publish_iceberg_table(&database, &table, request)
                .await
        })
        .await
    }

    async fn publish_table_replacement(
        &self,
        replacement: sail_common_datafusion::catalog::TableReplacement,
        publication: crate::provider::TablePublication,
    ) -> CatalogResult<()> {
        self.run_commit(move |inner| async move {
            inner
                .publish_table_replacement(replacement, publication)
                .await
        })
        .await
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
        let database = database.clone();
        let table = table.to_string();
        self.run_read("get_lakehouse_table", move |inner| async move {
            inner.get_lakehouse_table(&database, &table, request).await
        })
        .await
    }

    async fn resolve_lakehouse_table(
        &self,
        database: &Namespace,
        table: &str,
        status: &TableStatus,
        request: ResolveLakehouseTableRequest,
    ) -> CatalogResult<LakehouseResolvedTable> {
        let database = database.clone();
        let table = table.to_string();
        let status = status.clone();
        self.run_read("resolve_lakehouse_table", move |inner| async move {
            inner
                .resolve_lakehouse_table(&database, &table, &status, request)
                .await
        })
        .await
    }

    async fn plan_lakehouse_create(
        &self,
        database: &Namespace,
        table: &str,
        request: LakehouseCreateRequest,
    ) -> CatalogResult<LakehouseCreatePlan> {
        let database = database.clone();
        let table = table.to_string();
        self.run_write("plan_lakehouse_create", move |inner| async move {
            inner
                .plan_lakehouse_create(&database, &table, request)
                .await
        })
        .await
    }

    async fn begin_table_access(
        &self,
        database: &Namespace,
        table: &str,
        request: BeginTableAccessRequest,
    ) -> CatalogResult<TableAccessSession> {
        let database = database.clone();
        let table = table.to_string();
        self.run_write("begin_table_access", move |inner| async move {
            inner.begin_table_access(&database, &table, request).await
        })
        .await
    }

    async fn get_table_storage_credentials(
        &self,
        database: &Namespace,
        table: &str,
        request: TableStorageCredentialsRequest,
    ) -> CatalogResult<Option<TableStorageCredentials>> {
        let database = database.clone();
        let table = table.to_string();
        self.run_read("get_table_storage_credentials", move |inner| async move {
            inner
                .get_table_storage_credentials(&database, &table, request)
                .await
        })
        .await
    }

    async fn plan_lakehouse_scan(
        &self,
        database: &Namespace,
        table: &str,
        request: LakehouseScanPlanningRequest,
    ) -> CatalogResult<LakehouseScanPlanningResponse> {
        let database = database.clone();
        let table = table.to_string();
        self.run_read("plan_lakehouse_scan", move |inner| async move {
            inner.plan_lakehouse_scan(&database, &table, request).await
        })
        .await
    }

    async fn commit_lakehouse_table(
        &self,
        database: &Namespace,
        table: &str,
        request: LakehouseCommitRequest,
    ) -> CatalogResult<LakehouseCommitOutcome> {
        let database = database.clone();
        let table = table.to_string();
        self.run_write("commit_lakehouse_table", move |inner| async move {
            inner
                .commit_lakehouse_table(&database, &table, request)
                .await
        })
        .await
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
            .spawn_detached(
                async move { inner.commit_delta_table(&database, &table, commit).await },
            )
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
        let database = database.clone();
        let table = table.to_string();
        self.run_read("get_delta_ratified_commits", move |inner| async move {
            inner
                .get_delta_ratified_commits(&database, &table, request)
                .await
        })
        .await
    }

    async fn sync_delta_table_metadata(
        &self,
        database: &Namespace,
        table: &str,
        sync: DeltaCatalogMetadataSync,
    ) -> CatalogResult<bool> {
        let database = database.clone();
        let table = table.to_string();
        self.run_write("sync_delta_table_metadata", move |inner| async move {
            inner
                .sync_delta_table_metadata(&database, &table, sync)
                .await
        })
        .await
    }

    fn tracks_file_partitions(&self) -> bool {
        self.inner.tracks_file_partitions()
    }

    async fn list_file_partitions(
        &self,
        database: &Namespace,
        table: &str,
        partition_values: &[Option<String>],
    ) -> CatalogResult<Option<Vec<super::CatalogFilePartition>>> {
        let database = database.clone();
        let table = table.to_string();
        let partition_values = partition_values.to_vec();
        self.run_read("list_file_partitions", move |inner| async move {
            inner
                .list_file_partitions(&database, &table, &partition_values)
                .await
        })
        .await
    }

    async fn create_file_partitions(
        &self,
        database: &Namespace,
        table: &str,
        partitions: Vec<super::CreateFilePartitionOptions>,
        if_not_exists: bool,
    ) -> CatalogResult<()> {
        let database = database.clone();
        let table = table.to_string();
        self.run_write("create_file_partitions", move |inner| async move {
            inner
                .create_file_partitions(&database, &table, partitions, if_not_exists)
                .await
        })
        .await
    }

    async fn drop_file_partitions(
        &self,
        database: &Namespace,
        table: &str,
        partition_values: Vec<Vec<String>>,
        if_exists: bool,
    ) -> CatalogResult<()> {
        let database = database.clone();
        let table = table.to_string();
        self.run_write("drop_file_partitions", move |inner| async move {
            inner
                .drop_file_partitions(&database, &table, partition_values, if_exists)
                .await
        })
        .await
    }

    async fn get_table(&self, database: &Namespace, table: &str) -> CatalogResult<TableStatus> {
        let database = database.clone();
        let table = table.to_string();
        self.run_read("get_table", move |inner| async move {
            inner.get_table(&database, &table).await
        })
        .await
    }

    async fn list_tables(&self, database: &Namespace) -> CatalogResult<Vec<TableStatus>> {
        let database = database.clone();
        self.run_read("list_tables", move |inner| async move {
            inner.list_tables(&database).await
        })
        .await
    }

    async fn list_table_and_view_names(
        &self,
        database: &Namespace,
    ) -> CatalogResult<Option<TableAndViewNames>> {
        let database = database.clone();
        self.run_read("list_table_and_view_names", move |inner| async move {
            inner.list_table_and_view_names(&database).await
        })
        .await
    }

    async fn list_tables_for_case_insensitive_lookup(
        &self,
        database: &Namespace,
        table: &str,
    ) -> CatalogResult<Vec<TableStatus>> {
        let database = database.clone();
        let table = table.to_string();
        self.run_read(
            "list_tables_for_case_insensitive_lookup",
            move |inner| async move {
                inner
                    .list_tables_for_case_insensitive_lookup(&database, &table)
                    .await
            },
        )
        .await
    }

    async fn drop_table(
        &self,
        database: &Namespace,
        table: &str,
        options: DropTableOptions,
    ) -> CatalogResult<()> {
        let database = database.clone();
        let table = table.to_string();
        self.run_write("drop_table", move |inner| async move {
            inner.drop_table(&database, &table, options).await
        })
        .await
    }

    fn validate_alter_table(
        &self,
        format: Option<&str>,
        options: &AlterTableOptions,
    ) -> CatalogResult<()> {
        self.inner.validate_alter_table(format, options)
    }

    async fn check_rename_table_supported(&self) -> CatalogResult<()> {
        self.run_read("check_rename_table_supported", move |inner| async move {
            inner.check_rename_table_supported().await
        })
        .await
    }

    async fn rename_table(
        &self,
        database: &Namespace,
        table: &str,
        destination_database: &Namespace,
        destination_table: &str,
    ) -> CatalogResult<()> {
        let database = database.clone();
        let table = table.to_string();
        let destination_database = destination_database.clone();
        let destination_table = destination_table.to_string();
        self.run_write("rename_table", move |inner| async move {
            inner
                .rename_table(&database, &table, &destination_database, &destination_table)
                .await
        })
        .await
    }

    async fn alter_table(
        &self,
        database: &Namespace,
        table: &str,
        options: AlterTableOptions,
    ) -> CatalogResult<()> {
        let database = database.clone();
        let table = table.to_string();
        self.run_write("alter_table", move |inner| async move {
            inner.alter_table(&database, &table, options).await
        })
        .await
    }

    async fn alter_table_with_schema(
        &self,
        database: &Namespace,
        table: &str,
        options: AlterTableOptions,
        schema: SchemaRef,
    ) -> CatalogResult<()> {
        let database = database.clone();
        let table = table.to_string();
        self.run_write("alter_table_with_schema", move |inner| async move {
            inner
                .alter_table_with_schema(&database, &table, options, schema)
                .await
        })
        .await
    }

    async fn alter_table_atomically(
        &self,
        database: &Namespace,
        table: &str,
        options: Vec<AlterTableOptions>,
    ) -> CatalogResult<()> {
        let database = database.clone();
        let table = table.to_string();
        self.run_write("alter_table_atomically", move |inner| async move {
            inner
                .alter_table_atomically(&database, &table, options)
                .await
        })
        .await
    }

    async fn create_view(
        &self,
        database: &Namespace,
        view: &str,
        options: CreateViewOptions,
    ) -> CatalogResult<TableStatus> {
        let database = database.clone();
        let view = view.to_string();
        self.run_write("create_view", move |inner| async move {
            inner.create_view(&database, &view, options).await
        })
        .await
    }

    async fn get_view(&self, database: &Namespace, view: &str) -> CatalogResult<TableStatus> {
        let database = database.clone();
        let view = view.to_string();
        self.run_read("get_view", move |inner| async move {
            inner.get_view(&database, &view).await
        })
        .await
    }

    async fn list_views(&self, database: &Namespace) -> CatalogResult<Vec<TableStatus>> {
        let database = database.clone();
        self.run_read("list_views", move |inner| async move {
            inner.list_views(&database).await
        })
        .await
    }

    async fn drop_view(
        &self,
        database: &Namespace,
        view: &str,
        options: DropViewOptions,
    ) -> CatalogResult<()> {
        let database = database.clone();
        let view = view.to_string();
        self.run_write("drop_view", move |inner| async move {
            inner.drop_view(&database, &view, options).await
        })
        .await
    }

    async fn check_rename_view_supported(&self) -> CatalogResult<()> {
        self.run_read("check_rename_view_supported", move |inner| async move {
            inner.check_rename_view_supported().await
        })
        .await
    }

    async fn rename_view(
        &self,
        database: &Namespace,
        view: &str,
        destination_database: &Namespace,
        destination_view: &str,
    ) -> CatalogResult<()> {
        let database = database.clone();
        let view = view.to_string();
        let destination_database = destination_database.clone();
        let destination_view = destination_view.to_string();
        self.run_commit(move |inner| async move {
            inner
                .rename_view(&database, &view, &destination_database, &destination_view)
                .await
        })
        .await
    }

    async fn check_register_iceberg_view_supported(&self) -> CatalogResult<()> {
        self.run_read(
            "check_register_iceberg_view_supported",
            move |inner| async move { inner.check_register_iceberg_view_supported().await },
        )
        .await
    }

    async fn register_iceberg_view(
        &self,
        database: &Namespace,
        view: &str,
        metadata_file: &str,
    ) -> CatalogResult<TableStatus> {
        let database = database.clone();
        let view = view.to_owned();
        let metadata_file = metadata_file.to_owned();
        self.run_commit(move |inner| async move {
            inner
                .register_iceberg_view(&database, &view, &metadata_file)
                .await
        })
        .await
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    struct DummySessionLocalCatalog {
        session_local: bool,
        vended_credentials: bool,
    }

    #[async_trait::async_trait]
    impl CatalogProvider for DummySessionLocalCatalog {
        fn get_name(&self) -> &str {
            "dummy"
        }

        fn is_session_local(&self) -> bool {
            self.session_local
        }

        fn vended_credentials_enabled(&self) -> bool {
            self.vended_credentials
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
            || {
                Ok(DummySessionLocalCatalog {
                    session_local: true,
                    vended_credentials: false,
                })
            },
            handle.clone(),
        )?;
        assert!(local.is_session_local());
        assert!(!local.vended_credentials_enabled());
        let shared = RuntimeAwareCatalogProvider::try_new(
            || {
                Ok(DummySessionLocalCatalog {
                    session_local: false,
                    vended_credentials: true,
                })
            },
            handle,
        )?;
        assert!(!shared.is_session_local());
        assert!(shared.vended_credentials_enabled());
        Ok(())
    }

    struct BlockingCreateCatalog {
        started: Arc<tokio::sync::Notify>,
        proceed: Arc<tokio::sync::Notify>,
        completed: Arc<tokio::sync::Notify>,
    }

    #[async_trait::async_trait]
    impl CatalogProvider for BlockingCreateCatalog {
        fn get_name(&self) -> &str {
            "blocking"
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

        async fn alter_database(
            &self,
            _database: &Namespace,
            _options: AlterDatabaseOptions,
        ) -> CatalogResult<()> {
            self.started.notify_one();
            self.proceed.notified().await;
            self.completed.notify_one();
            Ok(())
        }

        async fn create_table(
            &self,
            database: &Namespace,
            table: &str,
            _options: CreateTableOptions,
        ) -> CatalogResult<TableStatus> {
            self.started.notify_one();
            self.proceed.notified().await;
            self.completed.notify_one();
            Ok(TableStatus {
                catalog: Some("blocking".to_string()),
                database: database.clone().into(),
                name: table.to_string(),
                kind: sail_common_datafusion::catalog::TableKind::Table {
                    columns: vec![],
                    comment: None,
                    constraints: vec![],
                    location: None,
                    format: "parquet".to_string(),
                    partition_by: vec![],
                    sort_by: vec![],
                    bucket_by: None,
                    properties: vec![],
                    is_external: false,
                },
                catalog_metadata: vec![],
            })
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

    fn test_create_options(mode: crate::provider::CreateTableMode) -> CreateTableOptions {
        CreateTableOptions {
            columns: vec![],
            comment: None,
            constraints: vec![],
            location: None,
            format: "parquet".to_string(),
            partition_by: vec![],
            sort_by: vec![],
            bucket_by: None,
            cluster_by: None,
            mode,
            properties: vec![],
            is_external: false,
            is_write_precondition: false,
        }
    }

    #[tokio::test]
    async fn test_create_table_with_credentials_replace_is_cancel_safe_commit() -> CatalogResult<()>
    {
        let ns = Namespace::try_from(vec!["db"])?;

        // 1. Dropping the caller future during replace still runs detached commit to completion.
        let started = Arc::new(tokio::sync::Notify::new());
        let proceed = Arc::new(tokio::sync::Notify::new());
        let completed = Arc::new(tokio::sync::Notify::new());
        let started_c = Arc::clone(&started);
        let proceed_c = Arc::clone(&proceed);
        let completed_c = Arc::clone(&completed);
        let provider = RuntimeAwareCatalogProvider::try_new(
            move || {
                Ok(BlockingCreateCatalog {
                    started: started_c,
                    proceed: proceed_c,
                    completed: completed_c,
                })
            },
            Handle::current(),
        )?;
        let mut fut = Box::pin(provider.create_table_with_credentials(
            &ns,
            "tbl",
            test_create_options(crate::provider::CreateTableMode::CreateOrReplace),
        ));
        tokio::select! {
            _ = &mut fut => return Err(CatalogError::Internal("unexpected early completion".to_string())),
            () = started.notified() => {}
        }
        drop(fut);
        proceed.notify_one();
        completed.notified().await;

        // 2. Runtime task cancellation maps `is_replace()` modes to `CommitStateUnknown`,
        //    whereas non-replace `Create` maps to `External`.
        let replace_rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(1)
            .enable_all()
            .build()
            .map_err(|e| CatalogError::Internal(e.to_string()))?;
        let started = Arc::new(tokio::sync::Notify::new());
        let proceed = Arc::new(tokio::sync::Notify::new());
        let completed = Arc::new(tokio::sync::Notify::new());
        let started_c = Arc::clone(&started);
        let replace_provider = RuntimeAwareCatalogProvider::try_new(
            move || {
                Ok(BlockingCreateCatalog {
                    started: started_c,
                    proceed,
                    completed,
                })
            },
            replace_rt.handle().clone(),
        )?;
        let replace_task = tokio::spawn({
            let ns = ns.clone();
            async move {
                replace_provider
                    .create_table_with_credentials(
                        &ns,
                        "tbl",
                        test_create_options(crate::provider::CreateTableMode::Replace),
                    )
                    .await
            }
        });
        started.notified().await;
        replace_rt.shutdown_background();
        let replace_res = replace_task
            .await
            .map_err(|e| CatalogError::Internal(e.to_string()))?;
        assert!(matches!(
            replace_res,
            Err(CatalogError::CommitStateUnknown(_))
        ));

        let create_rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(1)
            .enable_all()
            .build()
            .map_err(|e| CatalogError::Internal(e.to_string()))?;
        let started = Arc::new(tokio::sync::Notify::new());
        let proceed = Arc::new(tokio::sync::Notify::new());
        let completed = Arc::new(tokio::sync::Notify::new());
        let started_c = Arc::clone(&started);
        let create_provider = RuntimeAwareCatalogProvider::try_new(
            move || {
                Ok(BlockingCreateCatalog {
                    started: started_c,
                    proceed,
                    completed,
                })
            },
            create_rt.handle().clone(),
        )?;
        let create_task = tokio::spawn(async move {
            create_provider
                .create_table_with_credentials(
                    &ns,
                    "tbl",
                    test_create_options(crate::provider::CreateTableMode::Create),
                )
                .await
        });
        started.notified().await;
        create_rt.shutdown_background();
        let create_res = create_task
            .await
            .map_err(|e| CatalogError::Internal(e.to_string()))?;
        assert!(matches!(create_res, Err(CatalogError::External(_))));

        Ok(())
    }

    #[tokio::test]
    async fn test_alter_database_is_cancel_safe_commit() -> CatalogResult<()> {
        let ns = Namespace::try_from(vec!["db"])?;
        let options = AlterDatabaseOptions::SetProperties {
            properties: vec![("k".to_string(), "v".to_string())],
        };

        // 1. Dropping the caller future still lets the detached alter_database task finish.
        let started = Arc::new(tokio::sync::Notify::new());
        let proceed = Arc::new(tokio::sync::Notify::new());
        let completed = Arc::new(tokio::sync::Notify::new());
        let started_c = Arc::clone(&started);
        let proceed_c = Arc::clone(&proceed);
        let completed_c = Arc::clone(&completed);
        let provider = RuntimeAwareCatalogProvider::try_new(
            move || {
                Ok(BlockingCreateCatalog {
                    started: started_c,
                    proceed: proceed_c,
                    completed: completed_c,
                })
            },
            Handle::current(),
        )?;
        let mut fut = Box::pin(provider.alter_database(&ns, options.clone()));
        tokio::select! {
            _ = &mut fut => return Err(CatalogError::Internal("unexpected early completion".to_string())),
            () = started.notified() => {}
        }
        drop(fut);
        proceed.notify_one();
        completed.notified().await;

        // 2. Runtime task cancellation maps alter_database to CommitStateUnknown.
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(1)
            .enable_all()
            .build()
            .map_err(|e| CatalogError::Internal(e.to_string()))?;
        let started = Arc::new(tokio::sync::Notify::new());
        let proceed = Arc::new(tokio::sync::Notify::new());
        let completed = Arc::new(tokio::sync::Notify::new());
        let started_c = Arc::clone(&started);
        let provider = RuntimeAwareCatalogProvider::try_new(
            move || {
                Ok(BlockingCreateCatalog {
                    started: started_c,
                    proceed,
                    completed,
                })
            },
            rt.handle().clone(),
        )?;
        let task = tokio::spawn(async move { provider.alter_database(&ns, options).await });
        started.notified().await;
        rt.shutdown_background();
        let res = task
            .await
            .map_err(|e| CatalogError::Internal(e.to_string()))?;
        assert!(matches!(res, Err(CatalogError::CommitStateUnknown(_))));

        Ok(())
    }
}
