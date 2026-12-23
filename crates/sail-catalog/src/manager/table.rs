// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use datafusion::arrow::datatypes::SchemaRef;
use sail_common_datafusion::catalog::delta::DeltaCatalogCommit;
use sail_common_datafusion::catalog::{TableStatus, TableStorageCredentials};

use crate::error::{CatalogError, CatalogObject, CatalogResult};
use crate::lakehouse::{
    BeginTableAccessRequest, DeltaCommitOutcome, DeltaInPlaceReplacePlan,
    DeltaInPlaceReplaceRequest, DeltaRatifiedCommitRequest, DeltaRatifiedCommitResponse,
    LakehouseCommitOutcome, LakehouseCommitRequest, LakehouseCreatePlan, LakehouseCreateRequest,
    LakehouseResolvedTable, LakehouseScanPlanningRequest, LakehouseScanPlanningResponse,
    PublishIcebergTableRequest, RegisterStagedDeltaTableRequest, ResolveLakehouseTableRequest,
    StagedTableReplacement, TableAccessSession, TableStorageCredentialsRequest,
    TableStorageCredentialsUpdate,
};
use crate::manager::CatalogManager;
use crate::provider::{
    AlterTableOptions, CatalogProvider, CatalogProviderPortExt, CreateTableMetadataRequirement,
    CreateTableOptions, DropTableOptions, MultiTableCommitOutcome, MultiTableCommitRequest,
    Namespace, RegisteredIcebergSnapshot, StageTableOptions,
};
use crate::utils::match_pattern;

fn owned_table<T: AsRef<str>>(table: &[T]) -> Vec<String> {
    table.iter().map(|part| part.as_ref().to_string()).collect()
}

#[derive(Debug, Clone, Eq, PartialEq)]
pub struct ResolvedCatalogTableReference {
    catalog: Arc<str>,
    database: Namespace,
    table: Arc<str>,
}

impl ResolvedCatalogTableReference {
    pub fn into_parts(self) -> Vec<String> {
        let mut parts = vec![self.catalog.to_string()];
        parts.extend(Vec::<String>::from(self.database));
        parts.push(self.table.to_string());
        parts
    }

    pub fn catalog(&self) -> &str {
        &self.catalog
    }

    pub(crate) fn database(&self) -> &Namespace {
        &self.database
    }

    pub(crate) fn table(&self) -> &str {
        &self.table
    }
}

impl CatalogManager {
    /// Returns the session-local catalog provider for `catalog`, if that catalog is
    /// session-local (see [`CatalogProvider::is_session_local`]).
    pub fn session_local_catalog_provider(
        &self,
        catalog: &str,
    ) -> CatalogResult<Option<Arc<dyn CatalogProvider>>> {
        let provider = self.state()?.get_catalog(catalog)?;
        Ok(provider.is_session_local().then_some(provider))
    }

    /// Returns whether `provider` is the exact catalog instance registered under `catalog` in
    /// this session.
    pub fn is_same_catalog_provider(
        &self,
        catalog: &str,
        provider: &Arc<dyn CatalogProvider>,
    ) -> CatalogResult<bool> {
        let state = self.state()?;
        Ok(state
            .catalogs
            .get(catalog)
            .is_some_and(|current| Arc::ptr_eq(current, provider)))
    }

    /// In the delta namespace, an unqualified file name can also be a table name.
    pub async fn delta_table_path<'a, T: AsRef<str>>(
        &self,
        name: &'a [T],
    ) -> CatalogResult<Option<&'a str>> {
        self.format_table_path(name, "delta").await
    }

    pub async fn format_table_path<'a, T: AsRef<str>>(
        &self,
        name: &'a [T],
        expected_format: &str,
    ) -> CatalogResult<Option<&'a str>> {
        let [format, path] = name else {
            return Ok(None);
        };
        if !format.as_ref().eq_ignore_ascii_case(expected_format) {
            return Ok(None);
        }
        let path = path.as_ref();
        if std::path::Path::new(path).is_absolute()
            || path.contains(":/")
            || path.starts_with("./")
            || path.starts_with("../")
        {
            return Ok(Some(path));
        }
        match self
            .get_database_by_qualifier(std::slice::from_ref(format))
            .await
        {
            Ok(_) => Ok(None),
            Err(CatalogError::NotFound(_, _)) => Ok(Some(path)),
            Err(error) => Err(error),
        }
    }

    pub fn has_lakehouse_capability<T: AsRef<str>>(
        &self,
        table: &[T],
        capability: crate::lakehouse::LakehouseCapability,
    ) -> CatalogResult<bool> {
        let (provider, _, _) = self.resolve_object(table)?;
        Ok(provider.ports().capabilities().contains(&capability))
    }

    pub fn has_delta_ratified<T: AsRef<str>>(&self, table: &[T]) -> CatalogResult<bool> {
        let (provider, _, _) = self.resolve_object(table)?;
        Ok(provider.ports().has_delta_ratified())
    }

    pub fn supports_iceberg_table_display<T: AsRef<str>>(
        &self,
        table: &[T],
    ) -> CatalogResult<bool> {
        let (provider, _, _) = self.resolve_object(table)?;
        Ok(provider.ports().supports_iceberg_table_display())
    }

    pub fn supports_iceberg_snapshot_properties<T: AsRef<str>>(
        &self,
        table: &[T],
    ) -> CatalogResult<bool> {
        let (provider, _, _) = self.resolve_object(table)?;
        Ok(provider.ports().supports_iceberg_snapshot_properties())
    }

    pub fn supports_iceberg_pointer_gc<T: AsRef<str>>(&self, table: &[T]) -> CatalogResult<bool> {
        let (provider, _, _) = self.resolve_object(table)?;
        Ok(provider.ports().supports_iceberg_pointer_gc())
    }

    pub async fn commit_multi_table_transaction(
        &self,
        catalog: &str,
        request: MultiTableCommitRequest,
    ) -> CatalogResult<MultiTableCommitOutcome> {
        let provider = self.state()?.get_catalog(catalog)?;
        provider
            .commit_multi_table_transaction_via_port(request)
            .await
    }

    pub(crate) fn resolve_rename_target(
        &self,
        table: &[String],
        destination: &[String],
    ) -> CatalogResult<(
        Arc<dyn CatalogProvider>,
        ResolvedCatalogTableReference,
        ResolvedCatalogTableReference,
    )> {
        let state = self.state()?;
        let (catalog, database, name) = state.resolve_object_reference(table)?;
        let provider = state.get_catalog(&catalog)?;
        let (target_catalog, target_provider, target_database, target_name) = match destination {
            [] => {
                return Err(CatalogError::InvalidArgument(
                    "Empty rename destination".into(),
                ));
            }
            [target_name] => (
                catalog.clone(),
                provider.clone(),
                database.clone(),
                Arc::from(target_name.as_str()),
            ),
            [first, ..] if state.catalogs.contains_key(first.as_str()) => {
                let (target_catalog, target_database, target_name) =
                    state.resolve_object_reference(destination)?;
                let target_provider = state.get_catalog(&target_catalog)?;
                (
                    target_catalog,
                    target_provider,
                    target_database,
                    target_name,
                )
            }
            [namespace @ .., target_name] => (
                catalog.clone(),
                provider.clone(),
                crate::provider::Namespace::try_from(namespace)?,
                Arc::from(target_name.as_str()),
            ),
        };
        if provider.get_name() != target_provider.get_name() {
            return Err(CatalogError::NotSupported(
                "Cannot rename a table across catalogs".into(),
            ));
        }
        let source = ResolvedCatalogTableReference {
            catalog,
            database,
            table: name,
        };
        let target = ResolvedCatalogTableReference {
            catalog: target_catalog,
            database: target_database,
            table: target_name,
        };
        Ok((provider, source, target))
    }

    pub async fn rename_table(
        &self,
        table: &[String],
        destination: &[String],
    ) -> CatalogResult<()> {
        let (provider, source, target) = self.resolve_rename_target(table, destination)?;
        provider
            .rename_table(
                &source.database,
                &source.table,
                &target.database,
                &target.table,
            )
            .await
    }

    pub async fn create_table<T: AsRef<str>>(
        &self,
        table: &[T],
        options: CreateTableOptions,
    ) -> CatalogResult<TableStatus> {
        let (provider, database, table) = self.resolve_object(table)?;
        provider.create_table(&database, &table, options).await
    }

    pub async fn create_table_with_credentials<T: AsRef<str>>(
        &self,
        table: &[T],
        options: CreateTableOptions,
    ) -> CatalogResult<(TableStatus, TableStorageCredentialsUpdate)> {
        let (provider, database, table) = self.resolve_object(table)?;
        provider
            .create_table_with_credentials_via_port(&database, &table, options)
            .await
    }

    pub async fn publish_iceberg_table<T: AsRef<str>>(
        &self,
        table: &[T],
        request: PublishIcebergTableRequest,
    ) -> CatalogResult<()> {
        let (provider, database, table) = self.resolve_object(table)?;
        provider
            .publish_iceberg_table_via_port(&database, &table, request)
            .await
    }

    pub async fn register_iceberg_table(
        &self,
        table: &[String],
        metadata_file: &str,
    ) -> CatalogResult<Option<RegisteredIcebergSnapshot>> {
        let (provider, database, table) = self.resolve_object(table)?;
        provider
            .register_iceberg_table_via_port(&database, &table, metadata_file)
            .await
    }

    pub async fn register_staged_delta_table<T: AsRef<str>>(
        &self,
        table: &[T],
        request: RegisterStagedDeltaTableRequest,
    ) -> CatalogResult<TableStatus> {
        let (provider, database, name) = self.resolve_object(table)?;
        provider
            .register_staged_delta_table_via_port(&database, &name, request)
            .await
    }

    pub async fn prepare_delta_in_place_replace<T: AsRef<str>>(
        &self,
        table: &[T],
        request: DeltaInPlaceReplaceRequest,
    ) -> CatalogResult<Option<DeltaInPlaceReplacePlan>> {
        let (provider, database, name) = self.resolve_object(table)?;
        provider
            .prepare_delta_in_place_replace_via_port(&database, &name, request)
            .await
    }

    pub async fn stage_table_replacement<T: AsRef<str>>(
        &self,
        table: &[T],
        options: impl Into<StageTableOptions>,
    ) -> CatalogResult<Option<StagedTableReplacement>> {
        let (provider, database, table) = self.resolve_object(table)?;
        provider
            .stage_table_replacement_via_port(&database, &table, options.into())
            .await
    }

    pub async fn publish_table_replacement(
        &self,
        replacement: sail_common_datafusion::catalog::TableReplacement,
        publication: crate::provider::TablePublication,
    ) -> CatalogResult<()> {
        let (provider, _, _) = self.resolve_object(&replacement.catalog_table)?;
        provider
            .publish_table_replacement_via_port(replacement, publication)
            .await
    }

    pub fn create_table_metadata_requirement<T: AsRef<str>>(
        &self,
        table: &[T],
        options: &CreateTableOptions,
    ) -> CatalogResult<CreateTableMetadataRequirement> {
        let (provider, _, _) = self.resolve_object(table)?;
        provider.create_table_metadata_requirement_via_port(options)
    }

    pub fn tracks_file_partitions<T: AsRef<str>>(&self, table: &[T]) -> CatalogResult<bool> {
        let (provider, _, _) = self.resolve_object(table)?;
        Ok(provider.ports().tracks_file_partitions())
    }

    pub async fn list_file_partitions<T: AsRef<str>>(
        &self,
        table: &[T],
        partition_values: &[Option<String>],
    ) -> CatalogResult<Option<Vec<crate::provider::CatalogFilePartition>>> {
        let (provider, database, table) = self.resolve_object(table)?;
        provider
            .list_file_partitions_via_port(&database, &table, partition_values)
            .await
    }

    pub async fn create_file_partitions<T: AsRef<str>>(
        &self,
        table: &[T],
        partitions: Vec<crate::provider::CreateFilePartitionOptions>,
        if_not_exists: bool,
    ) -> CatalogResult<()> {
        let (provider, database, table) = self.resolve_object(table)?;
        provider
            .create_file_partitions_via_port(&database, &table, partitions, if_not_exists)
            .await
    }

    pub async fn drop_file_partitions<T: AsRef<str>>(
        &self,
        table: &[T],
        partition_values: Vec<Vec<String>>,
        if_exists: bool,
    ) -> CatalogResult<()> {
        let (provider, database, table) = self.resolve_object(table)?;
        provider
            .drop_file_partitions_via_port(&database, &table, partition_values, if_exists)
            .await
    }

    pub async fn get_table<T: AsRef<str>>(&self, table: &[T]) -> CatalogResult<TableStatus> {
        let (provider, database, table) = self.resolve_object(table)?;
        provider.get_table(&database, &table).await
    }

    /// Resolves a table reference using `catalog` when no registered catalog is named.
    pub fn resolve_table_reference_with_default_catalog<T: AsRef<str>>(
        &self,
        catalog: &str,
        table: &[T],
    ) -> CatalogResult<ResolvedCatalogTableReference> {
        let state = self.state()?;
        let (catalog, database, table) =
            state.resolve_object_reference_with_default_catalog(catalog, table)?;
        state.get_catalog(&catalog)?;
        Ok(ResolvedCatalogTableReference {
            catalog,
            database,
            table,
        })
    }

    pub async fn get_table_by_reference(
        &self,
        reference: &ResolvedCatalogTableReference,
    ) -> CatalogResult<TableStatus> {
        let provider = self.state()?.get_catalog(&reference.catalog)?;
        provider
            .get_table(&reference.database, &reference.table)
            .await
    }

    /// Like [`Self::get_lakehouse_table`], but only returns the lakehouse resolution.
    pub async fn resolve_lakehouse_table<T: AsRef<str>>(
        &self,
        table: &[T],
        request: ResolveLakehouseTableRequest,
    ) -> CatalogResult<LakehouseResolvedTable> {
        let (_, resolved) = self.get_lakehouse_table(table, request).await?;
        Ok(resolved)
    }

    /// Like [`Self::resolve_lakehouse_table`], but for a table whose status is known.
    pub async fn resolve_lakehouse_table_status<T: AsRef<str>>(
        &self,
        table: &[T],
        status: &TableStatus,
        operation: sail_common_datafusion::catalog::LakehouseOperation,
    ) -> CatalogResult<LakehouseResolvedTable> {
        let (provider, database, name) = self.resolve_object(table)?;
        let request = ResolveLakehouseTableRequest {
            catalog_table: owned_table(table),
            operation,
            requested_format: None,
            options: vec![],
        };
        provider
            .resolve_lakehouse_table_via_port(&database, &name, status, request)
            .await
    }

    pub async fn plan_lakehouse_create<T: AsRef<str>>(
        &self,
        table: &[T],
        request: LakehouseCreateRequest,
    ) -> CatalogResult<LakehouseCreatePlan> {
        let (provider, database, name) = self.resolve_object(table)?;
        provider
            .plan_lakehouse_create_via_port(&database, &name, request)
            .await
    }

    pub async fn begin_table_access<T: AsRef<str>>(
        &self,
        table: &[T],
        request: BeginTableAccessRequest,
    ) -> CatalogResult<TableAccessSession> {
        let (provider, database, name) = self.resolve_object(table)?;
        provider
            .begin_table_access_via_port(&database, &name, request)
            .await
    }

    pub async fn get_table_storage_credentials<T: AsRef<str>>(
        &self,
        table: &[T],
        request: TableStorageCredentialsRequest,
    ) -> CatalogResult<Option<TableStorageCredentials>> {
        let (provider, database, name) = self.resolve_object(table)?;
        if !provider.ports().vended_credentials_enabled() {
            return Ok(None);
        }
        provider
            .get_table_storage_credentials_via_port(&database, &name, request)
            .await
    }

    pub async fn plan_lakehouse_scan<T: AsRef<str>>(
        &self,
        table: &[T],
        request: LakehouseScanPlanningRequest,
    ) -> CatalogResult<LakehouseScanPlanningResponse> {
        let (provider, database, name) = self.resolve_object(table)?;
        provider
            .plan_lakehouse_scan_via_port(&database, &name, request)
            .await
    }

    pub async fn list_tables<T: AsRef<str>>(
        &self,
        database: &[T],
        pattern: Option<&str>,
    ) -> CatalogResult<Vec<TableStatus>> {
        let (provider, database) = if database.is_empty() {
            self.resolve_default_database()?
        } else {
            self.resolve_database(database)?
        };
        Ok(provider
            .list_tables(&database)
            .await?
            .into_iter()
            .filter(|x| match_pattern(&x.name, pattern))
            .collect())
    }

    pub async fn list_tables_and_views<T: AsRef<str>>(
        &self,
        database: &[T],
        pattern: Option<&str>,
    ) -> CatalogResult<Vec<TableStatus>> {
        // Spark *global* temporary views should be put in the "global temporary" database, and they will be
        // included in the output if the database name matches.
        let mut output = if self.state()?.is_global_temporary_view_database(database) {
            self.list_global_temporary_views(pattern).await?
        } else {
            // Persistent views are stored separately from tables, but Spark's
            // SHOW TABLE EXTENDED includes both tables and views.
            let (tables_res, views_res) = tokio::join!(
                self.list_tables(database, pattern),
                self.list_views(database, pattern),
            );
            let mut tables = tables_res?;
            // Catalogs like OneLake and open-source Unity return NotSupported from
            // list_views; treat that as "no views" so SHOW TABLES still works there.
            let views = match views_res {
                Ok(v) => v,
                Err(CatalogError::NotSupported(_)) | Err(CatalogError::NotFound(_, _)) => vec![],
                Err(e) => return Err(e),
            };
            tables.extend(views);
            tables
        };
        // Spark (local) temporary views are session-scoped and are not associated with a catalog.
        // We should include the temporary views in the output.
        output.extend(self.list_temporary_views(pattern).await?);
        Ok(output)
    }

    pub async fn drop_table<T: AsRef<str>>(
        &self,
        table: &[T],
        options: DropTableOptions,
    ) -> CatalogResult<()> {
        let (provider, database, table) = self.resolve_object(table)?;
        provider.drop_table(&database, &table, options).await
    }

    pub fn validate_alter_table<T: AsRef<str>>(
        &self,
        table: &[T],
        options: &AlterTableOptions,
    ) -> CatalogResult<()> {
        let (provider, _, _) = self.resolve_object(table)?;
        provider.validate_alter_table_via_port(options)
    }

    pub async fn alter_table<T: AsRef<str>>(
        &self,
        table: &[T],
        options: AlterTableOptions,
    ) -> CatalogResult<()> {
        let (provider, database, table) = self.resolve_object(table)?;
        provider.alter_table(&database, &table, options).await
    }

    pub async fn alter_table_with_schema<T: AsRef<str>>(
        &self,
        table: &[T],
        options: AlterTableOptions,
        schema: SchemaRef,
    ) -> CatalogResult<()> {
        let (provider, database, table) = self.resolve_object(table)?;
        provider
            .alter_table_with_schema_via_port(&database, &table, options, schema)
            .await
    }

    pub async fn alter_table_atomically<T: AsRef<str>>(
        &self,
        table: &[T],
        options: Vec<AlterTableOptions>,
    ) -> CatalogResult<()> {
        let (provider, database, table) = self.resolve_object(table)?;
        provider
            .alter_table_atomically_via_port(&database, &table, options)
            .await
    }

    pub async fn commit_lakehouse_table<T: AsRef<str>>(
        &self,
        table: &[T],
        request: LakehouseCommitRequest,
    ) -> CatalogResult<LakehouseCommitOutcome> {
        let (provider, database, table) = self.resolve_object(table)?;
        provider
            .commit_lakehouse_table_via_port(&database, &table, request)
            .await
    }

    pub async fn commit_delta_table<T: AsRef<str>>(
        &self,
        table: &[T],
        commit: DeltaCatalogCommit,
    ) -> CatalogResult<DeltaCommitOutcome> {
        let (provider, database, table) = self.resolve_object(table)?;
        provider
            .commit_delta_table_via_port(&database, &table, commit)
            .await
    }

    pub async fn get_delta_ratified_commits<T: AsRef<str>>(
        &self,
        table: &[T],
        request: DeltaRatifiedCommitRequest,
    ) -> CatalogResult<DeltaRatifiedCommitResponse> {
        let (provider, database, table) = self.resolve_object(table)?;
        provider
            .get_delta_ratified_commits_via_port(&database, &table, request)
            .await
    }

    /// Returns the temporary view or global temporary view named by `reference`, or `None`
    /// if `reference` does not name one (and is not in the global temporary view database).
    pub async fn find_temporary_view<T: AsRef<str>>(
        &self,
        reference: &[T],
    ) -> CatalogResult<Option<TableStatus>> {
        if let [name] = reference {
            match self.get_temporary_view(name.as_ref()).await {
                Ok(x) => return Ok(Some(x)),
                Err(CatalogError::NotFound(_, _)) => {}
                Err(e) => return Err(e),
            }
        }
        if let [x @ .., name] = reference
            && self.state()?.is_global_temporary_view_database(x)
        {
            return self
                .get_global_temporary_view(name.as_ref())
                .await
                .map(Some);
        }
        Ok(None)
    }

    pub async fn get_table_or_view<T: AsRef<str>>(
        &self,
        reference: &[T],
    ) -> CatalogResult<TableStatus> {
        if let Some(view) = self.find_temporary_view(reference).await? {
            return Ok(view);
        }
        self.get_catalog_table_or_view(reference).await
    }

    /// A permanent CREATE target and a temporary view may share a name.
    pub(crate) async fn get_catalog_table_or_view<T: AsRef<str>>(
        &self,
        reference: &[T],
    ) -> CatalogResult<TableStatus> {
        self.get_catalog_table_or_view_with(reference, self.get_table(reference), |status| status)
            .await
    }

    /// Returns a catalog table together with its lakehouse resolution, loaded from one
    /// catalog response.
    pub async fn get_lakehouse_table<T: AsRef<str>>(
        &self,
        table: &[T],
        request: ResolveLakehouseTableRequest,
    ) -> CatalogResult<(TableStatus, LakehouseResolvedTable)> {
        let (provider, database, name) = self.resolve_object(table)?;
        provider
            .get_lakehouse_table_via_port(&database, &name, request)
            .await
    }

    /// Looks up a table or view in the catalogs only, without temporary views. A catalog
    /// table also comes with its lakehouse resolution, as returned by [`Self::get_lakehouse_table`].
    pub async fn get_catalog_lakehouse_table_or_view<T: AsRef<str>>(
        &self,
        reference: &[T],
        request: ResolveLakehouseTableRequest,
    ) -> CatalogResult<(TableStatus, Option<LakehouseResolvedTable>)> {
        let table = async {
            let (status, resolved) = self.get_lakehouse_table(reference, request).await?;
            Ok((status, Some(resolved)))
        };
        self.get_catalog_table_or_view_with(reference, table, |status| (status, None))
            .await
    }

    /// Looks up the catalog table with `table`, then catalog views.
    /// Views are converted with `view`.
    async fn get_catalog_table_or_view_with<T: AsRef<str>, R>(
        &self,
        reference: &[T],
        table: impl Future<Output = CatalogResult<R>>,
        view: impl Fn(TableStatus) -> R,
    ) -> CatalogResult<R> {
        match table.await {
            Ok(x) => return Ok(x),
            Err(CatalogError::NotFound(_, _)) => {}
            Err(e) => return Err(e),
        }
        match self.get_view(reference).await {
            Ok(x) => Ok(view(x)),
            Err(CatalogError::NotFound(_, name)) => Err(CatalogError::NotFound(
                CatalogObject::Table,
                format!("[TABLE_OR_VIEW_NOT_FOUND] Table or view not found: {name}"),
            )),
            Err(CatalogError::NotSupported(_)) => Err(CatalogError::NotFound(
                CatalogObject::Table,
                format!(
                    "[TABLE_OR_VIEW_NOT_FOUND] Table or view not found: {}",
                    reference.last().map(AsRef::as_ref).unwrap_or("<unknown>")
                ),
            )),
            Err(e) => Err(e),
        }
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::sync::Arc;

    use sail_common_datafusion::catalog::{DatabaseStatus, TableStatus};

    use crate::error::CatalogResult;
    use crate::manager::{CatalogManager, CatalogManagerOptions};
    use crate::provider::{
        AlterTableOptions, CatalogProvider, CreateDatabaseOptions, CreateTableOptions,
        CreateViewOptions, DropDatabaseOptions, DropTableOptions, DropViewOptions, Namespace,
    };

    struct NamedDummyCatalog(&'static str);

    #[async_trait::async_trait]
    impl CatalogProvider for NamedDummyCatalog {
        fn get_name(&self) -> &str {
            self.0
        }

        fn is_session_local(&self) -> bool {
            true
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

    #[test]
    fn test_is_same_catalog_provider_uses_registered_catalog_name() -> CatalogResult<()> {
        let primary: Arc<dyn CatalogProvider> = Arc::new(NamedDummyCatalog("sail"));
        let aliased: Arc<dyn CatalogProvider> = Arc::new(NamedDummyCatalog("sail"));
        let manager = CatalogManager::try_new(CatalogManagerOptions {
            catalogs: HashMap::from([
                ("sail".to_string(), Arc::clone(&primary)),
                ("other".to_string(), Arc::clone(&aliased)),
            ]),
            default_catalog: "sail".to_string(),
            default_database: vec!["default".to_string()],
            global_temporary_database: vec!["global_temp".to_string()],
        })?;
        assert!(manager.is_same_catalog_provider("sail", &primary)?);
        assert!(manager.is_same_catalog_provider("other", &aliased)?);
        assert!(!manager.is_same_catalog_provider("sail", &aliased)?);
        assert!(!manager.is_same_catalog_provider("other", &primary)?);
        assert!(!manager.is_same_catalog_provider("missing", &primary)?);
        Ok(())
    }
}
