// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use datafusion::arrow::datatypes::SchemaRef;
use sail_common::utils::string::spark_case_insensitive_name_eq;
use sail_common_datafusion::catalog::delta::{DeltaCatalogCommit, DeltaCatalogMetadataSync};
use sail_common_datafusion::catalog::{TableStatus, TableStorageCredentials};
use sail_common_datafusion::extension::SessionExtensionAccessor;
use sail_object_store::VendedObjectStores;

use crate::error::{CatalogError, CatalogObject, CatalogResult};
use crate::lakehouse::{
    BeginTableAccessRequest, DeltaCommitOutcome, DeltaInPlaceReplacePlan,
    DeltaInPlaceReplaceRequest, DeltaRatifiedCommitRequest, DeltaRatifiedCommitResponse,
    LakehouseCommitOutcome, LakehouseCommitRequest, LakehouseCreatePlan, LakehouseCreateRequest,
    LakehouseResolvedTable, LakehouseScanPlanningRequest, LakehouseScanPlanningResponse,
    PublishIcebergTableMode, PublishIcebergTableRequest, RegisterStagedDeltaTableRequest,
    ResolveLakehouseTableRequest, StagedTableReplacement, TableAccessSession,
    TableStorageCredentialsRequest, TableStorageCredentialsUpdate,
};
use crate::manager::CatalogManager;
use crate::manager::case::{
    ObjectLookupKind, find_case_insensitive_object_in_provider, is_not_found_or_remote_404,
    resolve_existing_database_namespace_in_provider,
};
use crate::provider::{
    AlterTableOptions, CatalogProvider, CreateTableMetadataRequirement, CreateTableOptions,
    DropTableOptions, Namespace, RegisteredIcebergSnapshot, StageTableOptions,
    UnregisteredIcebergTable,
};
use crate::storage_credentials::{
    evict_table_storage_credentials_from_stores,
    prepare_resolved_table_storage_credentials_eviction,
};
use crate::utils::match_pattern;

fn owned_table<T: AsRef<str>>(table: &[T]) -> Vec<String> {
    table.iter().map(|part| part.as_ref().to_string()).collect()
}

async fn unregister_iceberg_table_in_provider(
    provider: &Arc<dyn CatalogProvider>,
    database: &Namespace,
    name: &str,
    resolve_ci: bool,
) -> (Namespace, String, CatalogResult<UnregisteredIcebergTable>) {
    let mut unregistered_ns = database.clone();
    let mut unregistered_name = name.to_string();
    let result = match provider.unregister_iceberg_table(database, name).await {
        Ok(unregistered) => Ok(unregistered),
        Err(err) if resolve_ci && is_not_found_or_remote_404(&err) => {
            match find_case_insensitive_object_in_provider(
                provider,
                database,
                name,
                ObjectLookupKind::TableOnly,
            )
            .await
            {
                Ok(Some(found)) if found.database != *database || found.name.as_str() != name => {
                    unregistered_ns = found.database;
                    unregistered_name = found.name;
                    provider
                        .unregister_iceberg_table(&unregistered_ns, &unregistered_name)
                        .await
                }
                Ok(_) => Err(err),
                Err(find_err) => Err(find_err),
            }
        }
        Err(e) => Err(e),
    };
    (unregistered_ns, unregistered_name, result)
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
        Ok(provider.lakehouse_capabilities().contains(&capability))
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

    pub(crate) async fn resolve_rename_in_provider(
        provider: &Arc<dyn CatalogProvider>,
        mut source: ResolvedCatalogTableReference,
        mut target: ResolvedCatalogTableReference,
        destination_is_unqualified: bool,
    ) -> CatalogResult<(ResolvedCatalogTableReference, ResolvedCatalogTableReference)> {
        provider.check_rename_table_supported().await?;
        let same_namespace = target.database == source.database;
        let found_source = find_case_insensitive_object_in_provider(
            provider,
            &source.database,
            &source.table,
            ObjectLookupKind::TableOnly,
        )
        .await?;
        let source_found = if let Some(found) = found_source {
            source.database = found.database;
            source.table = Arc::from(found.name);
            true
        } else {
            // Even when the source table does not exist, resolve a case-mismatched
            // existing database so `provider.rename_table` reports `NotFound(Table)`
            // rather than `NotFound(Database)` (needed for `if_exists` and same-DB checks).
            if let Some(resolved_src_db) =
                resolve_existing_database_namespace_in_provider(provider, &source.database, true)
                    .await?
            {
                source.database = resolved_src_db;
            }
            false
        };
        if destination_is_unqualified || same_namespace {
            target.database = source.database.clone();
        } else if let Some(resolved_target_db) =
            resolve_existing_database_namespace_in_provider(provider, &target.database, true)
                .await?
        {
            target.database = resolved_target_db;
        }
        // Reject renaming onto an existing case-insensitive table or view match at the target
        // (including case-only self-renames, matching Spark).
        if source_found
            && let Some(existing) = find_case_insensitive_object_in_provider(
                provider,
                &target.database,
                &target.table,
                ObjectLookupKind::TableOrView,
            )
            .await?
        {
            return Err(CatalogError::AlreadyExists(
                if existing.is_view {
                    CatalogObject::View
                } else {
                    CatalogObject::Table
                },
                existing.name,
            ));
        }
        Ok((source, target))
    }

    pub(crate) async fn resolve_rename_target_case_insensitive(
        &self,
        table: &[String],
        destination: &[String],
    ) -> CatalogResult<(
        Arc<dyn CatalogProvider>,
        ResolvedCatalogTableReference,
        ResolvedCatalogTableReference,
    )> {
        let (provider, source, target) = self.resolve_rename_target(table, destination)?;
        if self.should_resolve_case_insensitively(provider.as_ref()) {
            let (source, target) =
                Self::resolve_rename_in_provider(&provider, source, target, destination.len() == 1)
                    .await?;
            return Ok((provider, source, target));
        }
        Ok((provider, source, target))
    }

    pub async fn rename_table(
        &self,
        table: &[String],
        destination: &[String],
    ) -> CatalogResult<()> {
        let (provider, source, target) = self
            .resolve_rename_target_case_insensitive(table, destination)
            .await?;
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
        let (database, table, existing_is_view) = self
            .resolve_existing_object_for_create(&provider, &database, &table)
            .await?;
        if existing_is_view == Some(true) {
            if options.mode.ignore_if_exists() {
                return provider.get_view(&database, &table).await;
            }
            return Err(CatalogError::AlreadyExists(CatalogObject::View, table));
        }
        provider.create_table(&database, &table, options).await
    }

    pub async fn create_table_with_credentials<T: AsRef<str>>(
        &self,
        table: &[T],
        options: CreateTableOptions,
    ) -> CatalogResult<(TableStatus, TableStorageCredentialsUpdate)> {
        let (provider, database, table) = self.resolve_object(table)?;
        let (database, table, existing_is_view) = self
            .resolve_existing_object_for_create(&provider, &database, &table)
            .await?;
        if existing_is_view == Some(true) {
            if options.mode.ignore_if_exists() {
                return provider
                    .get_view(&database, &table)
                    .await
                    .map(|status| (status, TableStorageCredentialsUpdate::NotLoaded));
            }
            return Err(CatalogError::AlreadyExists(CatalogObject::View, table));
        }
        provider
            .create_table_with_credentials(&database, &table, options)
            .await
    }

    pub async fn publish_iceberg_table<T: AsRef<str>>(
        &self,
        table: &[T],
        request: PublishIcebergTableRequest,
    ) -> CatalogResult<()> {
        let (provider, database, table) = self.resolve_object(table)?;
        match request.mode {
            PublishIcebergTableMode::Create { if_not_exists } => {
                let (database, table, existing_is_view) = self
                    .resolve_existing_object_for_create(&provider, &database, &table)
                    .await?;
                if existing_is_view == Some(true) {
                    if if_not_exists {
                        return Ok(());
                    }
                    return Err(CatalogError::AlreadyExists(CatalogObject::View, table));
                }
                provider
                    .publish_iceberg_table(&database, &table, request)
                    .await
            }
            PublishIcebergTableMode::Update { .. } => {
                match provider
                    .publish_iceberg_table(&database, &table, request.clone())
                    .await
                {
                    Ok(()) => Ok(()),
                    Err(err @ CatalogError::NotFound(_, _))
                        if self.should_resolve_case_insensitively(provider.as_ref()) =>
                    {
                        if let Some(found) = self
                            .find_case_insensitive_object(
                                &provider,
                                &database,
                                &table,
                                ObjectLookupKind::TableOnly,
                            )
                            .await?
                            && (found.database != database || found.name.as_str() != table.as_ref())
                        {
                            provider
                                .publish_iceberg_table(&found.database, &found.name, request)
                                .await
                        } else {
                            Err(err)
                        }
                    }
                    Err(e) => Err(e),
                }
            }
        }
    }

    pub async fn register_iceberg_table(
        &self,
        table: &[String],
        metadata_file: &str,
    ) -> CatalogResult<Option<RegisteredIcebergSnapshot>> {
        let (provider, database, table) = self.resolve_object(table)?;
        provider.check_register_iceberg_table_supported().await?;
        let (database, table, existing_is_view) = self
            .resolve_existing_object_for_create(&provider, &database, &table)
            .await?;
        if existing_is_view == Some(true) {
            return Err(CatalogError::AlreadyExists(CatalogObject::View, table));
        }
        provider
            .register_iceberg_table(&database, &table, metadata_file)
            .await
    }

    pub async fn unregister_iceberg_table(
        &self,
        table: &[String],
    ) -> CatalogResult<UnregisteredIcebergTable> {
        let (provider, database, table) = self.resolve_object(table)?;
        let resolve_ci = self.should_resolve_case_insensitively(provider.as_ref());
        let (_, _, result) =
            unregister_iceberg_table_in_provider(&provider, &database, &table, resolve_ci).await;
        result
    }

    /// Unregisters an Iceberg table (resolving case-insensitively when enabled) inside a
    /// completion-preserving task so vended storage credentials for both the requested and
    /// canonical table owner keys are evicted even if the caller is cancelled mid-flight or
    /// the RPC ends in [`CatalogError::CommitStateUnknown`].
    pub async fn unregister_iceberg_table_with_eviction<C: SessionExtensionAccessor + ?Sized>(
        &self,
        ctx: &C,
        table: &[String],
    ) -> CatalogResult<UnregisteredIcebergTable> {
        let resolved = self.resolve_object_with_provider(table)?;
        let catalog = resolved.catalog;
        let provider = resolved.provider;
        let database = resolved.database;
        let name = resolved.name;
        let resolve_ci = self.should_resolve_case_insensitively(provider.as_ref());
        let cred_eviction = prepare_resolved_table_storage_credentials_eviction(
            ctx,
            &catalog,
            &database,
            &name,
            provider.as_ref(),
        );
        let vended_stores = cred_eviction
            .as_ref()
            .and_then(|_| ctx.extension::<VendedObjectStores>().ok());
        tokio::spawn(async move {
            let (unregistered_ns, unregistered_name, result) =
                unregister_iceberg_table_in_provider(&provider, &database, &name, resolve_ci).await;
            if matches!(&result, Ok(_) | Err(CatalogError::CommitStateUnknown(_))) {
                if let Some(evict) = cred_eviction {
                    evict.evict();
                }
                if (unregistered_ns != database || unregistered_name.as_str() != name.as_ref())
                    && let Some(stores) = &vended_stores
                {
                    evict_table_storage_credentials_from_stores(
                        stores.as_ref(),
                        &catalog,
                        &unregistered_ns,
                        &unregistered_name,
                        provider.as_ref(),
                    );
                }
            }
            result
        })
        .await
        .map_err(|error| {
            CatalogError::CommitStateUnknown(
                format!("UNREGISTER TABLE task failed: {error}").into(),
            )
        })?
    }

    pub async fn register_staged_delta_table<T: AsRef<str>>(
        &self,
        table: &[T],
        request: RegisterStagedDeltaTableRequest,
    ) -> CatalogResult<TableStatus> {
        let (provider, database, name) = self.resolve_object(table)?;
        let (database, name, existing_is_view) = self
            .resolve_existing_object_for_create(&provider, &database, &name)
            .await?;
        if existing_is_view == Some(true) {
            return Err(CatalogError::AlreadyExists(CatalogObject::View, name));
        }
        provider
            .register_staged_delta_table(&database, &name, request)
            .await
    }

    pub async fn prepare_delta_in_place_replace<T: AsRef<str>>(
        &self,
        table: &[T],
        mut request: DeltaInPlaceReplaceRequest,
    ) -> CatalogResult<Option<DeltaInPlaceReplacePlan>> {
        let resolved = self.resolve_object_with_provider(table)?;
        let (database, name) = if self.should_resolve_case_insensitively(resolved.provider.as_ref())
        {
            match self
                .find_case_insensitive_object(
                    &resolved.provider,
                    &resolved.database,
                    &resolved.name,
                    ObjectLookupKind::TableOnly,
                )
                .await?
            {
                Some(found) => {
                    request.catalog_table = Self::canonical_table_parts(
                        &resolved.catalog,
                        &found.database,
                        &found.name,
                    );
                    (found.database, found.name)
                }
                None => (resolved.database, resolved.name.to_string()),
            }
        } else {
            (resolved.database, resolved.name.to_string())
        };
        resolved
            .provider
            .prepare_delta_in_place_replace(&database, &name, request)
            .await
    }

    pub async fn stage_table_replacement<T: AsRef<str>>(
        &self,
        table: &[T],
        options: impl Into<StageTableOptions>,
    ) -> CatalogResult<Option<StagedTableReplacement>> {
        let (provider, database, table) = self.resolve_object(table)?;
        let (database, table, existing_is_view) = self
            .resolve_existing_object_for_create(&provider, &database, &table)
            .await?;
        if existing_is_view == Some(true) {
            return Err(CatalogError::AlreadyExists(CatalogObject::View, table));
        }
        let options = options.into();
        if self.should_resolve_case_insensitively(provider.as_ref())
            && let StageTableOptions::IcebergMigration { backup, .. } = &options
        {
            if spark_case_insensitive_name_eq(&backup.name, &table) {
                return Err(CatalogError::InvalidArgument(format!(
                    "Invalid migration backup name: {}",
                    backup.name
                )));
            }
            if let Some(existing) = self
                .find_case_insensitive_object(
                    &provider,
                    &database,
                    &backup.name,
                    ObjectLookupKind::TableOrView,
                )
                .await?
            {
                return Err(CatalogError::AlreadyExists(
                    if existing.is_view {
                        CatalogObject::View
                    } else {
                        CatalogObject::Table
                    },
                    existing.name,
                ));
            }
        }
        provider
            .stage_table_replacement(&database, &table, options)
            .await
    }

    pub async fn publish_table_replacement(
        &self,
        replacement: sail_common_datafusion::catalog::TableReplacement,
        publication: crate::provider::TablePublication,
    ) -> CatalogResult<()> {
        let (provider, _, _) = self.resolve_object(&replacement.catalog_table)?;
        provider
            .publish_table_replacement(replacement, publication)
            .await
    }

    pub fn create_table_metadata_requirement<T: AsRef<str>>(
        &self,
        table: &[T],
        options: &CreateTableOptions,
    ) -> CatalogResult<CreateTableMetadataRequirement> {
        let (provider, _, _) = self.resolve_object(table)?;
        provider.create_table_metadata_requirement(options)
    }

    pub fn tracks_file_partitions<T: AsRef<str>>(&self, table: &[T]) -> CatalogResult<bool> {
        let (provider, _, _) = self.resolve_object(table)?;
        Ok(provider.tracks_file_partitions())
    }

    fn canonical_table_parts(catalog: &str, database: &Namespace, table: &str) -> Vec<String> {
        let mut parts = vec![catalog.to_string()];
        parts.extend(Vec::<String>::from(database.clone()));
        parts.push(table.to_string());
        parts
    }

    pub async fn list_file_partitions<T: AsRef<str>>(
        &self,
        table: &[T],
        partition_values: &[Option<String>],
    ) -> CatalogResult<Option<Vec<crate::provider::CatalogFilePartition>>> {
        let (provider, database, table) = self.resolve_object(table)?;
        match provider
            .list_file_partitions(&database, &table, partition_values)
            .await
        {
            Ok(partitions) => Ok(partitions),
            Err(err @ CatalogError::NotFound(_, _))
                if self.should_resolve_case_insensitively(provider.as_ref()) =>
            {
                if let Some(found) = self
                    .find_case_insensitive_object(
                        &provider,
                        &database,
                        &table,
                        ObjectLookupKind::TableOnly,
                    )
                    .await?
                    && (found.database != database || found.name.as_str() != table.as_ref())
                {
                    provider
                        .list_file_partitions(&found.database, &found.name, partition_values)
                        .await
                } else {
                    Err(err)
                }
            }
            Err(e) => Err(e),
        }
    }

    pub async fn create_file_partitions<T: AsRef<str>>(
        &self,
        table: &[T],
        partitions: Vec<crate::provider::CreateFilePartitionOptions>,
        if_not_exists: bool,
    ) -> CatalogResult<()> {
        let (provider, database, table) = self.resolve_object(table)?;
        match provider
            .create_file_partitions(&database, &table, partitions.clone(), if_not_exists)
            .await
        {
            Ok(()) => Ok(()),
            Err(err @ CatalogError::NotFound(_, _))
                if self.should_resolve_case_insensitively(provider.as_ref()) =>
            {
                if let Some(found) = self
                    .find_case_insensitive_object(
                        &provider,
                        &database,
                        &table,
                        ObjectLookupKind::TableOnly,
                    )
                    .await?
                    && (found.database != database || found.name.as_str() != table.as_ref())
                {
                    provider
                        .create_file_partitions(
                            &found.database,
                            &found.name,
                            partitions,
                            if_not_exists,
                        )
                        .await
                } else {
                    Err(err)
                }
            }
            Err(e) => Err(e),
        }
    }

    pub async fn drop_file_partitions<T: AsRef<str>>(
        &self,
        table: &[T],
        partition_values: Vec<Vec<String>>,
        if_exists: bool,
    ) -> CatalogResult<()> {
        let (provider, database, table) = self.resolve_object(table)?;
        match provider
            .drop_file_partitions(&database, &table, partition_values.clone(), if_exists)
            .await
        {
            Ok(()) => Ok(()),
            Err(err @ CatalogError::NotFound(_, _))
                if self.should_resolve_case_insensitively(provider.as_ref()) =>
            {
                if let Some(found) = self
                    .find_case_insensitive_object(
                        &provider,
                        &database,
                        &table,
                        ObjectLookupKind::TableOnly,
                    )
                    .await?
                    && (found.database != database || found.name.as_str() != table.as_ref())
                {
                    provider
                        .drop_file_partitions(
                            &found.database,
                            &found.name,
                            partition_values,
                            if_exists,
                        )
                        .await
                } else {
                    Err(err)
                }
            }
            Err(e) => Err(e),
        }
    }

    pub async fn get_table<T: AsRef<str>>(&self, table: &[T]) -> CatalogResult<TableStatus> {
        let (provider, database, table) = self.resolve_object(table)?;
        match provider.get_table(&database, &table).await {
            Ok(status) => Ok(status),
            Err(err @ CatalogError::NotFound(_, _))
                if self.should_resolve_case_insensitively(provider.as_ref()) =>
            {
                if let Some(found) = self
                    .find_case_insensitive_object(
                        &provider,
                        &database,
                        &table,
                        ObjectLookupKind::TableOnly,
                    )
                    .await?
                    && (found.database != database || found.name.as_str() != table.as_ref())
                {
                    provider.get_table(&found.database, &found.name).await
                } else {
                    Err(err)
                }
            }
            Err(e) => Err(e),
        }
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
        match provider
            .get_table(&reference.database, &reference.table)
            .await
        {
            Ok(status) => Ok(status),
            Err(err @ CatalogError::NotFound(_, _))
                if self.should_resolve_case_insensitively(provider.as_ref()) =>
            {
                if let Some(found) = self
                    .find_case_insensitive_object(
                        &provider,
                        &reference.database,
                        &reference.table,
                        ObjectLookupKind::TableOnly,
                    )
                    .await?
                    && (found.database != reference.database
                        || found.name.as_str() != reference.table.as_ref())
                {
                    provider.get_table(&found.database, &found.name).await
                } else {
                    Err(err)
                }
            }
            Err(e) => Err(e),
        }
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
        let resolved = self.resolve_object_with_provider(table)?;
        let (database, name, catalog_table) = if self
            .should_resolve_case_insensitively(resolved.provider.as_ref())
            && !status.database.is_empty()
            && !status.name.is_empty()
        {
            let db = Namespace::try_from(status.database.clone())?;
            let parts = Self::canonical_table_parts(&resolved.catalog, &db, &status.name);
            (db, status.name.clone(), parts)
        } else {
            (
                resolved.database,
                resolved.name.to_string(),
                owned_table(table),
            )
        };
        let request = ResolveLakehouseTableRequest {
            catalog_table,
            operation,
            requested_format: None,
            options: vec![],
        };
        resolved
            .provider
            .resolve_lakehouse_table(&database, &name, status, request)
            .await
    }

    pub async fn plan_lakehouse_create<T: AsRef<str>>(
        &self,
        table: &[T],
        mut request: LakehouseCreateRequest,
    ) -> CatalogResult<LakehouseCreatePlan> {
        let resolved = self.resolve_object_with_provider(table)?;
        let (database, name, _existing_is_view) = self
            .resolve_existing_object_for_create(
                &resolved.provider,
                &resolved.database,
                &resolved.name,
            )
            .await?;
        if database != resolved.database || name.as_str() != resolved.name.as_ref() {
            request.catalog_table =
                Self::canonical_table_parts(&resolved.catalog, &database, &name);
        }
        resolved
            .provider
            .plan_lakehouse_create(&database, &name, request)
            .await
    }

    pub async fn begin_table_access<T: AsRef<str>>(
        &self,
        table: &[T],
        request: BeginTableAccessRequest,
    ) -> CatalogResult<TableAccessSession> {
        let (provider, database, name) = self.resolve_object(table)?;
        match provider
            .begin_table_access(&database, &name, request.clone())
            .await
        {
            Ok(session) => Ok(session),
            Err(err @ CatalogError::NotFound(_, _))
                if self.should_resolve_case_insensitively(provider.as_ref()) =>
            {
                if let Some(found) = self
                    .find_case_insensitive_object(
                        &provider,
                        &database,
                        &name,
                        ObjectLookupKind::TableOnly,
                    )
                    .await?
                    && (found.database != database || found.name.as_str() != name.as_ref())
                {
                    provider
                        .begin_table_access(&found.database, &found.name, request)
                        .await
                } else {
                    Err(err)
                }
            }
            Err(e) => Err(e),
        }
    }

    pub async fn get_table_storage_credentials<T: AsRef<str>>(
        &self,
        table: &[T],
        request: TableStorageCredentialsRequest,
    ) -> CatalogResult<Option<TableStorageCredentials>> {
        let (provider, database, name) = self.resolve_object(table)?;
        if !provider.vended_credentials_enabled() {
            return Ok(None);
        }
        match provider
            .get_table_storage_credentials(&database, &name, request.clone())
            .await
        {
            Ok(creds) => Ok(creds),
            Err(err @ CatalogError::NotFound(_, _))
                if self.should_resolve_case_insensitively(provider.as_ref()) =>
            {
                if let Some(found) = self
                    .find_case_insensitive_object(
                        &provider,
                        &database,
                        &name,
                        ObjectLookupKind::TableOnly,
                    )
                    .await?
                    && (found.database != database || found.name.as_str() != name.as_ref())
                {
                    provider
                        .get_table_storage_credentials(&found.database, &found.name, request)
                        .await
                } else {
                    Err(err)
                }
            }
            Err(e) => Err(e),
        }
    }

    pub async fn plan_lakehouse_scan<T: AsRef<str>>(
        &self,
        table: &[T],
        request: LakehouseScanPlanningRequest,
    ) -> CatalogResult<LakehouseScanPlanningResponse> {
        let (provider, database, name) = self.resolve_object(table)?;
        match provider
            .plan_lakehouse_scan(&database, &name, request.clone())
            .await
        {
            Ok(response) => Ok(response),
            Err(err @ CatalogError::NotFound(_, _))
                if self.should_resolve_case_insensitively(provider.as_ref()) =>
            {
                if let Some(found) = self
                    .find_case_insensitive_object(
                        &provider,
                        &database,
                        &name,
                        ObjectLookupKind::TableOnly,
                    )
                    .await?
                    && (found.database != database || found.name.as_str() != name.as_ref())
                {
                    provider
                        .plan_lakehouse_scan(&found.database, &found.name, request)
                        .await
                } else {
                    Err(err)
                }
            }
            Err(e) => Err(e),
        }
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
        let tables = match provider.list_tables(&database).await {
            Ok(tables) => tables,
            Err(err)
                if is_not_found_or_remote_404(&err)
                    && self.should_resolve_case_insensitively(provider.as_ref()) =>
            {
                if let Some(resolved) = self
                    .resolve_existing_database_namespace(&provider, &database)
                    .await?
                    && resolved != database
                {
                    provider.list_tables(&resolved).await?
                } else {
                    return Err(err);
                }
            }
            Err(e) => return Err(e),
        };
        Ok(tables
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
        if self.should_resolve_case_insensitively(provider.as_ref()) {
            let exact_options = DropTableOptions {
                if_exists: false,
                purge: options.purge,
            };
            return match provider.drop_table(&database, &table, exact_options).await {
                Ok(()) => Ok(()),
                Err(err) if is_not_found_or_remote_404(&err) => {
                    match self
                        .find_case_insensitive_object(
                            &provider,
                            &database,
                            &table,
                            ObjectLookupKind::TableOnly,
                        )
                        .await?
                    {
                        Some(found)
                            if found.database != database
                                || found.name.as_str() != table.as_ref() =>
                        {
                            provider
                                .drop_table(&found.database, &found.name, options)
                                .await
                        }
                        _ if options.if_exists => Ok(()),
                        _ => Err(err),
                    }
                }
                Err(e) => Err(e),
            };
        }
        provider.drop_table(&database, &table, options).await
    }

    pub fn validate_alter_table<T: AsRef<str>>(
        &self,
        table: &[T],
        format: Option<&str>,
        options: &AlterTableOptions,
    ) -> CatalogResult<()> {
        let (provider, _, _) = self.resolve_object(table)?;
        provider.validate_alter_table(format, options)
    }

    pub async fn alter_table<T: AsRef<str>>(
        &self,
        table: &[T],
        options: AlterTableOptions,
    ) -> CatalogResult<()> {
        let (provider, database, table) = self.resolve_object(table)?;
        match provider
            .alter_table(&database, &table, options.clone())
            .await
        {
            Ok(()) => Ok(()),
            Err(err @ CatalogError::NotFound(_, _))
                if self.should_resolve_case_insensitively(provider.as_ref()) =>
            {
                if let Some(found) = self
                    .find_case_insensitive_object(
                        &provider,
                        &database,
                        &table,
                        ObjectLookupKind::TableOnly,
                    )
                    .await?
                    && (found.database != database || found.name.as_str() != table.as_ref())
                {
                    provider
                        .alter_table(&found.database, &found.name, options)
                        .await
                } else {
                    Err(err)
                }
            }
            Err(e) => Err(e),
        }
    }

    pub async fn alter_table_with_schema<T: AsRef<str>>(
        &self,
        table: &[T],
        options: AlterTableOptions,
        schema: SchemaRef,
    ) -> CatalogResult<()> {
        let (provider, database, table) = self.resolve_object(table)?;
        match provider
            .alter_table_with_schema(&database, &table, options.clone(), schema.clone())
            .await
        {
            Ok(()) => Ok(()),
            Err(err @ CatalogError::NotFound(_, _))
                if self.should_resolve_case_insensitively(provider.as_ref()) =>
            {
                if let Some(found) = self
                    .find_case_insensitive_object(
                        &provider,
                        &database,
                        &table,
                        ObjectLookupKind::TableOnly,
                    )
                    .await?
                    && (found.database != database || found.name.as_str() != table.as_ref())
                {
                    provider
                        .alter_table_with_schema(&found.database, &found.name, options, schema)
                        .await
                } else {
                    Err(err)
                }
            }
            Err(e) => Err(e),
        }
    }

    pub async fn alter_table_atomically<T: AsRef<str>>(
        &self,
        table: &[T],
        options: Vec<AlterTableOptions>,
    ) -> CatalogResult<()> {
        let (provider, database, table) = self.resolve_object(table)?;
        match provider
            .alter_table_atomically(&database, &table, options.clone())
            .await
        {
            Ok(()) => Ok(()),
            Err(err @ CatalogError::NotFound(_, _))
                if self.should_resolve_case_insensitively(provider.as_ref()) =>
            {
                if let Some(found) = self
                    .find_case_insensitive_object(
                        &provider,
                        &database,
                        &table,
                        ObjectLookupKind::TableOnly,
                    )
                    .await?
                    && (found.database != database || found.name.as_str() != table.as_ref())
                {
                    provider
                        .alter_table_atomically(&found.database, &found.name, options)
                        .await
                } else {
                    Err(err)
                }
            }
            Err(e) => Err(e),
        }
    }

    pub async fn commit_lakehouse_table<T: AsRef<str>>(
        &self,
        table: &[T],
        request: LakehouseCommitRequest,
    ) -> CatalogResult<LakehouseCommitOutcome> {
        let (provider, database, table) = self.resolve_object(table)?;
        match provider
            .commit_lakehouse_table(&database, &table, request.clone())
            .await
        {
            Ok(outcome) => Ok(outcome),
            Err(err @ CatalogError::NotFound(_, _))
                if self.should_resolve_case_insensitively(provider.as_ref()) =>
            {
                if let Some(found) = self
                    .find_case_insensitive_object(
                        &provider,
                        &database,
                        &table,
                        ObjectLookupKind::TableOnly,
                    )
                    .await?
                    && (found.database != database || found.name.as_str() != table.as_ref())
                {
                    provider
                        .commit_lakehouse_table(&found.database, &found.name, request)
                        .await
                } else {
                    Err(err)
                }
            }
            Err(e) => Err(e),
        }
    }

    pub async fn commit_delta_table<T: AsRef<str>>(
        &self,
        table: &[T],
        commit: DeltaCatalogCommit,
    ) -> CatalogResult<DeltaCommitOutcome> {
        let (provider, database, table) = self.resolve_object(table)?;
        match provider
            .commit_delta_table(&database, &table, commit.clone())
            .await
        {
            Ok(outcome) => Ok(outcome),
            Err(err @ CatalogError::NotFound(_, _))
                if self.should_resolve_case_insensitively(provider.as_ref()) =>
            {
                if let Some(found) = self
                    .find_case_insensitive_object(
                        &provider,
                        &database,
                        &table,
                        ObjectLookupKind::TableOnly,
                    )
                    .await?
                    && (found.database != database || found.name.as_str() != table.as_ref())
                {
                    provider
                        .commit_delta_table(&found.database, &found.name, commit)
                        .await
                } else {
                    Err(err)
                }
            }
            Err(e) => Err(e),
        }
    }

    pub async fn get_delta_ratified_commits<T: AsRef<str>>(
        &self,
        table: &[T],
        request: DeltaRatifiedCommitRequest,
    ) -> CatalogResult<DeltaRatifiedCommitResponse> {
        let (provider, database, table) = self.resolve_object(table)?;
        match provider
            .get_delta_ratified_commits(&database, &table, request.clone())
            .await
        {
            Ok(resp) => Ok(resp),
            Err(err @ CatalogError::NotFound(_, _))
                if self.should_resolve_case_insensitively(provider.as_ref()) =>
            {
                if let Some(found) = self
                    .find_case_insensitive_object(
                        &provider,
                        &database,
                        &table,
                        ObjectLookupKind::TableOnly,
                    )
                    .await?
                    && (found.database != database || found.name.as_str() != table.as_ref())
                {
                    provider
                        .get_delta_ratified_commits(&found.database, &found.name, request)
                        .await
                } else {
                    Err(err)
                }
            }
            Err(e) => Err(e),
        }
    }

    pub async fn sync_delta_table_metadata<T: AsRef<str>>(
        &self,
        table: &[T],
        sync: DeltaCatalogMetadataSync,
    ) -> CatalogResult<bool> {
        let (provider, database, table) = self.resolve_object(table)?;
        match provider
            .sync_delta_table_metadata(&database, &table, sync.clone())
            .await
        {
            Ok(synced) => Ok(synced),
            Err(err @ CatalogError::NotFound(_, _))
                if self.should_resolve_case_insensitively(provider.as_ref()) =>
            {
                if let Some(found) = self
                    .find_case_insensitive_object(
                        &provider,
                        &database,
                        &table,
                        ObjectLookupKind::TableOnly,
                    )
                    .await?
                    && (found.database != database || found.name.as_str() != table.as_ref())
                {
                    provider
                        .sync_delta_table_metadata(&found.database, &found.name, sync)
                        .await
                } else {
                    Err(err)
                }
            }
            Err(e) => Err(e),
        }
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

    /// Resolve using the planner's statement settings without changing the session.
    pub async fn get_table_or_view_with_case<T: AsRef<str>>(
        &self,
        reference: &[T],
        case_sensitive: bool,
    ) -> CatalogResult<TableStatus> {
        if let Some(view) = self
            .find_ddl_temporary_view(reference, case_sensitive)
            .await?
        {
            return Ok(view);
        }
        self.get_catalog_table_or_view_with_case(reference, case_sensitive)
            .await
    }

    /// A permanent CREATE target and a temporary view may share a name.
    pub async fn get_catalog_table_or_view<T: AsRef<str>>(
        &self,
        reference: &[T],
    ) -> CatalogResult<TableStatus> {
        self.get_catalog_table_or_view_with_case(reference, self.case_sensitive())
            .await
    }

    async fn get_catalog_table_or_view_with_case<T: AsRef<str>>(
        &self,
        reference: &[T],
        case_sensitive: bool,
    ) -> CatalogResult<TableStatus> {
        let (provider, database, name) = self.resolve_object(reference)?;
        match provider.get_table(&database, &name).await {
            Ok(x) => return Ok(x),
            Err(CatalogError::NotFound(_, _)) => {}
            Err(e) => return Err(e),
        }
        let views_supported = match provider.get_view(&database, &name).await {
            Ok(x) => return Ok(x),
            Err(CatalogError::NotFound(_, _)) => true,
            Err(CatalogError::NotSupported(_)) => false,
            Err(e) => return Err(e),
        };
        if !case_sensitive
            && !provider.case_insensitive_identifiers()
            && let Some(found) = self
                .find_case_insensitive_object(
                    &provider,
                    &database,
                    &name,
                    if views_supported {
                        ObjectLookupKind::TableOrView
                    } else {
                        ObjectLookupKind::TableOnly
                    },
                )
                .await?
        {
            return if found.is_view {
                provider.get_view(&found.database, &found.name).await
            } else {
                provider.get_table(&found.database, &found.name).await
            };
        }
        Err(CatalogError::NotFound(
            CatalogObject::Table,
            format!(
                "[TABLE_OR_VIEW_NOT_FOUND] Table or view not found: {}",
                reference.last().map(AsRef::as_ref).unwrap_or("<unknown>")
            ),
        ))
    }

    /// Returns a catalog table together with its lakehouse resolution, loaded from one
    /// catalog response.
    pub async fn get_lakehouse_table<T: AsRef<str>>(
        &self,
        table: &[T],
        mut request: ResolveLakehouseTableRequest,
    ) -> CatalogResult<(TableStatus, LakehouseResolvedTable)> {
        let resolved = self.resolve_object_with_provider(table)?;
        match resolved
            .provider
            .get_lakehouse_table(&resolved.database, &resolved.name, request.clone())
            .await
        {
            Ok(res) => Ok(res),
            Err(err @ CatalogError::NotFound(_, _))
                if self.should_resolve_case_insensitively(resolved.provider.as_ref()) =>
            {
                if let Some(found) = self
                    .find_case_insensitive_object(
                        &resolved.provider,
                        &resolved.database,
                        &resolved.name,
                        ObjectLookupKind::TableOnly,
                    )
                    .await?
                    && (found.database != resolved.database
                        || found.name.as_str() != resolved.name.as_ref())
                {
                    request.catalog_table = Self::canonical_table_parts(
                        &resolved.catalog,
                        &found.database,
                        &found.name,
                    );
                    resolved
                        .provider
                        .get_lakehouse_table(&found.database, &found.name, request)
                        .await
                } else {
                    Err(err)
                }
            }
            Err(e) => Err(e),
        }
    }

    /// Looks up a table or view in the catalogs only, without temporary views. A catalog
    /// table also comes with its lakehouse resolution, as returned by [`Self::get_lakehouse_table`].
    pub async fn get_catalog_lakehouse_table_or_view<T: AsRef<str>>(
        &self,
        reference: &[T],
        request: ResolveLakehouseTableRequest,
    ) -> CatalogResult<(TableStatus, Option<LakehouseResolvedTable>)> {
        self.get_catalog_lakehouse_table_or_view_with_case(
            reference,
            request,
            self.case_sensitive(),
        )
        .await
    }

    pub async fn get_catalog_lakehouse_table_or_view_with_case<T: AsRef<str>>(
        &self,
        reference: &[T],
        mut request: ResolveLakehouseTableRequest,
        case_sensitive: bool,
    ) -> CatalogResult<(TableStatus, Option<LakehouseResolvedTable>)> {
        let resolved = self.resolve_object_with_provider(reference)?;
        // Always try exact table then exact view before falling back to case-insensitive
        // lookup, so catalogs with case-distinct table/view names (e.g. table `v` and view `V`)
        // keep exact matches first and incur zero extra RPCs on exact hits.
        match resolved
            .provider
            .get_lakehouse_table(&resolved.database, &resolved.name, request.clone())
            .await
        {
            Ok((status, lakehouse)) => return Ok((status, Some(lakehouse))),
            Err(CatalogError::NotFound(_, _)) => {}
            Err(e) => return Err(e),
        }
        let views_supported = match resolved
            .provider
            .get_view(&resolved.database, &resolved.name)
            .await
        {
            Ok(status) => return Ok((status, None)),
            Err(CatalogError::NotFound(_, _)) => true,
            Err(CatalogError::NotSupported(_)) => false,
            Err(e) => return Err(e),
        };
        if !case_sensitive
            && !resolved.provider.case_insensitive_identifiers()
            && let Some(found) = self
                .find_case_insensitive_object(
                    &resolved.provider,
                    &resolved.database,
                    &resolved.name,
                    if views_supported {
                        ObjectLookupKind::TableOrView
                    } else {
                        ObjectLookupKind::TableOnly
                    },
                )
                .await?
        {
            return if found.is_view {
                resolved
                    .provider
                    .get_view(&found.database, &found.name)
                    .await
                    .map(|status| (status, None))
            } else {
                request.catalog_table =
                    Self::canonical_table_parts(&resolved.catalog, &found.database, &found.name);
                resolved
                    .provider
                    .get_lakehouse_table(&found.database, &found.name, request)
                    .await
                    .map(|(status, lakehouse)| (status, Some(lakehouse)))
            };
        }
        Err(CatalogError::NotFound(
            CatalogObject::Table,
            format!(
                "[TABLE_OR_VIEW_NOT_FOUND] Table or view not found: {}",
                reference.last().map(AsRef::as_ref).unwrap_or("<unknown>")
            ),
        ))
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
