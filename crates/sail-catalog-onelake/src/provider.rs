// SPDX-License-Identifier: Apache-2.0

use std::collections::HashMap;
use std::sync::Arc;

use sail_catalog::credentials::CatalogCredentials;
use sail_catalog::error::CatalogResult;
use sail_catalog::lakehouse::{
    BeginTableAccessRequest, DeltaCommitOutcome, DeltaRatifiedCommitRequest,
    DeltaRatifiedCommitResponse, LakehouseCapability, LakehouseCommitOutcome,
    LakehouseCommitRequest, LakehouseCreatePlan, LakehouseCreateRequest, LakehouseResolvedTable,
    LakehouseScanPlanningRequest, LakehouseScanPlanningResponse, ResolveLakehouseTableRequest,
    TableAccessSession, TableStorageCredentialsRequest,
};
use sail_catalog::provider::{
    AlterTableOptions, CatalogProvider, CreateDatabaseOptions, CreateTableMetadataRequirement,
    CreateTableOptions, CreateViewOptions, DropDatabaseOptions, DropTableOptions, DropViewOptions,
    Namespace, RegisteredIcebergSnapshot, StageTableOptions, TablePublication,
};
use sail_catalog_iceberg::{
    IcebergRestCatalogOptions, IcebergRestCatalogProvider, REST_CATALOG_PROP_URI,
    REST_CATALOG_PROP_WAREHOUSE,
};
use sail_catalog_unity::{UnityCatalogOptions, UnityCatalogProvider};
use sail_common::utils::http::SAIL_USER_AGENT;
use sail_common_datafusion::catalog::delta::DeltaCatalogCommit;
use sail_common_datafusion::catalog::{
    DatabaseStatus, ReplacementAuthority, ScopedTableStorageCredentials, TableKind, TableStatus,
    TableStorageCredentials,
};
use tokio::sync::OnceCell;
use url::Url;

use crate::credentials::OneLakeCredentials;

#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub enum OneLakeApiKind {
    Delta,
    Iceberg,
}

const ONE_LAKE_DELTA_ENDPOINT: &str = "https://onelake.table.fabric.microsoft.com/delta";
const ONE_LAKE_ICEBERG_ENDPOINT: &str = "https://onelake.table.fabric.microsoft.com/iceberg";

/// Configuration for OneLake catalog.
#[derive(Debug, Clone)]
pub struct OneLakeCatalogConfig {
    #[expect(unused)]
    pub workspace: String,
    pub item_name: String,
    pub item_type: Option<String>,
    pub api: OneLakeApiKind,
}

/// Provider for Microsoft Fabric OneLake catalog.
///
/// This catalog uses the OneLake Table APIs and delegates protocol-specific catalog
/// behavior to the Iceberg REST or Unity Catalog providers.
pub struct OneLakeCatalogProvider {
    name: String,
    config: OneLakeCatalogConfig,
    inner: Arc<dyn CatalogProvider>,
}

impl OneLakeCatalogProvider {
    pub fn new(
        name: String,
        workspace: String,
        item_name: String,
        item_type: Option<String>,
        api: OneLakeApiKind,
        bearer_token: Option<String>,
    ) -> CatalogResult<Self> {
        let credentials = match bearer_token {
            Some(bearer_token) => OneLakeCredentials::Static { bearer_token },
            None => OneLakeCredentials::Dynamic {
                workspace: workspace.clone(),
                provider: OnceCell::new(),
            },
        };
        let credentials = Arc::new(credentials) as Arc<dyn CatalogCredentials>;
        // `<workspace>/<item>.<type>` for friendly names, or
        // `<workspaceId>/<itemId>`(no type segment) for GUIDs
        let item_path = onelake_item_path(&workspace, &item_name, item_type.as_deref());
        let inner: Arc<dyn CatalogProvider> = match api {
            OneLakeApiKind::Delta => {
                let uri = format!(
                    "{}/{}/api/2.1/unity-catalog",
                    ONE_LAKE_DELTA_ENDPOINT, item_path
                );
                let catalog_name = onelake_catalog_name(&item_name, item_type.as_deref());
                Arc::new(
                    UnityCatalogProvider::new(
                        name.clone(),
                        UnityCatalogOptions {
                            default_catalog: catalog_name,
                            uri,
                            credentials,
                            // The default of the Unity Catalog provider names products for
                            // Databricks, which do not concern OneLake.
                            user_agent: Some(SAIL_USER_AGENT.to_string()),
                        },
                    )?
                    // OneLake exposes the `/api/2.1/unity-catalog` table surface and does
                    // not implement Unity Catalog's `/delta/v1` Delta REST API endpoints.
                    .with_legacy_delta_api(),
                )
            }
            OneLakeApiKind::Iceberg => {
                let uri = ONE_LAKE_ICEBERG_ENDPOINT.to_string();
                let mut properties = HashMap::new();
                properties.insert(REST_CATALOG_PROP_URI.to_string(), uri);
                properties.insert(REST_CATALOG_PROP_WAREHOUSE.to_string(), item_path);
                Arc::new(IcebergRestCatalogProvider::new(
                    name.clone(),
                    IcebergRestCatalogOptions {
                        credentials,
                        properties,
                        sigv4: None,
                    },
                )?)
            }
        };

        Ok(Self {
            name,
            config: OneLakeCatalogConfig {
                workspace,
                item_name,
                item_type,
                api,
            },
            inner,
        })
    }

    fn catalog_name(&self) -> String {
        onelake_catalog_name(&self.config.item_name, self.config.item_type.as_deref())
    }

    fn normalize_database_status(&self, mut status: DatabaseStatus) -> DatabaseStatus {
        if matches!(self.config.api, OneLakeApiKind::Delta) {
            status.database = self.normalize_delta_database(status.database);
        }
        // OneLake's Iceberg REST API returns the namespace `location` as a workspace-relative
        // path (e.g. `workspace/item.Type/Tables/schema`). `resolve_default_table_location` then
        // seems to append the table name and hand the result to the Iceberg writer, which seems
        // to reject any non-absolute location, so convert it to an absolute `abfss://` URL.
        if let Some(location) = status.location.take() {
            status.location = Some(normalize_onelake_location(&location).unwrap_or(location));
        }
        // Keep the mirrored `location` table property consistent with the field above
        // (DESCRIBE DATABASE EXTENDED surfaces both).
        for (key, value) in status.properties.iter_mut() {
            if key.eq_ignore_ascii_case("location")
                && let Some(abfss) = normalize_onelake_location(value)
            {
                *value = abfss;
            }
        }
        status
    }

    fn normalize_table_status(&self, mut status: TableStatus) -> TableStatus {
        if matches!(self.config.api, OneLakeApiKind::Delta) {
            status.database = self.normalize_delta_database(status.database);
            if let TableKind::Table { location, .. } = &mut status.kind
                && let Some(url) = location.take()
            {
                *location = Some(normalize_onelake_location(&url).unwrap_or(url));
            }
        }
        status
    }

    fn normalize_resolved_table(
        &self,
        mut resolved: LakehouseResolvedTable,
    ) -> LakehouseResolvedTable {
        if matches!(self.config.api, OneLakeApiKind::Delta) {
            if let Some(url) = resolved.status.location.take() {
                resolved.status.location = Some(normalize_onelake_location(&url).unwrap_or(url));
            }
            if let Some(url) = resolved.execution.table_identity.table_uri.take() {
                resolved.execution.table_identity.table_uri =
                    Some(normalize_onelake_location(&url).unwrap_or(url));
            }
        }
        resolved.initial_credentials = None;
        resolved
    }

    fn normalize_delta_database(&self, database: Vec<String>) -> Vec<String> {
        if database.first().is_some_and(|x| x == &self.catalog_name()) {
            database.into_iter().skip(1).collect()
        } else {
            database
        }
    }

    fn normalize_database_statuses(&self, statuses: Vec<DatabaseStatus>) -> Vec<DatabaseStatus> {
        statuses
            .into_iter()
            .map(|status| self.normalize_database_status(status))
            .collect()
    }

    fn normalize_table_statuses(&self, statuses: Vec<TableStatus>) -> Vec<TableStatus> {
        statuses
            .into_iter()
            .map(|status| self.normalize_table_status(status))
            .collect()
    }
}

// OneLake reports locations in different forms depending on the API:
// - Delta (Unity) returns an absolute `https://` URL:
//   From: https://onelake.dfs.fabric.microsoft.com/workspace/item.ItemType/Tables/schema/table
//   To:   abfss://workspace@onelake.dfs.fabric.microsoft.com/item.ItemType/Tables/schema/table
// - Iceberg (REST) returns the namespace `location` as a workspace-relative path:
//   From: workspace/item.ItemType/Tables/schema
//   To:   abfss://workspace@onelake.dfs.fabric.microsoft.com/item.ItemType/Tables/schema
fn normalize_onelake_location(location: &str) -> Option<String> {
    let trimmed = location.trim();
    let relative =
        if let Some(rest) = trimmed.strip_prefix("https://onelake.dfs.fabric.microsoft.com/") {
            // OneLake `https://` form.
            rest
        } else if Url::parse(trimmed)
            .ok()
            .is_some_and(|url| url.scheme().len() > 1)
        {
            // Already absolute with another scheme (e.g., `abfss://`, `file://`, ...).
            return None;
        } else {
            // Workspace-relative form (Iceberg namespace location).
            trimmed
        };
    let (workspace, rest) = relative.split_once('/')?;
    (!workspace.is_empty() && !rest.is_empty())
        .then(|| format!("abfss://{workspace}@onelake.dfs.fabric.microsoft.com/{rest}"))
}

// `<workspace>/<item>.<type>` for friendly names, or `<workspaceId>/<itemId>` for GUIDs.
fn onelake_item_path(workspace: &str, item_name: &str, item_type: Option<&str>) -> String {
    match item_type {
        Some(item_type) => format!("{workspace}/{item_name}.{item_type}"),
        None => format!("{workspace}/{item_name}"),
    }
}

// `<item>.<type>` for friendly names, or `<itemId>` for GUIDs.
fn onelake_catalog_name(item_name: &str, item_type: Option<&str>) -> String {
    match item_type {
        Some(item_type) => format!("{item_name}.{item_type}"),
        None => item_name.to_string(),
    }
}

#[async_trait::async_trait]
impl CatalogProvider for OneLakeCatalogProvider {
    fn get_name(&self) -> &str {
        &self.name
    }

    fn default_namespace(&self) -> Namespace {
        self.inner.default_namespace()
    }

    fn canonical_namespace(&self, database: &Namespace) -> Namespace {
        self.inner.canonical_namespace(database)
    }

    fn case_insensitive_identifiers(&self) -> bool {
        self.inner.case_insensitive_identifiers()
    }

    async fn create_database(
        &self,
        database: &Namespace,
        options: CreateDatabaseOptions,
    ) -> CatalogResult<DatabaseStatus> {
        let status = self.inner.create_database(database, options).await?;
        Ok(self.normalize_database_status(status))
    }

    async fn get_database(&self, database: &Namespace) -> CatalogResult<DatabaseStatus> {
        let status = self.inner.get_database(database).await?;
        Ok(self.normalize_database_status(status))
    }

    async fn list_databases(
        &self,
        prefix: Option<&Namespace>,
    ) -> CatalogResult<Vec<DatabaseStatus>> {
        let statuses = self.inner.list_databases(prefix).await?;
        Ok(self.normalize_database_statuses(statuses))
    }

    async fn drop_database(
        &self,
        database: &Namespace,
        options: DropDatabaseOptions,
    ) -> CatalogResult<()> {
        self.inner.drop_database(database, options).await
    }

    async fn create_table(
        &self,
        database: &Namespace,
        table: &str,
        options: CreateTableOptions,
    ) -> CatalogResult<TableStatus> {
        let status = self.inner.create_table(database, table, options).await?;
        Ok(self.normalize_table_status(status))
    }

    async fn create_table_with_credentials(
        &self,
        database: &Namespace,
        table: &str,
        options: CreateTableOptions,
    ) -> CatalogResult<(TableStatus, Option<Vec<ScopedTableStorageCredentials>>)> {
        let status = self.create_table(database, table, options).await?;
        Ok((status, None))
    }

    async fn register_iceberg_table(
        &self,
        database: &Namespace,
        table: &str,
        metadata_file: &str,
    ) -> CatalogResult<Option<RegisteredIcebergSnapshot>> {
        self.inner
            .register_iceberg_table(database, table, metadata_file)
            .await
    }

    async fn stage_table_replacement(
        &self,
        database: &Namespace,
        table: &str,
        options: StageTableOptions,
    ) -> CatalogResult<sail_common_datafusion::catalog::TableReplacement> {
        let mut replacement = self
            .inner
            .stage_table_replacement(database, table, options)
            .await?;
        if matches!(self.config.api, OneLakeApiKind::Delta)
            && let Some(abfss) = normalize_onelake_location(&replacement.location)
        {
            replacement.location = abfss.clone();
            if let ReplacementAuthority::DeltaInPlaceReplace { execution, .. } =
                &mut replacement.authority
            {
                execution.table_identity.table_uri = Some(abfss);
            }
        }
        replacement.initial_credentials = None;
        Ok(replacement)
    }

    async fn publish_table_replacement(
        &self,
        replacement: sail_common_datafusion::catalog::TableReplacement,
        publication: TablePublication,
    ) -> CatalogResult<()> {
        self.inner
            .publish_table_replacement(replacement, publication)
            .await
    }

    fn create_table_metadata_requirement(
        &self,
        options: &CreateTableOptions,
    ) -> CatalogResult<CreateTableMetadataRequirement> {
        self.inner.create_table_metadata_requirement(options)
    }

    fn lakehouse_capabilities(&self) -> Vec<LakehouseCapability> {
        self.inner
            .lakehouse_capabilities()
            .into_iter()
            .filter(|capability| *capability != LakehouseCapability::CredentialVending)
            .collect()
    }

    async fn get_lakehouse_table(
        &self,
        database: &Namespace,
        table: &str,
        request: ResolveLakehouseTableRequest,
    ) -> CatalogResult<(TableStatus, LakehouseResolvedTable)> {
        let (status, resolved) = self
            .inner
            .get_lakehouse_table(database, table, request)
            .await?;
        Ok((
            self.normalize_table_status(status),
            self.normalize_resolved_table(resolved),
        ))
    }

    async fn resolve_lakehouse_table(
        &self,
        database: &Namespace,
        table: &str,
        status: &TableStatus,
        request: ResolveLakehouseTableRequest,
    ) -> CatalogResult<LakehouseResolvedTable> {
        let resolved = self
            .inner
            .resolve_lakehouse_table(database, table, status, request)
            .await?;
        Ok(self.normalize_resolved_table(resolved))
    }

    async fn plan_lakehouse_create(
        &self,
        database: &Namespace,
        table: &str,
        request: LakehouseCreateRequest,
    ) -> CatalogResult<LakehouseCreatePlan> {
        let mut plan = self
            .inner
            .plan_lakehouse_create(database, table, request)
            .await?;
        plan.table = self.normalize_resolved_table(plan.table);
        if let Some(staged) = &mut plan.staged {
            staged.initial_credentials = None;
        }
        Ok(plan)
    }

    async fn begin_table_access(
        &self,
        database: &Namespace,
        table: &str,
        request: BeginTableAccessRequest,
    ) -> CatalogResult<TableAccessSession> {
        let mut session = self
            .inner
            .begin_table_access(database, table, request)
            .await?;
        if matches!(self.config.api, OneLakeApiKind::Delta)
            && let Some(url) = session.context.table_identity.table_uri.take()
        {
            session.context.table_identity.table_uri =
                Some(normalize_onelake_location(&url).unwrap_or(url));
        }
        session.initial_credentials = None;
        Ok(session)
    }

    async fn get_table_storage_credentials(
        &self,
        _database: &Namespace,
        _table: &str,
        _request: TableStorageCredentialsRequest,
    ) -> CatalogResult<Option<TableStorageCredentials>> {
        // OneLake accesses `abfss://...@onelake.dfs.fabric.microsoft.com` using
        // Microsoft Entra environment/session credentials rather than Unity Catalog
        // vended storage credentials.
        Ok(None)
    }

    async fn plan_lakehouse_scan(
        &self,
        database: &Namespace,
        table: &str,
        request: LakehouseScanPlanningRequest,
    ) -> CatalogResult<LakehouseScanPlanningResponse> {
        self.inner
            .plan_lakehouse_scan(database, table, request)
            .await
    }

    async fn commit_lakehouse_table(
        &self,
        database: &Namespace,
        table: &str,
        request: LakehouseCommitRequest,
    ) -> CatalogResult<LakehouseCommitOutcome> {
        self.inner
            .commit_lakehouse_table(database, table, request)
            .await
    }

    async fn commit_delta_table(
        &self,
        database: &Namespace,
        table: &str,
        commit: DeltaCatalogCommit,
    ) -> CatalogResult<DeltaCommitOutcome> {
        self.inner.commit_delta_table(database, table, commit).await
    }

    async fn get_delta_ratified_commits(
        &self,
        database: &Namespace,
        table: &str,
        request: DeltaRatifiedCommitRequest,
    ) -> CatalogResult<DeltaRatifiedCommitResponse> {
        self.inner
            .get_delta_ratified_commits(database, table, request)
            .await
    }

    async fn get_table(&self, database: &Namespace, table: &str) -> CatalogResult<TableStatus> {
        let status = self.inner.get_table(database, table).await?;
        Ok(self.normalize_table_status(status))
    }

    async fn list_tables(&self, database: &Namespace) -> CatalogResult<Vec<TableStatus>> {
        let statuses = self.inner.list_tables(database).await?;
        Ok(self.normalize_table_statuses(statuses))
    }

    async fn drop_table(
        &self,
        database: &Namespace,
        table: &str,
        options: DropTableOptions,
    ) -> CatalogResult<()> {
        self.inner.drop_table(database, table, options).await
    }

    async fn rename_table(
        &self,
        database: &Namespace,
        table: &str,
        destination_database: &Namespace,
        destination_table: &str,
    ) -> CatalogResult<()> {
        self.inner
            .rename_table(database, table, destination_database, destination_table)
            .await
    }

    async fn alter_table(
        &self,
        database: &Namespace,
        table: &str,
        options: AlterTableOptions,
    ) -> CatalogResult<()> {
        self.inner.alter_table(database, table, options).await
    }

    async fn create_view(
        &self,
        database: &Namespace,
        view: &str,
        options: CreateViewOptions,
    ) -> CatalogResult<TableStatus> {
        let status = self.inner.create_view(database, view, options).await?;
        Ok(self.normalize_table_status(status))
    }

    async fn get_view(&self, database: &Namespace, view: &str) -> CatalogResult<TableStatus> {
        let status = self.inner.get_view(database, view).await?;
        Ok(self.normalize_table_status(status))
    }

    async fn list_views(&self, database: &Namespace) -> CatalogResult<Vec<TableStatus>> {
        let statuses = self.inner.list_views(database).await?;
        Ok(self.normalize_table_statuses(statuses))
    }

    async fn drop_view(
        &self,
        database: &Namespace,
        view: &str,
        options: DropViewOptions,
    ) -> CatalogResult<()> {
        self.inner.drop_view(database, view, options).await
    }
}

#[expect(clippy::unwrap_used)]
#[cfg(test)]
mod tests {
    use std::sync::Mutex;

    use sail_catalog::error::CatalogError;

    use super::*;

    type RenameCall = (Namespace, String, Namespace, String);

    struct RecordingCatalog {
        calls: Mutex<Vec<RenameCall>>,
        result: Mutex<Option<CatalogResult<()>>>,
    }

    #[async_trait::async_trait]
    impl CatalogProvider for RecordingCatalog {
        fn get_name(&self) -> &str {
            "recording"
        }

        async fn rename_table(
            &self,
            database: &Namespace,
            table: &str,
            destination_database: &Namespace,
            destination_table: &str,
        ) -> CatalogResult<()> {
            self.calls.lock().unwrap().push((
                database.clone(),
                table.into(),
                destination_database.clone(),
                destination_table.into(),
            ));
            self.result.lock().unwrap().take().unwrap()
        }

        async fn create_database(
            &self,
            _: &Namespace,
            _: CreateDatabaseOptions,
        ) -> CatalogResult<DatabaseStatus> {
            unreachable!()
        }

        async fn get_database(&self, _: &Namespace) -> CatalogResult<DatabaseStatus> {
            unreachable!()
        }

        async fn list_databases(
            &self,
            _: Option<&Namespace>,
        ) -> CatalogResult<Vec<DatabaseStatus>> {
            unreachable!()
        }

        async fn drop_database(&self, _: &Namespace, _: DropDatabaseOptions) -> CatalogResult<()> {
            unreachable!()
        }

        async fn create_table(
            &self,
            _: &Namespace,
            _: &str,
            _: CreateTableOptions,
        ) -> CatalogResult<TableStatus> {
            unreachable!()
        }

        async fn get_table(&self, _: &Namespace, _: &str) -> CatalogResult<TableStatus> {
            unreachable!()
        }

        async fn list_tables(&self, _: &Namespace) -> CatalogResult<Vec<TableStatus>> {
            unreachable!()
        }

        async fn drop_table(
            &self,
            _: &Namespace,
            _: &str,
            _: DropTableOptions,
        ) -> CatalogResult<()> {
            unreachable!()
        }

        async fn alter_table(
            &self,
            _: &Namespace,
            _: &str,
            _: AlterTableOptions,
        ) -> CatalogResult<()> {
            unreachable!()
        }

        async fn create_view(
            &self,
            _: &Namespace,
            _: &str,
            _: CreateViewOptions,
        ) -> CatalogResult<TableStatus> {
            unreachable!()
        }

        async fn get_view(&self, _: &Namespace, _: &str) -> CatalogResult<TableStatus> {
            unreachable!()
        }

        async fn list_views(&self, _: &Namespace) -> CatalogResult<Vec<TableStatus>> {
            unreachable!()
        }

        async fn drop_view(&self, _: &Namespace, _: &str, _: DropViewOptions) -> CatalogResult<()> {
            unreachable!()
        }

        async fn stage_table_replacement(
            &self,
            database: &Namespace,
            table: &str,
            _options: StageTableOptions,
        ) -> CatalogResult<sail_common_datafusion::catalog::TableReplacement> {
            self.calls.lock().unwrap().push((
                database.clone(),
                table.into(),
                database.clone(),
                "stage".into(),
            ));
            self.result.lock().unwrap().take().unwrap()?;
            Ok(sail_common_datafusion::catalog::TableReplacement {
                migration_backup: None,
                catalog_table: vec!["onelake".into(), database.head.to_string(), table.into()],
                authority: sail_common_datafusion::catalog::ReplacementAuthority::Path {
                    catalog_generation: 1,
                    database_generation: 1,
                    table_generation: 1,
                },
                require_existing: false,
                existing: false,
                columns: vec![],
                location: "abfss://workspace@onelake.dfs.fabric.microsoft.com/item/Tables/t".into(),
                format: "iceberg".into(),
                partition_by: vec![],
                sort_by: vec![],
                properties: vec![],
                property_updates: vec![],
                is_external: false,
                initial_credentials: None,
            })
        }

        async fn publish_table_replacement(
            &self,
            replacement: sail_common_datafusion::catalog::TableReplacement,
            publication: TablePublication,
        ) -> CatalogResult<()> {
            publication.await?;
            let database = Namespace {
                head: replacement.catalog_table[1].clone().into(),
                tail: vec![],
            };
            self.calls.lock().unwrap().push((
                database.clone(),
                replacement.catalog_table[2].clone(),
                database,
                "publish".into(),
            ));
            self.result.lock().unwrap().take().unwrap()
        }

        async fn resolve_lakehouse_table(
            &self,
            _database: &Namespace,
            _table: &str,
            status: &TableStatus,
            request: ResolveLakehouseTableRequest,
        ) -> CatalogResult<LakehouseResolvedTable> {
            use sail_common_datafusion::catalog::{
                ScopedTableStorageCredentials, StorageAccess, StorageCredential,
                TableStorageCredentials,
            };

            let mut resolved = sail_catalog::lakehouse::resolve_lakehouse_table_status(
                "recording",
                request.catalog_table,
                status,
                request.operation,
                &[],
            );
            resolved.initial_credentials = Some(vec![ScopedTableStorageCredentials {
                location: "abfss://workspace@onelake.dfs.fabric.microsoft.com/item/Tables/orders"
                    .into(),
                credentials: TableStorageCredentials {
                    credential: StorageCredential::AzureSas {
                        token: "?sv=2024-01-01&sig=test".into(),
                    },
                    expires_at_ms: None,
                    access: StorageAccess::Read,
                },
            }]);
            Ok(resolved)
        }
    }

    async fn recorded_rename(api: OneLakeApiKind, result: CatalogResult<()>) -> CatalogResult<()> {
        let inner = Arc::new(RecordingCatalog {
            calls: Mutex::new(Vec::new()),
            result: Mutex::new(Some(result)),
        });
        let provider = OneLakeCatalogProvider {
            name: "onelake".into(),
            config: OneLakeCatalogConfig {
                workspace: "workspace".into(),
                item_name: "item".into(),
                item_type: Some("Lakehouse".into()),
                api,
            },
            inner: inner.clone(),
        };
        let source = Namespace {
            head: "item.Lakehouse".into(),
            tail: vec!["Source.Schema".into(), "nested".into()],
        };
        let destination = Namespace {
            head: "Other.Item".into(),
            tail: vec!["Destination Schema".into(), "leaf".into()],
        };
        let result = provider
            .rename_table(&source, "Source.Table", &destination, "Destination Table")
            .await;
        assert_eq!(
            *inner.calls.lock().unwrap(),
            vec![(
                source,
                "Source.Table".into(),
                destination,
                "Destination Table".into()
            )]
        );
        result
    }

    #[tokio::test]
    async fn rename_table_forwards_identifiers_and_success() {
        for api in [OneLakeApiKind::Delta, OneLakeApiKind::Iceberg] {
            recorded_rename(api, Ok(())).await.unwrap();
        }
    }

    #[tokio::test]
    async fn rename_table_preserves_inner_errors() {
        for api in [OneLakeApiKind::Delta, OneLakeApiKind::Iceberg] {
            let error =
                recorded_rename(api, Err(CatalogError::NotSupported("remote rename".into())))
                    .await
                    .unwrap_err();
            assert!(
                matches!(error, CatalogError::NotSupported(message) if message == "remote rename")
            );
            let error = recorded_rename(api, Err(CatalogError::External("remote failure".into())))
                .await
                .unwrap_err();
            assert!(
                matches!(error, CatalogError::External(message) if message == "remote failure")
            );
        }
    }

    #[tokio::test]
    async fn table_replacement_forwards_stage_and_publish_to_inner() {
        let inner = Arc::new(RecordingCatalog {
            calls: Mutex::new(Vec::new()),
            result: Mutex::new(Some(Ok(()))),
        });
        let provider = OneLakeCatalogProvider {
            name: "onelake".into(),
            config: OneLakeCatalogConfig {
                workspace: "workspace".into(),
                item_name: "item".into(),
                item_type: Some("Lakehouse".into()),
                api: OneLakeApiKind::Iceberg,
            },
            inner: inner.clone(),
        };
        let database = Namespace {
            head: "dbo".into(),
            tail: vec![],
        };
        let options = StageTableOptions::Definition(CreateTableOptions {
            columns: vec![],
            comment: None,
            constraints: vec![],
            location: None,
            format: "iceberg".into(),
            partition_by: vec![],
            sort_by: vec![],
            bucket_by: None,
            mode: sail_catalog::provider::CreateTableMode::CreateOrReplace,
            properties: vec![],
            is_external: false,
            is_write_precondition: true,
            staged: None,
        });
        let replacement = provider
            .stage_table_replacement(&database, "orders", options)
            .await
            .unwrap();
        *inner.result.lock().unwrap() = Some(Ok(()));
        provider
            .publish_table_replacement(replacement, Box::pin(async { Ok(()) }))
            .await
            .unwrap();
        assert_eq!(
            *inner.calls.lock().unwrap(),
            vec![
                (
                    database.clone(),
                    "orders".into(),
                    database.clone(),
                    "stage".into()
                ),
                (
                    database.clone(),
                    "orders".into(),
                    database,
                    "publish".into()
                ),
            ]
        );
    }

    #[test]
    fn normalize_onelake_location_handles_each_form() {
        // Iceberg: workspace-relative namespace location -> abfss (the reported bug).
        assert_eq!(
            normalize_onelake_location("OneLake_LakeSail_Testing/LakeSail.Lakehouse/Tables/dbo")
                .as_deref(),
            Some(
                "abfss://OneLake_LakeSail_Testing@onelake.dfs.fabric.microsoft.com/LakeSail.Lakehouse/Tables/dbo"
            ),
        );
        // Delta/Unity: absolute https OneLake URL -> abfss (unchanged from before).
        assert_eq!(
            normalize_onelake_location(
                "https://onelake.dfs.fabric.microsoft.com/ws/item.Lakehouse/Tables/dbo/t",
            )
            .as_deref(),
            Some("abfss://ws@onelake.dfs.fabric.microsoft.com/item.Lakehouse/Tables/dbo/t"),
        );
        // Already absolute -> None so the caller keeps the original (never double-convert).
        assert_eq!(
            normalize_onelake_location("abfss://ws@onelake.dfs.fabric.microsoft.com/x"),
            None,
        );
        assert_eq!(normalize_onelake_location("s3://bucket/x"), None);
        // Single-slash scheme: `Url::parse` should detect it.
        assert_eq!(normalize_onelake_location("file:/tmp/onelake"), None);
        // Degenerate inputs -> no conversion.
        assert_eq!(normalize_onelake_location("single-segment"), None);
        assert_eq!(normalize_onelake_location("ws/"), None);
    }

    #[tokio::test]
    async fn get_table_storage_credentials_returns_none() {
        for api in [OneLakeApiKind::Delta, OneLakeApiKind::Iceberg] {
            let inner = Arc::new(RecordingCatalog {
                calls: Mutex::new(Vec::new()),
                result: Mutex::new(None),
            });
            let provider = OneLakeCatalogProvider {
                name: "onelake".into(),
                config: OneLakeCatalogConfig {
                    workspace: "workspace".into(),
                    item_name: "item".into(),
                    item_type: Some("Lakehouse".into()),
                    api,
                },
                inner,
            };
            let database = Namespace {
                head: "dbo".into(),
                tail: vec![],
            };
            let creds = provider
                .get_table_storage_credentials(
                    &database,
                    "orders",
                    TableStorageCredentialsRequest {
                        location:
                            "abfss://workspace@onelake.dfs.fabric.microsoft.com/item/Tables/orders"
                                .into(),
                        access: sail_common_datafusion::catalog::StorageAccess::Read,
                        staging_table_id: None,
                        s3_defaults: None,
                    },
                )
                .await
                .unwrap();
            assert_eq!(creds, None);
        }
    }

    #[test]
    fn lakehouse_capabilities_excludes_credential_vending() {
        for api in [OneLakeApiKind::Delta, OneLakeApiKind::Iceberg] {
            let provider = OneLakeCatalogProvider::new(
                "onelake".into(),
                "workspace".into(),
                "item".into(),
                Some("Lakehouse".into()),
                api,
                Some("test-token".into()),
            )
            .unwrap();
            let capabilities = provider.lakehouse_capabilities();
            assert!(
                !capabilities.contains(&LakehouseCapability::CredentialVending),
                "OneLake ({api:?}) must not advertise CredentialVending: {capabilities:?}"
            );
            if matches!(api, OneLakeApiKind::Iceberg) {
                assert!(
                    capabilities.contains(&LakehouseCapability::IcebergRestCommit),
                    "OneLake Iceberg should preserve non-vending Iceberg capabilities: {capabilities:?}"
                );
            }
        }
    }

    #[tokio::test]
    async fn resolve_lakehouse_table_clears_initial_credentials() {
        use sail_common_datafusion::catalog::{LakehouseOperation, TableKind};

        for api in [OneLakeApiKind::Delta, OneLakeApiKind::Iceberg] {
            let inner = Arc::new(RecordingCatalog {
                calls: Mutex::new(Vec::new()),
                result: Mutex::new(None),
            });
            let provider = OneLakeCatalogProvider {
                name: "onelake".into(),
                config: OneLakeCatalogConfig {
                    workspace: "workspace".into(),
                    item_name: "item".into(),
                    item_type: Some("Lakehouse".into()),
                    api,
                },
                inner,
            };
            let database = Namespace {
                head: "dbo".into(),
                tail: vec![],
            };
            let status = TableStatus {
                catalog: Some("onelake".into()),
                database: vec!["dbo".into()],
                name: "orders".into(),
                kind: TableKind::Table {
                    columns: vec![],
                    comment: None,
                    constraints: vec![],
                    location: Some(if matches!(api, OneLakeApiKind::Delta) {
                        "https://onelake.dfs.fabric.microsoft.com/workspace/item.Lakehouse/Tables/dbo/orders"
                            .into()
                    } else {
                        "abfss://workspace@onelake.dfs.fabric.microsoft.com/item/Tables/orders"
                            .into()
                    }),
                    format: if matches!(api, OneLakeApiKind::Delta) {
                        "delta".into()
                    } else {
                        "iceberg".into()
                    },
                    partition_by: vec![],
                    sort_by: vec![],
                    bucket_by: None,
                    properties: vec![],
                    is_external: false,
                },
            };
            let resolved = provider
                .resolve_lakehouse_table(
                    &database,
                    "orders",
                    &status,
                    ResolveLakehouseTableRequest {
                        catalog_table: vec!["onelake".into(), "dbo".into(), "orders".into()],
                        operation: LakehouseOperation::Read,
                        requested_format: None,
                        options: vec![],
                    },
                )
                .await
                .unwrap();
            assert_eq!(resolved.initial_credentials, None);
            if matches!(api, OneLakeApiKind::Delta) {
                let expected = "abfss://workspace@onelake.dfs.fabric.microsoft.com/item.Lakehouse/Tables/dbo/orders";
                assert_eq!(resolved.status.location.as_deref(), Some(expected));
                assert_eq!(
                    resolved.execution.table_identity.table_uri.as_deref(),
                    Some(expected)
                );
            }
        }
    }
}
