// SPDX-License-Identifier: Apache-2.0

use std::collections::HashMap;
use std::sync::Arc;

use sail_catalog::credentials::CatalogCredentials;
use sail_catalog::error::{CatalogError, CatalogResult};
use sail_catalog::lakehouse::{
    BeginTableAccessRequest, DeltaCommitOutcome, DeltaInPlaceReplacePlan,
    DeltaInPlaceReplaceRequest, DeltaRatifiedCommitRequest, DeltaRatifiedCommitResponse,
    LakehouseCapability, LakehouseCommitOutcome, LakehouseCommitRequest, LakehouseCreatePlan,
    LakehouseCreateRequest, LakehouseResolvedTable, LakehouseScanPlanningRequest,
    LakehouseScanPlanningResponse, RegisterStagedDeltaTableRequest, ResolveLakehouseTableRequest,
    StagedTableReplacement, TableAccessPurpose, TableAccessSession, TableStorageCredentialsRequest,
    TableStorageCredentialsUpdate,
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
    CommitAuthority, DatabaseStatus, LakehouseAuthority, TableStatus, TableStorageCredentials,
};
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
        vended_credentials: bool,
    ) -> CatalogResult<Self> {
        Self::new_with_endpoint(
            name,
            workspace,
            item_name,
            item_type,
            api,
            bearer_token,
            vended_credentials,
            None,
        )
    }

    pub fn new_with_endpoint(
        name: String,
        workspace: String,
        item_name: String,
        item_type: Option<String>,
        api: OneLakeApiKind,
        bearer_token: Option<String>,
        vended_credentials: bool,
        endpoint_override: Option<String>,
    ) -> CatalogResult<Self> {
        let credentials = match bearer_token {
            Some(bearer_token) => OneLakeCredentials::Static { bearer_token },
            None => OneLakeCredentials::Dynamic {
                workspace: workspace.clone(),
                provider: tokio::sync::RwLock::new(None),
            },
        };
        let credentials = Arc::new(credentials) as Arc<dyn CatalogCredentials>;
        // `<workspace>/<item>.<type>` for friendly names, or
        // `<workspaceId>/<itemId>`(no type segment) for GUIDs
        let item_path = onelake_item_path(&workspace, &item_name, item_type.as_deref());
        let inner: Arc<dyn CatalogProvider> = match api {
            OneLakeApiKind::Delta => {
                let base_endpoint = endpoint_override
                    .as_deref()
                    .map(|s| s.trim_end_matches('/'))
                    .unwrap_or(ONE_LAKE_DELTA_ENDPOINT);
                let allow_http_url = endpoint_override
                    .as_deref()
                    .is_some_and(|ep| ep.starts_with("http://"));
                let uri = format!("{base_endpoint}/{item_path}/api/2.1/unity-catalog");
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
                            vended_credentials,
                            allow_http_url,
                        },
                    )?
                    // OneLake exposes the `/api/2.1/unity-catalog` table surface and does
                    // not implement Unity Catalog's `/delta/v1` Delta REST API endpoints.
                    .with_legacy_delta_api()
                    // Normalize OneLake `https://onelake.dfs.fabric.microsoft.com/...` URLs
                    // to `abfss://...` uniformly inside UnityCatalogProvider (including
                    // internal comparisons such as in-place Delta REPLACE TABLE).
                    .with_location_normalizer(normalize_onelake_https_location),
                )
            }
            OneLakeApiKind::Iceberg => {
                let uri = endpoint_override
                    .as_deref()
                    .map(|s| s.trim_end_matches('/').to_string())
                    .unwrap_or_else(|| ONE_LAKE_ICEBERG_ENDPOINT.to_string());
                let mut properties = HashMap::new();
                properties.insert(REST_CATALOG_PROP_URI.to_string(), uri);
                properties.insert(REST_CATALOG_PROP_WAREHOUSE.to_string(), item_path);
                Arc::new(IcebergRestCatalogProvider::new(
                    name.clone(),
                    IcebergRestCatalogOptions {
                        credentials,
                        properties,
                        sigv4: None,
                        vended_credentials,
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
        } else {
            // OneLake's Iceberg REST API returns the namespace `location` as a workspace-relative
            // path (e.g. `workspace/item.Type/Tables/schema`). Convert it to an absolute `abfss://`
            // URL so downstream Iceberg writers receive an absolute location.
            if let Some(location) = status.location.take() {
                status.location = Some(normalize_onelake_location(&location).unwrap_or(location));
            }
            // Keep the mirrored `location` property consistent with the field above
            // (DESCRIBE DATABASE EXTENDED surfaces both).
            for (key, value) in status.properties.iter_mut() {
                if key.eq_ignore_ascii_case("location")
                    && let Some(abfss) = normalize_onelake_location(value)
                {
                    *value = abfss;
                }
            }
        }
        status
    }

    fn normalize_table_status(&self, mut status: TableStatus) -> TableStatus {
        if matches!(self.config.api, OneLakeApiKind::Delta) {
            status.database = self.normalize_delta_database(status.database);
        }
        status
    }

    fn normalize_delta_database(&self, database: Vec<String>) -> Vec<String> {
        let catalog_lower = self.catalog_name().to_lowercase();
        if database
            .first()
            .is_some_and(|x| x.to_lowercase() == catalog_lower)
            || (self.config.item_type.is_none() && database.len() == 2)
        {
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

// Converts OneLake's absolute `https://` DFS location form into `abfss://`:
//   From: https://onelake.dfs.fabric.microsoft.com/workspace/item.ItemType/Tables/schema/table
//   To:   abfss://workspace@onelake.dfs.fabric.microsoft.com/item.ItemType/Tables/schema/table
fn normalize_onelake_https_location(location: &str) -> Option<String> {
    let trimmed = location.trim();
    let rest = trimmed.strip_prefix("https://onelake.dfs.fabric.microsoft.com/")?;
    let (workspace, rest) = rest.split_once('/')?;
    (!workspace.is_empty() && !rest.is_empty())
        .then(|| format!("abfss://{workspace}@onelake.dfs.fabric.microsoft.com/{rest}"))
}

// OneLake reports locations in different forms depending on the API:
// - Delta (Unity) returns an absolute `https://` URL:
//   From: https://onelake.dfs.fabric.microsoft.com/workspace/item.ItemType/Tables/schema/table
//   To:   abfss://workspace@onelake.dfs.fabric.microsoft.com/item.ItemType/Tables/schema/table
// - Iceberg (REST) returns the namespace `location` as a workspace-relative path:
//   From: workspace/item.ItemType/Tables/schema
//   To:   abfss://workspace@onelake.dfs.fabric.microsoft.com/item.ItemType/Tables/schema
fn normalize_onelake_location(location: &str) -> Option<String> {
    if let Some(abfss) = normalize_onelake_https_location(location) {
        return Some(abfss);
    }
    let trimmed = location.trim();
    if Url::parse(trimmed)
        .ok()
        .is_some_and(|url| url.scheme().len() > 1)
    {
        // Already absolute with another scheme (e.g., `abfss://`, `file://`, ...).
        return None;
    }
    let (workspace, rest) = trimmed.split_once('/')?;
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
        if matches!(self.config.api, OneLakeApiKind::Delta)
            && self.config.item_type.is_none()
            && database.tail.len() == 1
        {
            return Namespace {
                head: Arc::from(self.catalog_name()),
                tail: database.tail.clone(),
            };
        }
        self.inner.canonical_namespace(database)
    }

    fn canonical_list_databases_prefix(&self, prefix: Option<&Namespace>) -> Option<Namespace> {
        self.inner.canonical_list_databases_prefix(prefix)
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
        if matches!(self.config.api, OneLakeApiKind::Delta) {
            return Err(CatalogError::NotSupported(
                "OneLake Delta Table API is read-only and does not support creating databases"
                    .to_string(),
            ));
        }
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
        if matches!(self.config.api, OneLakeApiKind::Delta) {
            return Err(CatalogError::NotSupported(
                "OneLake Delta Table API is read-only and does not support dropping databases"
                    .to_string(),
            ));
        }
        self.inner.drop_database(database, options).await
    }

    async fn create_table(
        &self,
        database: &Namespace,
        table: &str,
        options: CreateTableOptions,
    ) -> CatalogResult<TableStatus> {
        if matches!(self.config.api, OneLakeApiKind::Delta) {
            return Err(CatalogError::NotSupported(
                "OneLake Delta Table API is read-only and does not support creating tables"
                    .to_string(),
            ));
        }
        let status = self.inner.create_table(database, table, options).await?;
        Ok(self.normalize_table_status(status))
    }

    async fn create_table_with_credentials(
        &self,
        database: &Namespace,
        table: &str,
        options: CreateTableOptions,
    ) -> CatalogResult<(TableStatus, TableStorageCredentialsUpdate)> {
        if matches!(self.config.api, OneLakeApiKind::Delta) {
            return Err(CatalogError::NotSupported(
                "OneLake Delta Table API is read-only and does not support creating tables"
                    .to_string(),
            ));
        }
        let (status, credentials) = self
            .inner
            .create_table_with_credentials(database, table, options)
            .await?;
        Ok((self.normalize_table_status(status), credentials))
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

    async fn register_staged_delta_table(
        &self,
        database: &Namespace,
        table: &str,
        request: RegisterStagedDeltaTableRequest,
    ) -> CatalogResult<TableStatus> {
        if matches!(self.config.api, OneLakeApiKind::Delta) {
            return Err(CatalogError::NotSupported(
                "OneLake Delta Table API is read-only and does not support staged Delta registration"
                    .to_string(),
            ));
        }
        let status = self
            .inner
            .register_staged_delta_table(database, table, request)
            .await?;
        Ok(self.normalize_table_status(status))
    }

    async fn prepare_delta_in_place_replace(
        &self,
        database: &Namespace,
        table: &str,
        request: DeltaInPlaceReplaceRequest,
    ) -> CatalogResult<Option<DeltaInPlaceReplacePlan>> {
        if matches!(self.config.api, OneLakeApiKind::Delta) {
            return Err(CatalogError::NotSupported(
                "OneLake Delta Table API is read-only and does not support replacing tables"
                    .to_string(),
            ));
        }
        self.inner
            .prepare_delta_in_place_replace(database, table, request)
            .await
    }

    async fn stage_table_replacement(
        &self,
        database: &Namespace,
        table: &str,
        options: StageTableOptions,
    ) -> CatalogResult<Option<StagedTableReplacement>> {
        if matches!(self.config.api, OneLakeApiKind::Delta) {
            return Err(CatalogError::NotSupported(
                "OneLake Delta Table API is read-only and does not support replacing tables"
                    .to_string(),
            ));
        }
        self.inner
            .stage_table_replacement(database, table, options)
            .await
    }

    async fn publish_table_replacement(
        &self,
        replacement: sail_common_datafusion::catalog::TableReplacement,
        publication: TablePublication,
    ) -> CatalogResult<()> {
        if matches!(self.config.api, OneLakeApiKind::Delta) {
            return Err(CatalogError::NotSupported(
                "OneLake Delta Table API is read-only and does not support replacing tables"
                    .to_string(),
            ));
        }
        self.inner
            .publish_table_replacement(replacement, publication)
            .await
    }

    fn create_table_metadata_requirement(
        &self,
        options: &CreateTableOptions,
    ) -> CatalogResult<CreateTableMetadataRequirement> {
        if matches!(self.config.api, OneLakeApiKind::Delta) {
            return Err(CatalogError::NotSupported(
                "OneLake Delta Table API is read-only and does not support creating tables"
                    .to_string(),
            ));
        }
        self.inner.create_table_metadata_requirement(options)
    }

    fn lakehouse_capabilities(&self) -> Vec<LakehouseCapability> {
        if matches!(self.config.api, OneLakeApiKind::Delta) {
            vec![]
        } else {
            self.inner.lakehouse_capabilities()
        }
    }

    async fn get_lakehouse_table(
        &self,
        database: &Namespace,
        table: &str,
        request: ResolveLakehouseTableRequest,
    ) -> CatalogResult<(TableStatus, LakehouseResolvedTable)> {
        if matches!(self.config.api, OneLakeApiKind::Delta) {
            if !matches!(
                request.operation,
                sail_common_datafusion::catalog::LakehouseOperation::Read
            ) {
                return Err(CatalogError::NotSupported(
                    "OneLake Delta Table API is read-only and does not support modifying tables"
                        .to_string(),
                ));
            }
            let status = self.get_table(database, table).await?;
            let resolved = self
                .resolve_lakehouse_table(database, table, &status, request)
                .await?;
            return Ok((status, resolved));
        }
        let (status, resolved) = self
            .inner
            .get_lakehouse_table(database, table, request)
            .await?;
        Ok((self.normalize_table_status(status), resolved))
    }

    async fn resolve_lakehouse_table(
        &self,
        database: &Namespace,
        table: &str,
        status: &TableStatus,
        request: ResolveLakehouseTableRequest,
    ) -> CatalogResult<LakehouseResolvedTable> {
        if matches!(self.config.api, OneLakeApiKind::Delta) {
            if !matches!(
                request.operation,
                sail_common_datafusion::catalog::LakehouseOperation::Read
            ) {
                return Err(CatalogError::NotSupported(
                    "OneLake Delta Table API is read-only and does not support modifying tables"
                        .to_string(),
                ));
            }
            let mut resolved = sail_catalog::lakehouse::resolve_lakehouse_table_status(
                self.get_name(),
                request.catalog_table,
                status,
                request.operation,
                &[],
            );
            resolved.execution.commit = CommitAuthority::ReadOnly;
            match &mut resolved.execution.authority {
                LakehouseAuthority::CatalogRegistered { commit, .. }
                | LakehouseAuthority::CatalogAuthoritative { commit, .. } => {
                    *commit = CommitAuthority::ReadOnly;
                }
                _ => {}
            }
            return Ok(resolved);
        }
        self.inner
            .resolve_lakehouse_table(database, table, status, request)
            .await
    }

    async fn plan_lakehouse_create(
        &self,
        database: &Namespace,
        table: &str,
        request: LakehouseCreateRequest,
    ) -> CatalogResult<LakehouseCreatePlan> {
        if matches!(self.config.api, OneLakeApiKind::Delta) {
            return Err(CatalogError::NotSupported(
                "OneLake Delta Table API is read-only and does not support creating tables"
                    .to_string(),
            ));
        }
        self.inner
            .plan_lakehouse_create(database, table, request)
            .await
    }

    async fn begin_table_access(
        &self,
        database: &Namespace,
        table: &str,
        request: BeginTableAccessRequest,
    ) -> CatalogResult<TableAccessSession> {
        if matches!(self.config.api, OneLakeApiKind::Delta) {
            if matches!(
                request.purpose,
                TableAccessPurpose::DataWrite | TableAccessPurpose::Commit
            ) {
                return Err(CatalogError::NotSupported(
                    "OneLake Delta Table API is read-only and does not support modifying tables"
                        .to_string(),
                ));
            }
            return Err(CatalogError::UnsupportedCapability(
                "table access sessions".to_string(),
            ));
        }
        self.inner
            .begin_table_access(database, table, request)
            .await
    }

    async fn get_table_storage_credentials(
        &self,
        database: &Namespace,
        table: &str,
        request: TableStorageCredentialsRequest,
    ) -> CatalogResult<Option<TableStorageCredentials>> {
        if matches!(self.config.api, OneLakeApiKind::Delta) {
            return Err(CatalogError::UnsupportedCapability(
                "OneLake Delta Table API storage credential vending".to_string(),
            ));
        }
        self.inner
            .get_table_storage_credentials(database, table, request)
            .await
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
        if matches!(self.config.api, OneLakeApiKind::Delta) {
            return Err(CatalogError::UnsupportedCapability(
                "OneLake Delta Table API catalog commits".to_string(),
            ));
        }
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
        if matches!(self.config.api, OneLakeApiKind::Delta) {
            return Err(CatalogError::UnsupportedCapability(
                "OneLake Delta Table API ratified Delta commits".to_string(),
            ));
        }
        self.inner.commit_delta_table(database, table, commit).await
    }

    async fn get_delta_ratified_commits(
        &self,
        database: &Namespace,
        table: &str,
        request: DeltaRatifiedCommitRequest,
    ) -> CatalogResult<DeltaRatifiedCommitResponse> {
        if matches!(self.config.api, OneLakeApiKind::Delta) {
            return Err(CatalogError::UnsupportedCapability(
                "OneLake Delta Table API ratified Delta commits".to_string(),
            ));
        }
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
        if matches!(self.config.api, OneLakeApiKind::Delta) {
            return Err(CatalogError::NotSupported(
                "OneLake Delta Table API is read-only and does not support dropping tables"
                    .to_string(),
            ));
        }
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
        if matches!(self.config.api, OneLakeApiKind::Delta) {
            return Err(CatalogError::NotSupported(
                "OneLake Delta Table API is read-only and does not support altering tables"
                    .to_string(),
            ));
        }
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
        ) -> CatalogResult<Option<StagedTableReplacement>> {
            self.calls.lock().unwrap().push((
                database.clone(),
                table.into(),
                database.clone(),
                "stage".into(),
            ));
            self.result.lock().unwrap().take().unwrap()?;
            Ok(Some(StagedTableReplacement::without_credentials(
                sail_common_datafusion::catalog::TableReplacement {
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
                    location: "abfss://workspace@onelake.dfs.fabric.microsoft.com/item/Tables/t"
                        .into(),
                    format: "iceberg".into(),
                    partition_by: vec![],
                    sort_by: vec![],
                    properties: vec![],
                    property_updates: vec![],
                    is_external: false,
                },
            )))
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
        });
        let staged = provider
            .stage_table_replacement(&database, "orders", options)
            .await
            .unwrap()
            .unwrap();
        *inner.result.lock().unwrap() = Some(Ok(()));
        provider
            .publish_table_replacement(staged.replacement, Box::pin(async { Ok(()) }))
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

    #[test]
    fn vended_credentials_enabled_forwards_from_inner() {
        for api in [OneLakeApiKind::Delta, OneLakeApiKind::Iceberg] {
            for enabled in [false, true] {
                let provider = OneLakeCatalogProvider::new(
                    "onelake".into(),
                    "workspace".into(),
                    "item".into(),
                    Some("Lakehouse".into()),
                    api,
                    Some("token".into()),
                    enabled,
                )
                .unwrap();
                assert_eq!(provider.vended_credentials_enabled(), enabled);
            }
        }
    }

    #[test]
    fn normalize_delta_database_strips_catalog_for_friendly_and_guid_configs() {
        let make_provider = |item_name: &str, item_type: Option<&str>| OneLakeCatalogProvider {
            name: "onelake".into(),
            config: OneLakeCatalogConfig {
                workspace: "ws".into(),
                item_name: item_name.into(),
                item_type: item_type.map(str::to_string),
                api: OneLakeApiKind::Delta,
            },
            inner: Arc::new(RecordingCatalog {
                calls: Mutex::new(Vec::new()),
                result: Mutex::new(None),
            }),
        };

        let friendly = make_provider("lh", Some("Lakehouse"));
        assert_eq!(
            friendly.normalize_delta_database(vec!["lh.Lakehouse".into(), "dbo".into()]),
            vec!["dbo".to_string()],
        );
        assert_eq!(
            friendly.normalize_delta_database(vec!["other.Lakehouse".into(), "dbo".into()]),
            vec!["other.Lakehouse".to_string(), "dbo".to_string()],
        );

        let guid = make_provider("12345678-1234-1234-1234-123456789012", None);
        assert_eq!(
            guid.normalize_delta_database(vec!["my_lakehouse.Lakehouse".into(), "dbo".into()]),
            vec!["dbo".to_string()],
        );
        assert_eq!(
            guid.normalize_delta_database(vec!["dbo".into()]),
            vec!["dbo".to_string()],
        );
    }
}
