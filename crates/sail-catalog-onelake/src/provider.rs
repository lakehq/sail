// SPDX-License-Identifier: Apache-2.0

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use percent_encoding::{AsciiSet, NON_ALPHANUMERIC, percent_decode_str, utf8_percent_encode};
use reqwest::StatusCode;
use sail_catalog::credentials::CatalogCredentials;
use sail_catalog::error::{CatalogError, CatalogObject, CatalogResult};
use sail_catalog::lakehouse::{
    BeginTableAccessRequest, DeltaCommitOutcome, DeltaInPlaceReplacePlan,
    DeltaInPlaceReplaceRequest, DeltaRatifiedCommitRequest, DeltaRatifiedCommitResponse,
    LakehouseCapability, LakehouseCommitOutcome, LakehouseCommitRequest,
    LakehouseCreateMaterialization, LakehouseCreatePlan, LakehouseCreateRequest,
    LakehouseResolvedTable, LakehouseScanPlanningRequest, LakehouseScanPlanningResponse,
    PublishIcebergTableRequest, RegisterStagedDeltaTableRequest, ResolveLakehouseTableRequest,
    StagedTableReplacement, TableAccessSession, TableStorageCredentialsRequest,
    TableStorageCredentialsUpdate, plan_lakehouse_create_from_requirement,
    resolve_lakehouse_table_status,
};
use sail_catalog::provider::{
    AlterDatabaseOptions, AlterTableOptions, CatalogProvider, CreateDatabaseOptions,
    CreateTableMetadataRequirement, CreateTableOptions, CreateViewOptions, DropDatabaseOptions,
    DropTableOptions, DropViewOptions, LakeSourceCreateMetadataMode, Namespace,
    RegisteredIcebergSnapshot, StageTableOptions, TablePublication, UnregisteredIcebergTable,
    pack_replacement_columns,
};
use sail_catalog::storage_credentials::storage_route_matches_prefix;
use sail_catalog::utils::quote_names_if_needed;
use sail_catalog_iceberg::{
    IcebergRestCatalogOptions, IcebergRestCatalogProvider, REST_CATALOG_PROP_URI,
    REST_CATALOG_PROP_WAREHOUSE,
};
use sail_catalog_unity::{UnityCatalogOptions, UnityCatalogProvider};
use sail_common::utils::http::SAIL_USER_AGENT;
use sail_common_datafusion::catalog::delta::{
    DeltaCatalogCommit, DeltaCatalogMetadataSync, is_delta_coordinated_property,
};
use sail_common_datafusion::catalog::{
    DatabaseStatus, LakehouseFormat, LakehouseOperation, PartitionTransform, ReplacementAuthority,
    StorageCredential, StorageLocationPrefix, TableColumnStatus, TableKind, TableReplacement,
    TableStatus, TableStorageCredentials, canonical_storage_scheme, is_onelake_storage_host,
    onelake_paired_host,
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
const ONE_LAKE_DFS_ENDPOINT: &str = "https://onelake.dfs.fabric.microsoft.com";
const ONE_LAKE_DEFAULT_SCHEMA: &str = "dbo";

/// RFC 3986 unreserved characters kept literal in OneLake path segments.
const ONELAKE_SEGMENT_ENCODE_SET: &AsciiSet = &NON_ALPHANUMERIC
    .remove(b'-')
    .remove(b'.')
    .remove(b'_')
    .remove(b'~');

/// Configuration for OneLake catalog.
#[derive(Clone)]
pub struct OneLakeCatalogConfig {
    pub workspace: String,
    pub item_name: String,
    pub item_type: Option<String>,
    pub api: OneLakeApiKind,
}

/// Provider for Microsoft Fabric OneLake catalog.
///
/// This catalog uses the OneLake Table APIs and delegates protocol-specific catalog
/// behavior to the Iceberg REST or Unity Catalog providers.
///
/// For Schema-enabled Lakehouses using [`OneLakeApiKind::Delta`], OneLake's Unity Catalog
/// endpoint is read + delete only (`POST /schemas`, `POST /staging-tables`, and `POST /tables`
/// return HTTP 405) and automatically discovers schemas and Delta tables under
/// `Tables/<schema>/<table>`. This provider therefore materializes schemas via the OneLake
/// DFS directory API and Delta tables directly under `Tables/<schema>/<table>`. The Delta
/// log commit publishes the table independently of catalog discovery.
pub struct OneLakeCatalogProvider {
    name: String,
    config: OneLakeCatalogConfig,
    credentials: Arc<OneLakeCredentials>,
    forward_bearer_token: bool,
    http_client: reqwest::Client,
    dfs_endpoint: String,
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
        let credentials = match bearer_token {
            Some(bearer_token) => OneLakeCredentials::Static { bearer_token },
            None => OneLakeCredentials::Dynamic {
                provider: OnceCell::new(),
            },
        };
        let credentials = Arc::new(credentials);
        let http_client = reqwest::Client::builder()
            .user_agent(SAIL_USER_AGENT)
            .redirect(reqwest::redirect::Policy::none())
            .connect_timeout(Duration::from_secs(10))
            .timeout(Duration::from_secs(120))
            .build()
            .map_err(|e| {
                CatalogError::External(format!(
                    "Failed to build OneLake HTTP client: {}",
                    e.without_url()
                ))
            })?;
        let inner: Arc<dyn CatalogProvider> = match api {
            OneLakeApiKind::Delta => {
                let uri = onelake_delta_unity_uri(&workspace, &item_name, item_type.as_deref());
                let catalog_name = onelake_catalog_name(&item_name, item_type.as_deref());
                Arc::new(
                    UnityCatalogProvider::new(
                        name.clone(),
                        UnityCatalogOptions {
                            default_catalog: catalog_name,
                            uri,
                            credentials: credentials.clone(),
                            // The default of the Unity Catalog provider names products for
                            // Databricks, which do not concern OneLake.
                            user_agent: Some(SAIL_USER_AGENT.to_string()),
                            vended_credentials,
                        },
                    )?
                    // OneLake exposes the `/api/2.1/unity-catalog` table surface and does
                    // not implement Unity Catalog's `/delta/v1` Delta REST API endpoints.
                    .with_legacy_delta_api()
                    .with_schema_drop_error_classification()
                    // Normalize OneLake `https://onelake.dfs.fabric.microsoft.com/...` URLs
                    // to `abfss://...` uniformly inside UnityCatalogProvider (including
                    // internal comparisons such as in-place Delta REPLACE TABLE).
                    .with_location_normalizer(normalize_onelake_https_location),
                )
            }
            OneLakeApiKind::Iceberg => {
                // `<workspace>/<item>.<type>` for friendly names, or
                // `<workspaceId>/<itemId>` (no type segment) for GUIDs.
                // Iceberg REST query-encodes `warehouse` itself, so keep it raw.
                let item_path = onelake_item_path(&workspace, &item_name, item_type.as_deref());
                let uri = ONE_LAKE_ICEBERG_ENDPOINT.to_string();
                let mut properties = HashMap::new();
                properties.insert(REST_CATALOG_PROP_URI.to_string(), uri);
                properties.insert(REST_CATALOG_PROP_WAREHOUSE.to_string(), item_path);
                Arc::new(
                    IcebergRestCatalogProvider::new(
                        name.clone(),
                        IcebergRestCatalogOptions {
                            credentials: credentials.clone(),
                            properties,
                            sigv4: None,
                            vended_credentials,
                        },
                    )?
                    .with_onelake_compatibility(),
                )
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
            credentials,
            forward_bearer_token: false,
            http_client,
            dfs_endpoint: ONE_LAKE_DFS_ENDPOINT.to_string(),
            inner,
        })
    }

    /// Enable reuse of a static catalog token for Delta storage, including on workers.
    pub fn with_bearer_token_forwarding(mut self, enabled: bool) -> CatalogResult<Self> {
        if enabled
            && !(self.config.api == OneLakeApiKind::Delta
                && matches!(self.credentials.as_ref(), OneLakeCredentials::Static { .. }))
        {
            return Err(CatalogError::InvalidArgument(
                "forward_bearer_token requires a OneLake Delta catalog with bearer_token".into(),
            ));
        }
        self.forward_bearer_token = enabled;
        Ok(self)
    }

    fn catalog_name(&self) -> String {
        onelake_catalog_name(&self.config.item_name, self.config.item_type.as_deref())
    }

    fn delta_storage_token(&self) -> Option<&str> {
        match self.credentials.as_ref() {
            OneLakeCredentials::Static { bearer_token } if self.forward_bearer_token => {
                Some(bearer_token)
            }
            _ => None,
        }
    }

    fn delta_storage_credentials_update(&self) -> TableStorageCredentialsUpdate {
        if self.delta_storage_token().is_some() {
            TableStorageCredentialsUpdate::FetchOnDemand
        } else {
            TableStorageCredentialsUpdate::NotLoaded
        }
    }

    fn validate_delta_storage_target(
        &self,
        database: &Namespace,
        table: &str,
        request: &TableStorageCredentialsRequest,
    ) -> CatalogResult<()> {
        let schema = self.extract_delta_schema_name(database)?;
        let prefix = StorageLocationPrefix::parse_credential_prefix(&request.location)
            .map_err(|_| external_delta_location_error())?;
        let host = prefix.host().ok_or_else(external_delta_location_error)?;
        let workspace = percent_decode_str(prefix.username())
            .decode_utf8()
            .map_err(|_| external_delta_location_error())?;
        if request.format != LakehouseFormat::Delta
            || prefix.scheme() != "abfs"
            || !is_onelake_storage_host(host)
            || prefix.authority() != format!("{}@{host}", prefix.username())
            || workspace != self.config.workspace
            || prefix.decoded_segments() != [self.catalog_name().as_str(), "Tables", &schema, table]
            || !storage_route_matches_prefix(&request.location, &request.format, &prefix)
        {
            return Err(external_delta_location_error());
        }
        Ok(())
    }

    fn encode_segment(segment: &str) -> String {
        utf8_percent_encode(segment, ONELAKE_SEGMENT_ENCODE_SET).to_string()
    }

    fn onelake_schema_location(&self, schema: &str) -> String {
        let ws = Self::encode_segment(&self.config.workspace);
        let item = Self::encode_segment(&self.catalog_name());
        let schema = Self::encode_segment(schema);
        format!("abfss://{ws}@onelake.dfs.fabric.microsoft.com/{item}/Tables/{schema}")
    }

    fn onelake_table_location(&self, schema: &str, table: &str) -> String {
        let ws = Self::encode_segment(&self.config.workspace);
        let item = Self::encode_segment(&self.catalog_name());
        let schema = Self::encode_segment(schema);
        let table = Self::encode_segment(table);
        format!("abfss://{ws}@onelake.dfs.fabric.microsoft.com/{item}/Tables/{schema}/{table}")
    }

    fn onelake_schema_dfs_url(&self, schema: &str) -> String {
        let ws = Self::encode_segment(&self.config.workspace);
        let item = Self::encode_segment(&self.catalog_name());
        let schema = Self::encode_segment(schema);
        let base = self.dfs_endpoint.trim_end_matches('/');
        format!("{base}/{ws}/{item}/Tables/{schema}")
    }

    fn extract_delta_schema_name(&self, database: &Namespace) -> CatalogResult<String> {
        let parts: Vec<String> = database.clone().into();
        let schema = match parts.as_slice() {
            [schema] => schema,
            [catalog, schema] if catalog == &self.catalog_name() => schema,
            _ => {
                return Err(CatalogError::NotSupported(format!(
                    "OneLake Delta catalogs only support single-level schemas, got `{}`",
                    quote_names_if_needed(&parts)
                )));
            }
        };
        validate_onelake_path_segment("schema", schema)?;
        Ok(schema.clone())
    }

    fn single_level_namespace(schema: &str) -> Namespace {
        Namespace {
            head: Arc::from(schema),
            tail: vec![],
        }
    }

    async fn send_dfs_request(
        &self,
        method: reqwest::Method,
        url: &str,
        query: &[(&str, &str)],
        headers: &[(&str, &str)],
    ) -> CatalogResult<reqwest::Response> {
        send_dfs_with_auth(self.credentials.as_ref(), &method, || {
            let mut req = self
                .http_client
                .request(method.clone(), url)
                .query(query)
                .header("x-ms-version", "2023-08-03");
            if method == reqwest::Method::PUT {
                req = req.header(reqwest::header::CONTENT_LENGTH, 0);
            }
            for (name, value) in headers {
                req = req.header(*name, *value);
            }
            req
        })
        .await
    }

    fn dfs_database_status(&self, schema: String) -> DatabaseStatus {
        DatabaseStatus {
            catalog: self.name.clone(),
            location: Some(self.onelake_schema_location(&schema)),
            database: vec![schema],
            comment: None,
            properties: vec![],
        }
    }

    // Discovery can lag behind DFS. Only a directory at the exact path is a schema.
    async fn dfs_schema_directory_exists(&self, schema: &str) -> CatalogResult<bool> {
        let response = self
            .send_dfs_request(
                reqwest::Method::HEAD,
                &self.onelake_schema_dfs_url(schema),
                &[("action", "getStatus")],
                &[],
            )
            .await?;
        match response.status() {
            StatusCode::OK => Ok(response
                .headers()
                .get("x-ms-resource-type")
                .is_some_and(|v| v == "directory")),
            StatusCode::NOT_FOUND => Ok(false),
            status => Err(map_dfs_status_error(status, "inspect")),
        }
    }

    async fn create_dfs_schema_directory(
        &self,
        schema: &str,
        if_not_exists: bool,
    ) -> CatalogResult<()> {
        let url = self.onelake_schema_dfs_url(schema);
        // Discovery can lag behind DFS. Never overwrite a directory missed by the catalog.
        let resp = self
            .send_dfs_request(
                reqwest::Method::PUT,
                &url,
                &[("resource", "directory")],
                &[("If-None-Match", "*")],
            )
            .await?;
        let status = resp.status();
        if status.is_success() {
            return Ok(());
        }
        let code = resp
            .headers()
            .get("x-ms-error-code")
            .and_then(|v| v.to_str().ok());
        // Preserve the plain CREATE diagnostic for a bare 412. Only a confirmed
        // existence error can turn IF NOT EXISTS into a successful no-op.
        if matches!(
            (status, code, if_not_exists),
            (StatusCode::CONFLICT, Some("PathAlreadyExists"), _)
                | (StatusCode::PRECONDITION_FAILED, Some("ConditionNotMet"), _)
                | (StatusCode::PRECONDITION_FAILED, None, false)
        ) {
            if !if_not_exists {
                return Err(CatalogError::AlreadyExists(
                    CatalogObject::Database,
                    schema.to_string(),
                ));
            }
            if self.dfs_schema_directory_exists(schema).await? {
                return Ok(());
            }
        }
        Err(map_dfs_status_error(status, "create"))
    }

    async fn delete_dfs_schema_directory(
        &self,
        schema: &str,
        recursive: bool,
        ignore_not_found: bool,
    ) -> CatalogResult<()> {
        const MAX_CONTINUATION_PAGES: usize = 10_000;
        let url = self.onelake_schema_dfs_url(schema);
        let mut continuation: Option<String> = None;
        for _ in 0..MAX_CONTINUATION_PAGES {
            let mut query: Vec<(&str, &str)> =
                vec![("recursive", if recursive { "true" } else { "false" })];
            if let Some(ref token) = continuation {
                query.push(("continuation", token.as_str()));
            }
            let resp = self
                .send_dfs_request(reqwest::Method::DELETE, &url, &query, &[])
                .await?;
            let status = resp.status();
            if status == StatusCode::NOT_FOUND {
                return if ignore_not_found || continuation.is_some() {
                    Ok(())
                } else {
                    Err(CatalogError::NotFound(
                        CatalogObject::Database,
                        schema.to_string(),
                    ))
                };
            }
            if status.is_success() {
                let next_token = match resp.headers().get("x-ms-continuation") {
                    Some(raw) => {
                        let s = raw.to_str().map_err(|_| {
                            CatalogError::External(
                                "Invalid non-UTF-8 x-ms-continuation header while deleting OneLake schema directory".into()
                            )
                        })?;
                        let trimmed = s.trim();
                        (!trimmed.is_empty()).then(|| trimmed.to_string())
                    }
                    None => None,
                };
                match next_token {
                    None => return Ok(()),
                    Some(next) if continuation.as_deref() == Some(next.as_str()) => {
                        return Err(CatalogError::External("OneLake DFS recursive delete returned a repeated x-ms-continuation token".into()));
                    }
                    Some(next) => {
                        continuation = Some(next);
                        continue;
                    }
                }
            }
            return Err(map_dfs_status_error(status, "delete"));
        }
        Err(CatalogError::External(
            "OneLake DFS recursive delete exceeded maximum continuation pages".into(),
        ))
    }

    async fn get_catalog_database(&self, database: &Namespace) -> CatalogResult<DatabaseStatus> {
        let status = self.inner.get_database(database).await?;
        Ok(self.normalize_database_status(status))
    }

    fn normalize_database_status(&self, mut status: DatabaseStatus) -> DatabaseStatus {
        if matches!(self.config.api, OneLakeApiKind::Delta) {
            status.database = self.normalize_delta_database(status.database);
            if let Some(location) = status.location.take() {
                status.location = Some(normalize_onelake_location(&location).unwrap_or(location));
            } else if status.database.len() == 1 {
                status.location = Some(self.onelake_schema_location(&status.database[0]));
            }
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
            if let TableKind::Table { location, .. } = &mut status.kind
                && let Some(loc) = location.as_deref()
                && let Some(abfss) = normalize_onelake_https_location(loc)
            {
                *location = Some(abfss);
            }
        }
        status
    }

    fn normalize_delta_database(&self, database: Vec<String>) -> Vec<String> {
        if database.first().is_some_and(|x| x == &self.catalog_name())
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

    async fn delta_create_target(
        &self,
        schema: &str,
        table: &str,
        options: &CreateTableOptions,
    ) -> CatalogResult<(String, Option<TableStatus>)> {
        validate_onelake_path_segment("table", table)?;
        let database = Self::single_level_namespace(schema);
        self.get_database(&database).await?;
        let canonical = self.onelake_table_location(schema, table);
        let requested = options.location.as_deref().filter(|_| options.is_external);
        match self.get_table(&database, table).await {
            Ok(existing) => {
                let location = match &existing.kind {
                    TableKind::Table { location, .. } => location.as_deref().unwrap_or(&canonical),
                    _ => &canonical,
                };
                if options.mode.is_replace() {
                    if requested.is_some_and(|loc| {
                        !onelake_locations_match(loc, location)
                            && !onelake_locations_match(loc, &canonical)
                    }) {
                        return Err(external_delta_location_error());
                    }
                } else if !options.mode.ignore_if_exists() || options.is_write_precondition {
                    return Err(CatalogError::AlreadyExists(
                        CatalogObject::Table,
                        quote_names_if_needed(&[schema, table]),
                    ));
                }
                Ok((location.to_owned(), Some(existing)))
            }
            // A table lookup can still report its parent as missing during discovery.
            Err(CatalogError::NotFound(
                CatalogObject::Table
                | CatalogObject::Database
                | CatalogObject::Schema
                | CatalogObject::Namespace,
                _,
            )) => {
                // REPLACE checks for a committed log after installing storage credentials.
                if requested.is_some_and(|loc| !onelake_locations_match(loc, &canonical)) {
                    return Err(external_delta_location_error());
                }
                let location = requested.map_or(canonical, |loc| {
                    normalize_onelake_https_location(loc).unwrap_or_else(|| loc.to_string())
                });
                Ok((location, None))
            }
            Err(err) => Err(err),
        }
    }

    async fn stage_delta_replacement(
        &self,
        database: &Namespace,
        table: &str,
        options: CreateTableOptions,
    ) -> CatalogResult<StagedTableReplacement> {
        let requirement = self.create_table_metadata_requirement(&options)?;
        let schema = self.extract_delta_schema_name(database)?;
        let (location, existing) = self.delta_create_target(&schema, table, &options).await?;
        let catalog_table = vec![self.name.clone(), schema, table.to_string()];
        let (mut execution, properties, is_external) = if let Some(status) = &existing {
            let TableKind::Table {
                format,
                properties,
                is_external,
                ..
            } = &status.kind
            else {
                return Err(CatalogError::AlreadyExists(
                    CatalogObject::View,
                    table.into(),
                ));
            };
            if !format.eq_ignore_ascii_case("delta") {
                return Err(CatalogError::NotSupported(
                    "replacement requires an existing Delta table".into(),
                ));
            }
            let execution = resolve_lakehouse_table_status(
                self.get_name(),
                catalog_table.clone(),
                status,
                LakehouseOperation::Write,
                &[],
            )
            .execution;
            (execution, properties.clone(), *is_external)
        } else {
            let execution = plan_lakehouse_create_from_requirement(
                self.get_name(),
                catalog_table.clone(),
                &options,
                requirement,
                &[],
            )
            .table
            .execution
            .for_operation(LakehouseOperation::Write);
            (execution, vec![], options.is_external)
        };
        if properties
            .iter()
            .chain(&options.properties)
            .any(|(key, _)| is_delta_coordinated_property(key))
        {
            return Err(CatalogError::UnsupportedCapability(
                "replacement of a catalog-coordinated Delta table".into(),
            ));
        }
        execution.table_identity.table_uri = Some(location.clone());
        Ok(StagedTableReplacement::new(
            TableReplacement {
                migration_backup: None,
                catalog_table,
                authority: ReplacementAuthority::DeltaLogDiscovery { execution },
                require_existing: options.mode.replace_requires_existing(),
                existing: existing.is_some(),
                columns: pack_replacement_columns(options.columns),
                comment: options.comment,
                location,
                format: options.format,
                partition_by: options.partition_by,
                sort_by: options.sort_by,
                cluster_by: options.cluster_by,
                properties,
                property_updates: options.properties,
                is_external,
            },
            self.delta_storage_credentials_update(),
        ))
    }
}

async fn send_dfs_with_auth(
    credentials: &dyn CatalogCredentials,
    method: &reqwest::Method,
    request: impl Fn() -> reqwest::RequestBuilder,
) -> CatalogResult<reqwest::Response> {
    let mut retried = false;
    loop {
        let token = credentials.retrieve().await?;
        let mut req = request();
        if let Some(ref token) = token {
            req = req.bearer_auth(token);
        }
        let resp = req.send().await.map_err(|e| {
            CatalogError::External(format!(
                "OneLake DFS {method} request failed: {}",
                e.without_url()
            ))
        })?;
        if resp.status() == StatusCode::UNAUTHORIZED
            && let Some(rejected) = token
        {
            // A rotating token file can still contain the rejected token on retry.
            credentials.invalidate(&rejected).await;
            if !retried {
                retried = true;
                continue;
            }
        }
        return Ok(resp);
    }
}

fn map_dfs_status_error(status: StatusCode, operation: &str) -> CatalogError {
    let message = format!("Failed to {operation} OneLake schema directory (HTTP {status})");
    match status {
        StatusCode::UNAUTHORIZED => CatalogError::Unauthorized(message),
        StatusCode::FORBIDDEN => CatalogError::Forbidden(message),
        StatusCode::NOT_FOUND => CatalogError::NotFound(CatalogObject::Database, message),
        StatusCode::CONFLICT | StatusCode::PRECONDITION_FAILED => CatalogError::Conflict(message),
        StatusCode::TOO_MANY_REQUESTS => CatalogError::RateLimited(message),
        _ => CatalogError::External(message),
    }
}

// Converts OneLake's absolute `https://` storage location form (default, regional, or
// workspace-level Private Link) into `abfss://`:
//   From: https://onelake.dfs.fabric.microsoft.com/workspace/item.ItemType/Tables/schema/table
//   To:   abfss://workspace@onelake.dfs.fabric.microsoft.com/item.ItemType/Tables/schema/table
fn normalize_onelake_https_location(location: &str) -> Option<String> {
    let trimmed = location.trim();
    let (scheme, after_scheme) = trimmed.split_once("://")?;
    if !scheme.eq_ignore_ascii_case("https") {
        return None;
    }
    let (host, path) = after_scheme.split_once('/')?;
    if host.is_empty() || host.contains('@') {
        return None;
    }
    if !is_onelake_storage_host(host) {
        return None;
    }
    let (workspace, rest) = path.split_once('/')?;
    let encoded_ws = encode_onelake_segment_idempotent(workspace);
    if encoded_ws.is_empty() || encoded_ws == "." || encoded_ws == ".." || rest.is_empty() {
        return None;
    }
    let encoded_rest = rest
        .split('/')
        .map(encode_onelake_segment_idempotent)
        .collect::<Vec<_>>()
        .join("/");
    Some(format!("abfss://{encoded_ws}@{host}/{encoded_rest}"))
}

fn validate_onelake_path_segment(kind: &str, name: &str) -> CatalogResult<()> {
    if name.trim().is_empty()
        || name == "."
        || name == ".."
        || name.contains(['/', '\\'])
        || name.bytes().any(|b| b.is_ascii_control())
    {
        return Err(CatalogError::InvalidArgument(format!(
            "Invalid OneLake {kind} name: `{name}`"
        )));
    }
    Ok(())
}

fn onelake_locations_match(lhs: &str, rhs: &str) -> bool {
    let normalize = |raw: &str| {
        let normalized =
            normalize_onelake_https_location(raw).unwrap_or_else(|| raw.trim().to_string());
        let url = Url::parse(&normalized).ok()?;
        let scheme = canonical_storage_scheme(url.scheme()).into_owned();
        let user = percent_decode_str(url.username())
            .decode_utf8()
            .ok()?
            .into_owned();
        let host = url.host_str()?.to_ascii_lowercase();
        let port = url.port();
        let mut segments: Vec<String> = url
            .path_segments()?
            .map(|seg| {
                percent_decode_str(seg)
                    .decode_utf8()
                    .map(|s| s.into_owned())
            })
            .collect::<Result<_, _>>()
            .ok()?;
        while segments.last().is_some_and(String::is_empty) {
            segments.pop();
        }
        Some((host, (scheme, user, port, segments)))
    };
    let (Some((lhs_host, lhs)), Some((rhs_host, rhs))) = (normalize(lhs), normalize(rhs)) else {
        return false;
    };
    lhs == rhs
        && (lhs_host == rhs_host
            || onelake_paired_host(&lhs_host).is_some_and(|paired| paired == rhs_host))
}

fn external_delta_location_error() -> CatalogError {
    CatalogError::NotSupported(
        "OneLake Delta catalog only discovers tables stored under the Lakehouse Tables/<schema>/<table> path; external locations outside the Lakehouse are not supported by OneLake's Unity Catalog endpoint".to_string(),
    )
}

// OneLake reports locations in different forms depending on the API:
// - Delta (Unity) returns an absolute `https://` URL:
//   From: https://onelake.dfs.fabric.microsoft.com/workspace/item.ItemType/Tables/schema/table
//   To:   abfss://workspace@onelake.dfs.fabric.microsoft.com/item.ItemType/Tables/schema/table
// - Iceberg (REST) returns the namespace `location` as a workspace-relative path:
//   From: workspace/item.ItemType/Tables/schema
//   To:   abfss://workspace@onelake.dfs.fabric.microsoft.com/item.ItemType/Tables/schema
fn encode_onelake_segment_idempotent(segment: &str) -> String {
    match percent_decode_str(segment).decode_utf8() {
        Ok(decoded) => utf8_percent_encode(&decoded, ONELAKE_SEGMENT_ENCODE_SET).to_string(),
        Err(_) => utf8_percent_encode(segment, ONELAKE_SEGMENT_ENCODE_SET).to_string(),
    }
}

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
    let encoded_ws = encode_onelake_segment_idempotent(workspace);
    if encoded_ws.is_empty() || encoded_ws == "." || encoded_ws == ".." || rest.is_empty() {
        return None;
    }
    let encoded_rest = rest
        .split('/')
        .map(encode_onelake_segment_idempotent)
        .collect::<Vec<_>>()
        .join("/");
    Some(format!(
        "abfss://{encoded_ws}@onelake.dfs.fabric.microsoft.com/{encoded_rest}"
    ))
}

fn onelake_delta_unity_uri(workspace: &str, item_name: &str, item_type: Option<&str>) -> String {
    let ws = OneLakeCatalogProvider::encode_segment(workspace);
    let item = OneLakeCatalogProvider::encode_segment(&onelake_catalog_name(item_name, item_type));
    format!("{ONE_LAKE_DELTA_ENDPOINT}/{ws}/{item}/api/2.1/unity-catalog")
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
        Namespace {
            head: Arc::from(ONE_LAKE_DEFAULT_SCHEMA),
            tail: vec![],
        }
    }

    fn canonical_namespace(&self, database: &Namespace) -> Namespace {
        self.inner.canonical_namespace(database)
    }

    fn case_insensitive_identifiers(&self) -> bool {
        // Both OneLake Delta (Unity Catalog) and OneLake Iceberg REST endpoints are
        // case-sensitive on the server; returning `false` allows `CatalogManager` to
        // apply Spark's `spark.sql.caseSensitive` setting accurately.
        false
    }

    fn vended_credentials_enabled(&self) -> bool {
        match self.config.api {
            // Delta only uses the credential routes for explicit catalog token forwarding.
            OneLakeApiKind::Delta => self.delta_storage_token().is_some(),
            OneLakeApiKind::Iceberg => self.inner.vended_credentials_enabled(),
        }
    }

    async fn create_database(
        &self,
        database: &Namespace,
        options: CreateDatabaseOptions,
    ) -> CatalogResult<DatabaseStatus> {
        if matches!(self.config.api, OneLakeApiKind::Delta) {
            let schema = self.extract_delta_schema_name(database)?;
            let schema_ns = Self::single_level_namespace(&schema);
            if options.location.is_some() {
                return Err(CatalogError::NotSupported(
                    "OneLake Delta catalogs do not support custom schema LOCATION".to_string(),
                ));
            }
            if options.comment.is_some() || !options.properties.is_empty() {
                return Err(CatalogError::NotSupported(
                    "OneLake Delta catalogs do not support schema comments or properties"
                        .to_string(),
                ));
            }
            match self.get_catalog_database(&schema_ns).await {
                Ok(existing) if options.if_not_exists => return Ok(existing),
                Ok(_) => {
                    return Err(CatalogError::AlreadyExists(CatalogObject::Database, schema));
                }
                Err(CatalogError::NotFound(_, _)) => {}
                Err(e) => return Err(e),
            }
            self.create_dfs_schema_directory(&schema, options.if_not_exists)
                .await?;
            return Ok(self.dfs_database_status(schema));
        }
        let status = self.inner.create_database(database, options).await?;
        Ok(self.normalize_database_status(status))
    }

    async fn get_database(&self, database: &Namespace) -> CatalogResult<DatabaseStatus> {
        let missing = match self.get_catalog_database(database).await {
            Err(err @ CatalogError::NotFound(_, _)) if self.config.api == OneLakeApiKind::Delta => {
                err
            }
            result => return result,
        };

        let schema = self.extract_delta_schema_name(database)?;
        if self.dfs_schema_directory_exists(&schema).await? {
            Ok(self.dfs_database_status(schema))
        } else {
            Err(missing)
        }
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
            let schema = self.extract_delta_schema_name(database)?;
            if !options.cascade {
                // OneLake's Unity Catalog DELETE /schemas/{full_name}?force=false ignores
                // `force=false` and recursively deletes non-empty schemas. Use the atomic
                // non-recursive DFS delete instead, which returns HTTP 409 on non-empty
                // schema directories and preserves all tables.
                if !self.dfs_schema_directory_exists(&schema).await? {
                    return if options.if_exists {
                        Ok(())
                    } else {
                        Err(CatalogError::NotFound(CatalogObject::Database, schema))
                    };
                }
                return self
                    .delete_dfs_schema_directory(&schema, false, options.if_exists)
                    .await;
            }
            let schema_ns = Self::single_level_namespace(&schema);
            // Preserve Unity's 404 until DFS has also confirmed the schema is missing.
            let drop_options = DropDatabaseOptions {
                if_exists: false,
                cascade: true,
            };
            match self.inner.drop_database(&schema_ns, drop_options).await {
                Ok(()) => return Ok(()),
                Err(
                    err
                    @ CatalogError::NotFound(CatalogObject::Schema | CatalogObject::Database, _),
                ) => {
                    if self.dfs_schema_directory_exists(&schema).await? {
                        return self.delete_dfs_schema_directory(&schema, true, true).await;
                    }
                    return if options.if_exists { Ok(()) } else { Err(err) };
                }
                Err(err @ CatalogError::Conflict(_)) => {
                    // If OneLake's UC DELETE /schemas/{full_name}?force=true fails on a
                    // non-empty schema, drop tables in the schema first and remove the
                    // schema directory via OneLake DFS.
                    match self.get_database(&schema_ns).await {
                        Ok(_) => {}
                        Err(CatalogError::NotFound(_, _)) if options.if_exists => return Ok(()),
                        Err(CatalogError::NotFound(_, _)) => return Err(err),
                        Err(e) => return Err(e),
                    }
                    for table in self.list_tables(&schema_ns).await? {
                        self.inner
                            .drop_table(
                                &schema_ns,
                                &table.name,
                                DropTableOptions {
                                    if_exists: true,
                                    purge: false,
                                },
                            )
                            .await?;
                    }
                    self.delete_dfs_schema_directory(&schema, true, true)
                        .await?;
                    return Ok(());
                }
                Err(err) => return Err(err),
            }
        }
        self.inner.drop_database(database, options).await
    }

    async fn alter_database(
        &self,
        database: &Namespace,
        options: AlterDatabaseOptions,
    ) -> CatalogResult<()> {
        self.inner.alter_database(database, options).await
    }

    async fn create_table(
        &self,
        database: &Namespace,
        table: &str,
        options: CreateTableOptions,
    ) -> CatalogResult<TableStatus> {
        if matches!(self.config.api, OneLakeApiKind::Delta) {
            self.create_table_metadata_requirement(&options)?;
            let schema = self.extract_delta_schema_name(database)?;
            validate_onelake_path_segment("table", table)?;
            let canonical_location = self.onelake_table_location(&schema, table);
            // Plain CREATE has committed the Delta log. CTAS commits it after this
            // precondition. Neither operation needs to wait for Unity discovery.
            let location = if let Some(loc) = options.location.as_deref() {
                let normalized =
                    normalize_onelake_https_location(loc).unwrap_or_else(|| loc.to_string());
                if options.is_external && !onelake_locations_match(&normalized, &canonical_location)
                {
                    return Err(external_delta_location_error());
                }
                normalized
            } else {
                canonical_location
            };
            let columns = options
                .columns
                .into_iter()
                .map(|col| TableColumnStatus {
                    is_partition: options
                        .partition_by
                        .iter()
                        .any(|field| field.column == col.name),
                    metadata: col.metadata,
                    name: col.name,
                    data_type: col.data_type,
                    nullable: col.nullable,
                    comment: col.comment,
                    default: col.default,
                    generated_always_as: col.generated_always_as,
                    identity: col.identity,
                    is_bucket: false,
                    is_cluster: false,
                })
                .collect();
            return Ok(TableStatus {
                catalog: Some(self.name.clone()),
                database: vec![schema],
                name: table.to_string(),
                kind: TableKind::Table {
                    columns,
                    comment: options.comment,
                    constraints: options.constraints,
                    location: Some(location),
                    format: options.format,
                    partition_by: options.partition_by,
                    sort_by: options.sort_by,
                    bucket_by: options.bucket_by,
                    properties: options.properties,
                    is_external: options.is_external,
                },
                catalog_metadata: vec![],
            });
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
            let status = self.create_table(database, table, options).await?;
            return Ok((status, self.delta_storage_credentials_update()));
        }
        let (status, credentials) = self
            .inner
            .create_table_with_credentials(database, table, options)
            .await?;
        Ok((self.normalize_table_status(status), credentials))
    }

    async fn publish_iceberg_table(
        &self,
        database: &Namespace,
        table: &str,
        request: PublishIcebergTableRequest,
    ) -> CatalogResult<()> {
        self.inner
            .publish_iceberg_table(database, table, request)
            .await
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

    async fn unregister_iceberg_table(
        &self,
        database: &Namespace,
        table: &str,
    ) -> CatalogResult<UnregisteredIcebergTable> {
        self.inner.unregister_iceberg_table(database, table).await
    }

    async fn register_staged_delta_table(
        &self,
        database: &Namespace,
        table: &str,
        request: RegisterStagedDeltaTableRequest,
    ) -> CatalogResult<TableStatus> {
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
            return Ok(None);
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
        if self.config.api == OneLakeApiKind::Delta {
            return match options {
                StageTableOptions::Definition(options) if options.mode.is_replace() => self
                    .stage_delta_replacement(database, table, options)
                    .await
                    .map(Some),
                _ => Ok(None),
            };
        }
        let allow_non_staged_create = matches!(
            &options,
            StageTableOptions::Definition(opts)
                if opts.mode == sail_catalog::provider::CreateTableMode::CreateOrReplace
        );
        match self
            .inner
            .stage_table_replacement(database, table, options)
            .await
        {
            Ok(staged) => Ok(staged),
            Err(CatalogError::UnsupportedCapability(_)) if allow_non_staged_create => Ok(None),
            Err(e) => Err(e),
        }
    }

    async fn publish_table_replacement(
        &self,
        replacement: TableReplacement,
        publication: TablePublication,
    ) -> CatalogResult<()> {
        if self.config.api == OneLakeApiKind::Delta {
            // OneLake discovers the committed log. The atomic Delta commit is the
            // only publication step, for both empty definitions and AS SELECT.
            publication.await?;
            return Ok(());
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
            if !options.format.eq_ignore_ascii_case("delta") {
                return Err(CatalogError::NotSupported(format!(
                    "OneLake Delta catalog supports Delta tables only, got format '{}'",
                    options.format
                )));
            }
            if !options.sort_by.is_empty() {
                return Err(CatalogError::NotSupported(
                    "OneLake Delta catalog does not support SORT BY option".to_string(),
                ));
            }
            if options.bucket_by.is_some() {
                return Err(CatalogError::NotSupported(
                    "OneLake Delta catalog does not support BUCKET BY option".to_string(),
                ));
            }
            if !options.constraints.is_empty() {
                return Err(CatalogError::NotSupported(
                    "OneLake Delta catalog does not support CONSTRAINT option".to_string(),
                ));
            }
            if options
                .partition_by
                .iter()
                .any(|f| f.transform.is_some() && f.transform != Some(PartitionTransform::Identity))
            {
                return Err(CatalogError::NotSupported(
                    "partition transforms are not supported by OneLake Delta catalog".to_string(),
                ));
            }
            return if options.is_write_precondition {
                Ok(CreateTableMetadataRequirement::None)
            } else {
                Ok(CreateTableMetadataRequirement::LakeSource {
                    mode: if options.is_external || options.mode.is_replace() {
                        LakeSourceCreateMetadataMode::PathManaged
                    } else {
                        LakeSourceCreateMetadataMode::DeltaLogDiscovery
                    },
                })
            };
        }
        self.inner.create_table_metadata_requirement(options)
    }

    fn lakehouse_capabilities(&self) -> Vec<LakehouseCapability> {
        if matches!(self.config.api, OneLakeApiKind::Delta) {
            // OneLake does not vend Unity Catalog credentials or support ratified commits.
            let mut capabilities = vec![LakehouseCapability::DeltaLogDiscovery];
            if self.delta_storage_token().is_some() {
                capabilities.push(LakehouseCapability::CredentialVending);
            }
            return capabilities;
        }
        self.inner.lakehouse_capabilities()
    }

    async fn get_lakehouse_table(
        &self,
        database: &Namespace,
        table: &str,
        request: ResolveLakehouseTableRequest,
    ) -> CatalogResult<(TableStatus, LakehouseResolvedTable)> {
        if matches!(self.config.api, OneLakeApiKind::Delta) {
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
            let mut resolved = resolve_lakehouse_table_status(
                self.get_name(),
                request.catalog_table,
                status,
                request.operation,
                &[],
            );
            resolved.initial_credentials = self.delta_storage_credentials_update();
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
            let requirement = self.create_table_metadata_requirement(&request.options)?;
            let schema = self.extract_delta_schema_name(database)?;
            let (location, existing) = self
                .delta_create_target(&schema, table, &request.options)
                .await?;
            let mut plan = plan_lakehouse_create_from_requirement(
                self.get_name(),
                request.catalog_table,
                &request.options,
                requirement,
                &[],
            );

            plan.table.status.location = Some(location.clone());
            plan.table.execution.table_identity.table_uri = Some(location);
            if existing.is_some() && request.options.mode.ignore_if_exists() {
                plan.materialization = LakehouseCreateMaterialization::None;
            } else {
                plan.table.initial_credentials = self.delta_storage_credentials_update();
            }
            return Ok(plan);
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
            let Some(token) = self.delta_storage_token() else {
                return Ok(None);
            };
            self.validate_delta_storage_target(database, table, &request)?;
            return Ok(Some(TableStorageCredentials {
                credential: StorageCredential::OneLakeBearer {
                    token: token.to_string(),
                },
                expires_at_ms: None,
                access: request.access,
            }));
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

    async fn sync_delta_table_metadata(
        &self,
        database: &Namespace,
        table: &str,
        sync: DeltaCatalogMetadataSync,
    ) -> CatalogResult<bool> {
        self.inner
            .sync_delta_table_metadata(database, table, sync)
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

    fn validate_alter_table(
        &self,
        format: Option<&str>,
        options: &AlterTableOptions,
    ) -> CatalogResult<()> {
        self.inner.validate_alter_table(format, options)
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

    async fn rename_view(
        &self,
        database: &Namespace,
        view: &str,
        destination_database: &Namespace,
        destination_view: &str,
    ) -> CatalogResult<()> {
        self.inner
            .rename_view(database, view, destination_database, destination_view)
            .await
    }

    async fn register_iceberg_view(
        &self,
        database: &Namespace,
        view: &str,
        metadata_file: &str,
    ) -> CatalogResult<TableStatus> {
        let status = self
            .inner
            .register_iceberg_view(database, view, metadata_file)
            .await?;
        Ok(self.normalize_table_status(status))
    }
}

#[expect(clippy::unwrap_used)]
#[cfg(test)]
mod tests {
    use std::sync::Mutex;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use axum::Router;
    use axum::extract::Query;
    use axum::http::StatusCode as AxumStatusCode;
    use axum::routing::put;
    use sail_catalog::error::CatalogError;
    use sail_catalog::provider::CreateTableMode;
    use sail_common_datafusion::catalog::CommitAuthority;
    use tokio::net::TcpListener;

    use super::*;

    type RenameCall = (Namespace, String, Namespace, String);

    struct RecordingCatalog {
        calls: Mutex<Vec<RenameCall>>,
        result: Mutex<Option<CatalogResult<()>>>,
        database_lookups: AtomicUsize,
        databases: Mutex<Vec<DatabaseStatus>>,
        tables: Mutex<Vec<TableStatus>>,
    }

    impl RecordingCatalog {
        fn new(result: Option<CatalogResult<()>>) -> Self {
            Self {
                calls: Mutex::new(Vec::new()),
                result: Mutex::new(result),
                database_lookups: AtomicUsize::new(0),
                databases: Mutex::new(Vec::new()),
                tables: Mutex::new(Vec::new()),
            }
        }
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

        async fn get_database(&self, database: &Namespace) -> CatalogResult<DatabaseStatus> {
            self.database_lookups.fetch_add(1, Ordering::Relaxed);
            let db: Vec<String> = database.clone().into();
            self.databases
                .lock()
                .unwrap()
                .iter()
                .find(|s| s.database == db)
                .cloned()
                .ok_or_else(|| CatalogError::NotFound(CatalogObject::Database, db.join(".")))
        }

        async fn list_databases(
            &self,
            _: Option<&Namespace>,
        ) -> CatalogResult<Vec<DatabaseStatus>> {
            Ok(self.databases.lock().unwrap().clone())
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

        async fn get_table(&self, database: &Namespace, table: &str) -> CatalogResult<TableStatus> {
            self.get_database(database).await?;
            let db: Vec<String> = database.clone().into();
            self.tables
                .lock()
                .unwrap()
                .iter()
                .find(|t| t.database == db && t.name == table)
                .cloned()
                .ok_or_else(|| CatalogError::NotFound(CatalogObject::Table, table.to_string()))
        }

        async fn list_tables(&self, database: &Namespace) -> CatalogResult<Vec<TableStatus>> {
            let db: Vec<String> = database.clone().into();
            Ok(self
                .tables
                .lock()
                .unwrap()
                .iter()
                .filter(|t| t.database == db)
                .cloned()
                .collect())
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

        async fn get_view(&self, _: &Namespace, view: &str) -> CatalogResult<TableStatus> {
            Err(CatalogError::NotFound(CatalogObject::View, view.into()))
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
                    comment: None,
                    location: "abfss://workspace@onelake.dfs.fabric.microsoft.com/item/Tables/t"
                        .into(),
                    format: "iceberg".into(),
                    partition_by: vec![],
                    sort_by: vec![],
                    cluster_by: None,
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
            let _ = publication.await?;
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

    fn make_test_provider(
        workspace: &str,
        item_name: &str,
        item_type: Option<&str>,
        api: OneLakeApiKind,
        dfs_endpoint: String,
        inner: Arc<dyn CatalogProvider>,
    ) -> OneLakeCatalogProvider {
        OneLakeCatalogProvider {
            name: "onelake".into(),
            config: OneLakeCatalogConfig {
                workspace: workspace.into(),
                item_name: item_name.into(),
                item_type: item_type.map(str::to_string),
                api,
            },
            credentials: Arc::new(OneLakeCredentials::Static {
                bearer_token: "test-token".into(),
            }),
            forward_bearer_token: api == OneLakeApiKind::Delta,
            http_client: reqwest::Client::new(),
            dfs_endpoint,
            inner,
        }
    }

    async fn recorded_rename(api: OneLakeApiKind, result: CatalogResult<()>) -> CatalogResult<()> {
        let inner = Arc::new(RecordingCatalog::new(Some(result)));
        let provider = make_test_provider(
            "workspace",
            "item",
            Some("Lakehouse"),
            api,
            ONE_LAKE_DFS_ENDPOINT.into(),
            inner.clone(),
        );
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
        let inner = Arc::new(RecordingCatalog::new(Some(Ok(()))));
        let provider = make_test_provider(
            "workspace",
            "item",
            Some("Lakehouse"),
            OneLakeApiKind::Iceberg,
            ONE_LAKE_DFS_ENDPOINT.into(),
            inner.clone(),
        );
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
            cluster_by: None,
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
            .publish_table_replacement(staged.replacement, Box::pin(async { Ok(None) }))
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
        // Iceberg: workspace-relative namespace location -> abfss.
        assert_eq!(
            normalize_onelake_location("workspace_name/item.Lakehouse/Tables/dbo").as_deref(),
            Some(
                "abfss://workspace_name@onelake.dfs.fabric.microsoft.com/item.Lakehouse/Tables/dbo"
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
    fn vended_credentials_enabled_matches_api_and_token_configuration() {
        for api in [OneLakeApiKind::Delta, OneLakeApiKind::Iceberg] {
            for enabled in [false, true] {
                let provider = OneLakeCatalogProvider::new(
                    "onelake".into(),
                    "workspace".into(),
                    "item".into(),
                    Some("Lakehouse".into()),
                    api,
                    (api == OneLakeApiKind::Iceberg).then(|| "token".into()),
                    enabled,
                )
                .unwrap();
                let expected = match api {
                    OneLakeApiKind::Delta => false,
                    OneLakeApiKind::Iceberg => enabled,
                };
                assert_eq!(provider.vended_credentials_enabled(), expected);
                assert!(!provider.case_insensitive_identifiers());
                assert_eq!(
                    Vec::<String>::from(provider.default_namespace()),
                    vec!["dbo".to_string()]
                );
                assert!(provider.with_bearer_token_forwarding(true).is_err());
            }
        }
    }

    #[tokio::test]
    async fn delta_storage_token_forwarding_requires_opt_in_and_a_matching_table() {
        use sail_common_datafusion::catalog::StorageAccess;

        let ns = OneLakeCatalogProvider::single_level_namespace("dbo");
        let location =
            "abfss://My%20R&D@onelake.dfs.fabric.microsoft.com/lh.Lakehouse/Tables/dbo/t";
        let request = |location: String, access| TableStorageCredentialsRequest {
            location,
            access,
            format: LakehouseFormat::Delta,
            table_id: None,
            staging_table_id: None,
        };
        let provider = |token, enabled| {
            OneLakeCatalogProvider::new(
                "catalog".into(),
                "My R&D".into(),
                "lh".into(),
                Some("Lakehouse".into()),
                OneLakeApiKind::Delta,
                token,
                enabled,
            )
            .unwrap()
        };
        for enabled in [false, true] {
            let ambient = provider(None, enabled);
            assert!(!ambient.vended_credentials_enabled());
            assert_eq!(
                ambient.lakehouse_capabilities(),
                vec![LakehouseCapability::DeltaLogDiscovery]
            );
            assert!(
                ambient
                    .get_table_storage_credentials(
                        &ns,
                        "t",
                        request(location.into(), StorageAccess::Read)
                    )
                    .await
                    .unwrap()
                    .is_none()
            );
            let configured = provider(Some("test-token".into()), enabled);
            assert!(!configured.vended_credentials_enabled());
            assert_eq!(
                configured.lakehouse_capabilities(),
                vec![LakehouseCapability::DeltaLogDiscovery]
            );
            assert!(matches!(
                configured.delta_storage_credentials_update(),
                TableStorageCredentialsUpdate::NotLoaded
            ));
            for access in [StorageAccess::Read, StorageAccess::ReadWrite] {
                assert!(
                    configured
                        .get_table_storage_credentials(&ns, "t", request(location.into(), access))
                        .await
                        .unwrap()
                        .is_none()
                );
            }
            let configured = configured.with_bearer_token_forwarding(true).unwrap();
            assert!(configured.vended_credentials_enabled());
            assert_eq!(
                configured.lakehouse_capabilities(),
                vec![
                    LakehouseCapability::DeltaLogDiscovery,
                    LakehouseCapability::CredentialVending
                ]
            );
            for access in [StorageAccess::Read, StorageAccess::ReadWrite] {
                let credentials = configured
                    .get_table_storage_credentials(&ns, "t", request(location.into(), access))
                    .await
                    .unwrap()
                    .unwrap();
                assert_eq!(credentials.access, access);
                assert_eq!(
                    credentials.credential,
                    StorageCredential::OneLakeBearer {
                        token: "test-token".into()
                    }
                );
            }
        }

        let configured = provider(Some("test-token".into()), false)
            .with_bearer_token_forwarding(true)
            .unwrap();
        for other in [
            location.replace("My%20R&D", "other"),
            location.replace("R&D", "R%2526D"),
            location.replace("R&D", "r&d"),
            location.replace("lh.Lakehouse", "other.Lakehouse"),
            location.replace("dbo", "other"),
            location.replace(
                "onelake.dfs.fabric.microsoft.com",
                "account.dfs.core.windows.net",
            ),
            location.replace(".com/", ".com:8443/"),
            location.replace("/Tables/", "/Files/"),
            location.replace("/dbo/", "/other/%2e%2e/dbo/"),
            location.replace("/dbo/", "/dbo%2f"),
            format!("{location}2"),
            format!("{location}/child"),
            format!("{location}?query"),
        ] {
            assert!(matches!(
                configured
                    .get_table_storage_credentials(
                        &ns,
                        "t",
                        request(other, StorageAccess::ReadWrite)
                    )
                    .await,
                Err(CatalogError::NotSupported(_))
            ));
        }
    }

    #[test]
    fn normalize_delta_database_strips_catalog_for_friendly_and_guid_configs() {
        let make_provider = |item_name: &str, item_type: Option<&str>| {
            make_test_provider(
                "ws",
                item_name,
                item_type,
                OneLakeApiKind::Delta,
                ONE_LAKE_DFS_ENDPOINT.into(),
                Arc::new(RecordingCatalog::new(None)),
            )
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

    fn delta_options(mode: CreateTableMode, is_write_precondition: bool) -> CreateTableOptions {
        CreateTableOptions {
            columns: vec![],
            comment: None,
            constraints: vec![],
            location: None,
            format: "delta".into(),
            partition_by: vec![],
            sort_by: vec![],
            bucket_by: None,
            cluster_by: None,
            mode,
            properties: vec![],
            is_external: false,
            is_write_precondition,
        }
    }

    #[tokio::test]
    async fn delta_create_database_uses_onelake_dfs_directory_api() {
        let inner = Arc::new(RecordingCatalog::new(None));
        let created = Arc::new(Mutex::new(Vec::<String>::new()));
        let created_clone = Arc::clone(&created);

        let app = Router::new().route(
            "/{ws}/{item}/Tables/{schema}",
            put(
                move |axum::extract::Path((ws, item, schema)): axum::extract::Path<(
                    String,
                    String,
                    String,
                )>,
                      Query(params): Query<HashMap<String, String>>| {
                    let created = Arc::clone(&created_clone);
                    async move {
                        assert_eq!(
                            params.get("resource").map(String::as_str),
                            Some("directory")
                        );
                        created
                            .lock()
                            .unwrap()
                            .push(format!("{ws}/{item}/Tables/{schema}"));
                        AxumStatusCode::CREATED
                    }
                },
            )
            .head(|Query(params): Query<HashMap<String, String>>| async move {
                assert_eq!(params["action"], "getStatus");
                [("x-ms-resource-type", "directory")]
            }),
        );
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });

        let provider = make_test_provider(
            "My Workspace",
            "lh",
            Some("Lakehouse"),
            OneLakeApiKind::Delta,
            format!("http://{addr}"),
            inner.clone(),
        );
        let ns = Namespace {
            head: "analytics".into(),
            tail: vec![],
        };
        for (comment, properties) in [
            (Some("analytics".into()), vec![]),
            (None, vec![("owner".into(), "team".into())]),
        ] {
            let result = provider
                .create_database(
                    &ns,
                    CreateDatabaseOptions {
                        if_not_exists: false,
                        comment,
                        location: None,
                        properties,
                    },
                )
                .await;
            assert!(matches!(result, Err(CatalogError::NotSupported(_))));
        }
        assert!(created.lock().unwrap().is_empty());
        let status = provider
            .create_database(
                &ns,
                CreateDatabaseOptions {
                    if_not_exists: false,
                    comment: None,
                    location: None,
                    properties: vec![],
                },
            )
            .await
            .unwrap();
        // Only the preflight lookup should depend on Unity discovery.
        assert_eq!(inner.database_lookups.load(Ordering::Relaxed), 1);
        assert_eq!(status.database, vec!["analytics".to_string()]);
        assert_eq!(
            status.location.as_deref(),
            Some(
                "abfss://My%20Workspace@onelake.dfs.fabric.microsoft.com/lh.Lakehouse/Tables/analytics"
            )
        );
        assert_eq!(
            provider.get_database(&ns).await.unwrap().location,
            status.location
        );
        for is_write_precondition in [false, true] {
            let plan = provider
                .plan_lakehouse_create(
                    &ns,
                    "orders",
                    LakehouseCreateRequest {
                        catalog_table: vec!["onelake".into(), "analytics".into(), "orders".into()],
                        options: delta_options(CreateTableMode::Create, is_write_precondition),
                    },
                )
                .await
                .unwrap();
            assert!(matches!(
                plan.table.initial_credentials,
                TableStorageCredentialsUpdate::FetchOnDemand
            ));
            assert_eq!(
                plan.table.status.location.as_deref(),
                Some(
                    "abfss://My%20Workspace@onelake.dfs.fabric.microsoft.com/lh.Lakehouse/Tables/analytics/orders"
                )
            );
        }
        assert_eq!(
            *created.lock().unwrap(),
            vec!["My Workspace/lh.Lakehouse/Tables/analytics".to_string()]
        );
    }

    #[tokio::test]
    async fn delta_schema_fallback_requires_a_dfs_directory() {
        use axum::routing::head;

        let app = Router::new()
            .route(
                "/ws/lh.Lakehouse/Tables/file",
                head(|| async { [("x-ms-resource-type", "file")] }),
            )
            .route(
                "/ws/lh.Lakehouse/Tables/unknown",
                head(|| async { StatusCode::OK }),
            )
            .route(
                "/ws/lh.Lakehouse/Tables/denied",
                head(|| async { StatusCode::FORBIDDEN }),
            );
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let uri = format!("http://{}", listener.local_addr().unwrap());
        let task = tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });
        let provider = make_test_provider(
            "ws",
            "lh",
            Some("Lakehouse"),
            OneLakeApiKind::Delta,
            uri,
            Arc::new(RecordingCatalog::new(None)),
        );
        for schema in ["missing", "file", "unknown", "denied"] {
            let result = provider
                .get_database(&OneLakeCatalogProvider::single_level_namespace(schema))
                .await;
            if schema == "denied" {
                assert!(matches!(result, Err(CatalogError::Forbidden(_))));
            } else {
                assert!(
                    matches!(result, Err(CatalogError::NotFound(CatalogObject::Database, name)) if name == schema)
                );
            }
        }
        task.abort();
    }

    #[tokio::test]
    async fn delta_plan_lakehouse_create_targets_canonical_onelake_table_path() {
        use datafusion::arrow::datatypes::{DataType, Field};
        use sail_catalog::provider::CreateTableColumnOptions;
        use sail_common_datafusion::catalog::CatalogPartitionField;

        let inner = Arc::new(RecordingCatalog::new(None));
        inner.databases.lock().unwrap().push(DatabaseStatus {
            catalog: "onelake".into(),
            database: vec!["dbo".into()],
            comment: None,
            location: None,
            properties: vec![],
        });
        let provider = make_test_provider(
            "My Workspace",
            "lh",
            Some("Lakehouse"),
            OneLakeApiKind::Delta,
            ONE_LAKE_DFS_ENDPOINT.into(),
            inner.clone(),
        );
        let ns = Namespace {
            head: "dbo".into(),
            tail: vec![],
        };
        let plan = provider
            .plan_lakehouse_create(
                &ns,
                "orders",
                LakehouseCreateRequest {
                    catalog_table: vec!["onelake".into(), "dbo".into(), "orders".into()],
                    options: delta_options(CreateTableMode::Create, false),
                },
            )
            .await
            .unwrap();
        assert_eq!(
            plan.table.status.location.as_deref(),
            Some(
                "abfss://My%20Workspace@onelake.dfs.fabric.microsoft.com/lh.Lakehouse/Tables/dbo/orders"
            )
        );
        assert!(matches!(
            plan.materialization,
            LakehouseCreateMaterialization::BeforeCatalogLakeSource {
                mode: LakeSourceCreateMetadataMode::DeltaLogDiscovery,
                ..
            }
        ));

        // Plain CREATE returns the committed location even while Unity has no entry.
        for is_external in [false, true] {
            let mut options = delta_options(CreateTableMode::Create, false);
            options.is_external = is_external;
            options
                .columns
                .push(CreateTableColumnOptions::from(&Field::new(
                    "day",
                    DataType::Date32,
                    false,
                )));
            options.partition_by.push(CatalogPartitionField {
                column: "day".into(),
                transform: None,
            });
            options.location = is_external.then(|| {
                "https://onelake.dfs.fabric.microsoft.com/My%20Workspace/lh.Lakehouse/Tables/dbo/orders".into()
            });
            let status = provider.create_table(&ns, "orders", options).await.unwrap();
            assert_eq!(status.database, ["dbo"]);
            assert_eq!(status.name, "orders");
            assert!(matches!(
                status.kind,
                TableKind::Table { location, is_external: external, columns, .. }
                    if location == plan.table.status.location && external == is_external
                        && columns.len() == 1 && columns[0].name == "day"
                        && columns[0].is_partition && !columns[0].nullable
            ));
        }

        let (status, credentials) = provider
            .create_table_with_credentials(
                &ns,
                "orders",
                delta_options(CreateTableMode::Create, true),
            )
            .await
            .unwrap();
        assert!(matches!(
            credentials,
            TableStorageCredentialsUpdate::FetchOnDemand
        ));
        inner.tables.lock().unwrap().push(status);
        let (_, resolved) = provider
            .get_lakehouse_table(
                &ns,
                "orders",
                ResolveLakehouseTableRequest {
                    catalog_table: vec!["onelake".into(), "dbo".into(), "orders".into()],
                    operation: LakehouseOperation::Read,
                    requested_format: None,
                    options: vec![],
                },
            )
            .await
            .unwrap();
        assert!(matches!(
            resolved.initial_credentials,
            TableStorageCredentialsUpdate::FetchOnDemand
        ));
    }

    fn delta_replacement_provider() -> (OneLakeCatalogProvider, Arc<RecordingCatalog>) {
        let inner = Arc::new(RecordingCatalog::new(None));
        inner.databases.lock().unwrap().push(DatabaseStatus {
            catalog: "onelake".into(),
            database: vec!["dbo".into()],
            comment: None,
            location: None,
            properties: vec![],
        });
        let provider = make_test_provider(
            "ws",
            "lh",
            Some("Lakehouse"),
            OneLakeApiKind::Delta,
            ONE_LAKE_DFS_ENDPOINT.into(),
            inner.clone(),
        );
        (provider, inner)
    }

    fn delta_test_manager(
        provider: OneLakeCatalogProvider,
    ) -> CatalogResult<Arc<sail_catalog::manager::CatalogManager>> {
        use sail_catalog::manager::{CatalogManager, CatalogManagerOptions};
        Ok(Arc::new(CatalogManager::try_new(CatalogManagerOptions {
            catalogs: HashMap::from([(
                "onelake".into(),
                Arc::new(provider) as Arc<dyn CatalogProvider>,
            )]),
            default_catalog: "onelake".into(),
            default_database: vec!["dbo".into()],
            global_temporary_database: vec!["global_temp".into()],
        })?))
    }

    fn delta_test_session(
        manager: Arc<sail_catalog::manager::CatalogManager>,
    ) -> Result<datafusion::prelude::SessionContext, Box<dyn std::error::Error>> {
        use datafusion::execution::SessionStateBuilder;
        use datafusion::prelude::{SessionConfig, SessionContext};
        use sail_common_datafusion::catalog::display::DefaultCatalogDisplay;
        use sail_common_datafusion::datasource::DataSourceRegistry;
        use sail_common_datafusion::session::plan::PlanService;
        use sail_delta_lake::DeltaLakeSource;
        use sail_physical_optimizer::get_physical_optimizers;
        use sail_plan::catalog::SparkCatalogObjectDisplay;
        use sail_plan::formatter::SparkPlanFormatter;

        let registry = Arc::new(DataSourceRegistry::new());
        registry.register_data_source(Arc::new(DeltaLakeSource))?;
        let service = PlanService::new(
            Box::new(DefaultCatalogDisplay::<SparkCatalogObjectDisplay>::default()),
            Box::new(SparkPlanFormatter),
        );
        let config = SessionConfig::new()
            .with_target_partitions(1)
            .with_extension(manager)
            .with_extension(registry)
            .with_extension(Arc::new(service));
        // Log replay relies on Sail's physical optimizer to lower explicit repartitions.
        let state = SessionStateBuilder::new()
            .with_config(config)
            .with_default_features()
            .with_physical_optimizer_rules(get_physical_optimizers(Default::default()))
            .build();
        Ok(SessionContext::new_with_state(state))
    }

    #[tokio::test]
    async fn delta_managed_create_observes_the_log_before_catalog_discovery()
    -> Result<(), Box<dyn std::error::Error>> {
        use datafusion::arrow::datatypes::{DataType, Field};
        use object_store::ObjectStoreExt;
        use object_store::memory::InMemory;
        use object_store::path::Path;
        use sail_catalog::command::CatalogCommand;
        use sail_catalog::provider::CreateTableColumnOptions;

        let (provider, inner) = delta_replacement_provider();
        let url = Url::parse(&provider.onelake_table_location("dbo", "orders"))?;
        let manager = delta_test_manager(provider)?;
        let session = delta_test_session(manager.clone())?;
        let store = Arc::new(InMemory::new());
        session.register_object_store(&url, store.clone());
        let ctx = session.task_ctx();
        let create = |mode, column: &str, external| {
            let mut options = delta_options(mode, false);
            options.is_external = external;
            options.location = external.then(|| url.to_string());
            options
                .columns
                .push(CreateTableColumnOptions::from(&Field::new(
                    column,
                    DataType::Int64,
                    true,
                )));
            CatalogCommand::CreateTable {
                table: vec!["onelake".into(), "dbo".into(), "orders".into()],
                options,
            }
            .execute(&ctx, &manager)
        };
        let log = Path::from_url_path(url.path())?.join("_delta_log");
        let first = log.clone().join("00000000000000000000.json");
        assert!(matches!(
            create(CreateTableMode::Replace, "id", false).await,
            Err(CatalogError::DataFusionError(datafusion::common::DataFusionError::Plan(message)))
                if message == "[TABLE_OR_VIEW_NOT_FOUND] The table or view onelake.dbo.orders cannot be found"
        ));
        assert!(matches!(
            store.head(&first).await,
            Err(object_store::Error::NotFound { .. })
        ));
        create(CreateTableMode::Create, "id", false).await?;
        let committed = store.get(&first).await?.bytes().await?;
        assert!(inner.tables.lock().unwrap().is_empty());
        assert!(matches!(
            create(CreateTableMode::Create, "id", false).await,
            Err(CatalogError::AlreadyExists(CatalogObject::Table, _))
        ));
        create(CreateTableMode::CreateIfNotExists, "other", false).await?;
        // Registering an explicit location still verifies the declared schema.
        assert!(matches!(
            create(CreateTableMode::CreateIfNotExists, "other", true).await,
            Err(CatalogError::DataFusionError(_))
        ));
        assert_eq!(store.get(&first).await?.bytes().await?, committed);
        let second = log.join("00000000000000000001.json");
        assert!(matches!(
            store.head(&second).await,
            Err(object_store::Error::NotFound { .. })
        ));
        create(CreateTableMode::Replace, "other", false).await?;
        let bytes = store.get(&second).await?.bytes().await?;
        let actions = serde_json::Deserializer::from_slice(&bytes)
            .into_iter::<sail_delta_lake::spec::CommitAction>()
            .collect::<Result<Vec<_>, _>>()?;
        let metadata = sail_delta_lake::spec::CommitAction::last_metadata(&actions).unwrap();
        assert_eq!(metadata.parse_schema_arrow()?.field(0).name(), "other");
        assert!(inner.tables.lock().unwrap().is_empty());
        Ok(())
    }

    #[tokio::test]
    async fn delta_as_select_observes_the_log_before_catalog_discovery()
    -> Result<(), Box<dyn std::error::Error>> {
        use datafusion::common::DataFusionError;
        use datafusion::physical_plan::collect;
        use datafusion::physical_planner::{DefaultPhysicalPlanner, PhysicalPlanner};
        use object_store::memory::InMemory;
        use object_store::path::Path;
        use object_store::{ObjectStore, ObjectStoreExt};
        use sail_common::spec;
        use sail_common_datafusion::error::NonRetryableError;
        use sail_delta_lake::physical::DeltaPhysicalPlanner;
        use sail_delta_lake::spec::CommitAction;
        use sail_plan::config::PlanConfig;
        use sail_plan::resolver::PlanResolver;

        let (provider, inner) = delta_replacement_provider();
        let url = Url::parse(&provider.onelake_table_location("dbo", "orders"))?;
        let session = delta_test_session(delta_test_manager(provider)?)?;
        let store = Arc::new(InMemory::new());
        session.register_object_store(&url, store.clone());
        let log = Path::from_url_path(url.path())?.join("_delta_log");
        let resolver = PlanResolver::new(&session, Arc::new(PlanConfig::new()?));
        let planner =
            DefaultPhysicalPlanner::with_extension_planners(vec![Arc::new(DeltaPhysicalPlanner)]);
        let plan = async |mode| -> Result<_, Box<dyn std::error::Error>> {
            let command = spec::CommandNode::CreateTableAsSelect {
                table: spec::ObjectName::from(["onelake", "dbo", "orders"]),
                definition: spec::TableDefinition {
                    external: false,
                    columns: vec![],
                    comment: None,
                    constraints: vec![],
                    location: None,
                    file_format: Some(spec::TableFileFormat::General {
                        format: "delta".into(),
                    }),
                    row_format: None,
                    partition_by: vec![],
                    sort_by: vec![],
                    bucket_by: None,
                    cluster_by: None,
                    mode,
                    options: vec![],
                    properties: vec![],
                },
                query: Box::new(spec::QueryPlan::new(spec::QueryNode::Project {
                    input: None,
                    expressions: vec![spec::Expr::Alias {
                        expr: Box::new(spec::Expr::Literal(spec::Literal::Int64 {
                            value: Some(1),
                        })),
                        name: vec!["id".into()],
                        metadata: None,
                    }],
                })),
            };
            let resolved = resolver
                .resolve_named_plan(spec::Plan::Command(spec::CommandPlan::new(command)))
                .await?;
            // Execute the barrier's Delta write independently of the catalog precondition.
            let writer = *resolved.plan.inputs().last().unwrap();
            Ok(planner
                .create_physical_plan(writer, &session.state())
                .await?)
        };

        let err = plan(CreateTableMode::Replace).await.unwrap_err();
        assert!(
            matches!(err.downcast_ref::<DataFusionError>(), Some(DataFusionError::Plan(message))
            if message == "[TABLE_OR_VIEW_NOT_FOUND] The table or view onelake.dbo.orders cannot be found")
        );
        let first = log.clone().join("00000000000000000000.json");
        assert!(matches!(
            store.head(&first).await,
            Err(object_store::Error::NotFound { .. })
        ));

        // All three writes plan against an empty directory.
        let winner = plan(CreateTableMode::Create).await?;
        let loser = plan(CreateTableMode::Create).await?;
        let ignored = plan(CreateTableMode::CreateIfNotExists).await?;
        collect(winner, session.task_ctx()).await?;
        let original = store.get(&first).await?.bytes().await?;
        let root = Path::from_url_path(url.path())?;
        let files = store.list_with_delimiter(Some(&root)).await?.objects;
        assert_eq!(files.len(), 1);
        let error = collect(loser, session.task_ctx()).await.unwrap_err();
        let DataFusionError::External(source) = error else {
            return Err(
                format!("expected a non-retryable Delta create conflict, got {error}").into(),
            );
        };
        let conflict = source.downcast_ref::<NonRetryableError>().unwrap();
        assert!(matches!(
            conflict.0.downcast_ref::<DataFusionError>(),
            Some(DataFusionError::Plan(message)) if message.starts_with("Delta table already exists at path:")
        ));
        collect(ignored, session.task_ctx()).await?;
        assert_eq!(store.list_with_delimiter(Some(&root)).await?.objects, files);
        assert_eq!(store.get(&first).await?.bytes().await?, original);
        let second = log.join("00000000000000000001.json");
        assert!(matches!(
            store.head(&second).await,
            Err(object_store::Error::NotFound { .. })
        ));

        collect(plan(CreateTableMode::Replace).await?, session.task_ctx()).await?;
        let bytes = store.get(&second).await?.bytes().await?;
        let actions = serde_json::Deserializer::from_slice(&bytes)
            .into_iter::<CommitAction>()
            .collect::<Result<Vec<_>, _>>()?;
        assert!(
            actions
                .iter()
                .any(|action| matches!(action, CommitAction::Remove(_)))
        );
        assert!(
            actions
                .iter()
                .any(|action| matches!(action, CommitAction::Add(_)))
        );
        assert!(inner.tables.lock().unwrap().is_empty());
        Ok(())
    }

    #[tokio::test]
    async fn delta_replacement_truncates_before_catalog_discovery()
    -> Result<(), Box<dyn std::error::Error>> {
        use datafusion::arrow::datatypes::DataType;
        use datafusion::prelude::{SessionConfig, SessionContext};
        use object_store::ObjectStoreExt;
        use object_store::memory::InMemory;
        use object_store::path::Path;
        use sail_catalog::provider::CreateTableColumnOptions;
        use sail_common_datafusion::lakesource::LakeSource;
        use sail_delta_lake::DeltaLakeSource;
        use sail_delta_lake::spec::CommitAction;

        let (provider, _) = delta_replacement_provider();
        let manager = delta_test_manager(provider)?;
        let mut config = SessionConfig::new();
        config.set_extension(manager.clone());
        let session = SessionContext::new_with_config(config);
        let mut options = delta_options(CreateTableMode::CreateOrReplace, false);
        options.columns.push(CreateTableColumnOptions {
            metadata: Default::default(),
            name: "id".into(),
            data_type: DataType::Int64,
            nullable: true,
            comment: None,
            default: None,
            generated_always_as: None,
            identity: None,
        });
        let table = ["onelake", "dbo", "orders"];
        let initial = manager
            .stage_table_replacement(&table, options.clone())
            .await?
            .unwrap()
            .replacement;
        let url = Url::parse(&initial.location)?;
        let store = Arc::new(InMemory::new());
        session.register_object_store(&url, store.clone());
        let log = Path::from_url_path(url.path())?.join("_delta_log");
        let ctx = session.task_ctx();
        DeltaLakeSource.replace_empty_table(&ctx, initial).await?;
        // A committed file is visible to Delta while the catalog still returns 404.
        let add = r#"{"add":{"path":"old.parquet","partitionValues":{},"size":128,"modificationTime":1,"dataChange":true}}"#;
        store
            .put(&log.clone().join("00000000000000000001.json"), add.into())
            .await?;
        let replacement = manager
            .stage_table_replacement(&table, options)
            .await?
            .unwrap()
            .replacement;
        assert!(!replacement.existing);
        let next = log.join("00000000000000000002.json");

        // A first registration with a metadata-sync catalog must preserve this same log.
        let mut registration = replacement.clone();
        registration.authority = ReplacementAuthority::DeltaCatalogMetadataSync {
            expected_version: None,
            execution: replacement.authority.execution().unwrap().clone(),
        };
        registration.is_external = true;
        DeltaLakeSource
            .replace_empty_table(&ctx, registration)
            .await?;
        assert!(matches!(
            store.head(&next).await,
            Err(object_store::Error::NotFound { .. })
        ));

        DeltaLakeSource
            .replace_empty_table(&ctx, replacement)
            .await?;
        let bytes = store.get(&next).await?.bytes().await?;
        let actions = serde_json::Deserializer::from_slice(&bytes)
            .into_iter::<CommitAction>()
            .collect::<Result<Vec<_>, _>>()?;
        assert!(actions.iter().any(|action| matches!(action,
            CommitAction::Remove(remove) if remove.path == "old.parquet" && remove.data_change
        )));
        assert!(
            !actions
                .iter()
                .any(|action| matches!(action, CommitAction::Add(_)))
        );
        Ok(())
    }

    #[tokio::test]
    async fn delta_replacement_publishes_only_the_log_at_the_resolved_location() {
        let (provider, inner) = delta_replacement_provider();
        let ns = provider.default_namespace();
        let stage = |options: CreateTableOptions| {
            provider.stage_table_replacement(&ns, "orders", options.into())
        };
        let canonical =
            "abfss://ws@onelake.dfs.fabric.microsoft.com/lh.Lakehouse/Tables/dbo/orders";
        let discovered =
            "abfss://ws@westus-onelake.dfs.fabric.microsoft.com/lh.Lakehouse/Tables/dbo/orders";
        for existing in [false, true] {
            if existing {
                let mut options = delta_options(CreateTableMode::Create, true);
                options.location = Some(discovered.into());
                let status = provider.create_table(&ns, "orders", options).await.unwrap();
                inner.tables.lock().unwrap().push(status);
            }
            for is_write_precondition in [false, true] {
                let mut options =
                    delta_options(CreateTableMode::CreateOrReplace, is_write_precondition);
                options.location = Some("file:///unused-default".into());
                options.properties = vec![("user.key".into(), "new".into())];
                let staged = stage(options.clone()).await.unwrap().unwrap();
                assert!(matches!(
                    staged.initial_credentials,
                    TableStorageCredentialsUpdate::FetchOnDemand
                ));
                let replacement = staged.replacement;
                assert_eq!(replacement.existing, existing);
                assert!(!replacement.require_existing);
                assert_eq!(replacement.property_updates, options.properties);
                assert_eq!(
                    replacement.location,
                    if existing { discovered } else { canonical }
                );
                let execution = replacement.authority.execution().unwrap();
                assert_eq!(execution.catalog_table, ["onelake", "dbo", "orders"]);
                assert_eq!(execution.operation, LakehouseOperation::Write);
                assert_eq!(execution.commit, CommitAuthority::Filesystem);
                assert_eq!(
                    execution.table_identity.table_uri.as_deref(),
                    Some(replacement.location.as_str())
                );
                let (tx, rx) = tokio::sync::oneshot::channel();
                provider
                    .publish_table_replacement(
                        replacement.clone(),
                        Box::pin(async move {
                            tx.send(()).unwrap();
                            Ok(None)
                        }),
                    )
                    .await
                    .unwrap();
                rx.await.unwrap();
                let failed = provider
                    .publish_table_replacement(
                        replacement,
                        Box::pin(async { Err(CatalogError::Conflict("concurrent commit".into())) }),
                    )
                    .await;
                assert!(matches!(failed, Err(CatalogError::Conflict(_))));

                options.is_external = true;
                assert!(matches!(
                    stage(options).await,
                    Err(CatalogError::NotSupported(_))
                ));
                let replace = stage(delta_options(
                    CreateTableMode::Replace,
                    is_write_precondition,
                ))
                .await;
                let replacement = replace.unwrap().unwrap().replacement;
                assert!(replacement.require_existing);
                assert_eq!(replacement.existing, existing);
                assert_eq!(
                    replacement.location,
                    if existing { discovered } else { canonical }
                );
            }
        }
        let create = |mode| LakehouseCreateRequest {
            catalog_table: vec!["onelake".into(), "dbo".into(), "orders".into()],
            options: delta_options(mode, false),
        };
        assert!(matches!(
            provider
                .plan_lakehouse_create(&ns, "orders", create(CreateTableMode::Create))
                .await,
            Err(CatalogError::AlreadyExists(CatalogObject::Table, _))
        ));
        let ignored = provider
            .plan_lakehouse_create(&ns, "orders", create(CreateTableMode::CreateIfNotExists))
            .await
            .unwrap();
        assert_eq!(
            ignored.materialization,
            LakehouseCreateMaterialization::None
        );
        assert!(matches!(
            ignored.table.initial_credentials,
            TableStorageCredentialsUpdate::NotLoaded
        ));

        inner.tables.lock().unwrap()[0].kind = TableKind::View {
            resolution_context: None,
            definition: "SELECT 1".into(),
            columns: vec![],
            comment: None,
            properties: vec![],
        };
        assert!(matches!(
            stage(delta_options(CreateTableMode::CreateOrReplace, false)).await,
            Err(CatalogError::AlreadyExists(CatalogObject::View, _))
        ));
        assert!(inner.calls.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn delta_rejects_dot_segments_and_external_locations_outside_lakehouse() {
        let inner = Arc::new(RecordingCatalog::new(None));
        inner.databases.lock().unwrap().push(DatabaseStatus {
            catalog: "onelake".into(),
            database: vec!["dbo".into()],
            comment: None,
            location: None,
            properties: vec![],
        });
        let provider = make_test_provider(
            "My Workspace",
            "lh",
            Some("Lakehouse"),
            OneLakeApiKind::Delta,
            ONE_LAKE_DFS_ENDPOINT.into(),
            inner.clone(),
        );

        for bad_schema in [".", "..", "a/b", "a\\b"] {
            let bad_ns = Namespace {
                head: bad_schema.into(),
                tail: vec![],
            };
            let err = provider
                .create_database(
                    &bad_ns,
                    CreateDatabaseOptions {
                        if_not_exists: false,
                        comment: None,
                        location: None,
                        properties: vec![],
                    },
                )
                .await
                .unwrap_err();
            assert!(
                matches!(err, CatalogError::InvalidArgument(_)),
                "expected InvalidArgument for schema `{bad_schema}`, got {err:?}"
            );
        }

        let dbo = Namespace {
            head: "dbo".into(),
            tail: vec![],
        };
        for bad_table in [".", "..", "a/b", "a\\b"] {
            let err = provider
                .plan_lakehouse_create(
                    &dbo,
                    bad_table,
                    LakehouseCreateRequest {
                        catalog_table: vec!["onelake".into(), "dbo".into(), bad_table.into()],
                        options: CreateTableOptions {
                            columns: vec![],
                            comment: None,
                            constraints: vec![],
                            location: None,
                            format: "delta".into(),
                            partition_by: vec![],
                            sort_by: vec![],
                            bucket_by: None,
                            cluster_by: None,
                            mode: sail_catalog::provider::CreateTableMode::Create,
                            properties: vec![],
                            is_external: false,
                            is_write_precondition: false,
                        },
                    },
                )
                .await
                .unwrap_err();
            assert!(
                matches!(err, CatalogError::InvalidArgument(_)),
                "expected InvalidArgument for table `{bad_table}`, got {err:?}"
            );
        }

        for is_write_precondition in [false, true] {
            let err = provider
                .plan_lakehouse_create(
                    &dbo,
                    "ext_tbl",
                    LakehouseCreateRequest {
                        catalog_table: vec!["onelake".into(), "dbo".into(), "ext_tbl".into()],
                        options: CreateTableOptions {
                            columns: vec![],
                            comment: None,
                            constraints: vec![],
                            location: Some(
                                "abfss://other-ws@onelake.dfs.fabric.microsoft.com/other/ext_tbl"
                                    .into(),
                            ),
                            format: "delta".into(),
                            partition_by: vec![],
                            sort_by: vec![],
                            bucket_by: None,
                            cluster_by: None,
                            mode: sail_catalog::provider::CreateTableMode::Create,
                            properties: vec![],
                            is_external: true,
                            is_write_precondition,
                        },
                    },
                )
                .await
                .unwrap_err();
            assert!(
                matches!(err, CatalogError::NotSupported(_)),
                "expected NotSupported for external Delta location (write_precondition={is_write_precondition}), got {err:?}"
            );
        }

        // Canonical Lakehouse path expressed as HTTPS (including regional/WS-PL) is accepted.
        assert_eq!(
            normalize_onelake_https_location(
                "https://westus-onelake.dfs.fabric.microsoft.com/My%20Workspace/lh.Lakehouse/Tables/dbo/t"
            )
            .as_deref(),
            Some("abfss://My%20Workspace@westus-onelake.dfs.fabric.microsoft.com/lh.Lakehouse/Tables/dbo/t")
        );
        assert_eq!(
            normalize_onelake_https_location(
                "https://ws1.z28.onelake.fabric.microsoft.com/ws-1/lh.Lakehouse/Tables/dbo/t"
            )
            .as_deref(),
            Some("abfss://ws-1@ws1.z28.onelake.fabric.microsoft.com/lh.Lakehouse/Tables/dbo/t")
        );
        for service in ["dfs", "blob"] {
            let host = format!("onelake.{service}.fabric.microsoft.com");
            let mut options = delta_options(CreateTableMode::Create, false);
            options.is_external = true;
            options.location = Some(format!(
                "https://{host}/My%20Workspace/lh.Lakehouse/Tables/dbo/orders/"
            ));
            let plan = provider
                .plan_lakehouse_create(
                    &dbo,
                    "orders",
                    LakehouseCreateRequest {
                        catalog_table: vec!["onelake".into(), "dbo".into(), "orders".into()],
                        options,
                    },
                )
                .await
                .unwrap();
            assert_eq!(
                plan.table.status.location,
                Some(format!(
                    "abfss://My%20Workspace@{host}/lh.Lakehouse/Tables/dbo/orders/"
                ))
            );
        }
    }

    #[test]
    fn delta_location_aliases_require_matching_onelake_account_workspace_and_path() {
        let dfs = "abfss://ws@onelake.dfs.fabric.microsoft.com/lh.Lakehouse/Tables/dbo/orders";
        for other in [
            "https://westus-onelake.blob.fabric.microsoft.com/ws/lh.Lakehouse/Tables/dbo/orders",
            "https://onelake.blob.fabric.microsoft.com/other/lh.Lakehouse/Tables/dbo/orders",
            "https://onelake.blob.fabric.microsoft.com/ws/lh.Lakehouse/Tables/dbo/other",
        ] {
            assert!(!onelake_locations_match(dfs, other), "{other}");
        }
    }

    #[tokio::test]
    async fn guid_mode_delta_rejects_arbitrary_two_level_namespaces() {
        let inner = Arc::new(RecordingCatalog::new(None));
        let provider = make_test_provider(
            "11111111-2222-3333-4444-555555555555",
            "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee",
            None,
            OneLakeApiKind::Delta,
            ONE_LAKE_DFS_ENDPOINT.into(),
            inner.clone(),
        );

        let two_level = Namespace {
            head: "wrong_catalog".into(),
            tail: vec!["dbo".into()],
        };
        let err = provider
            .create_database(
                &two_level,
                CreateDatabaseOptions {
                    if_not_exists: false,
                    comment: None,
                    location: None,
                    properties: vec![],
                },
            )
            .await
            .unwrap_err();
        assert!(matches!(err, CatalogError::NotSupported(_)));

        let err = provider
            .drop_database(
                &two_level,
                DropDatabaseOptions {
                    if_exists: false,
                    cascade: true,
                },
            )
            .await
            .unwrap_err();
        assert!(matches!(err, CatalogError::NotSupported(_)));

        let err = provider
            .plan_lakehouse_create(
                &two_level,
                "orders",
                LakehouseCreateRequest {
                    catalog_table: vec!["onelake".into(), "wrong_catalog".into(), "dbo".into()],
                    options: CreateTableOptions {
                        columns: vec![],
                        comment: None,
                        constraints: vec![],
                        location: None,
                        format: "delta".into(),
                        partition_by: vec![],
                        sort_by: vec![],
                        bucket_by: None,
                        cluster_by: None,
                        mode: sail_catalog::provider::CreateTableMode::Create,
                        properties: vec![],
                        is_external: false,
                        is_write_precondition: false,
                    },
                },
            )
            .await
            .unwrap_err();
        assert!(matches!(err, CatalogError::NotSupported(_)));
    }

    #[tokio::test]
    async fn dfs_invalidates_both_rejected_tokens_but_retries_only_once() {
        #[derive(Debug, Default)]
        struct Tokens(Mutex<Vec<String>>);

        #[async_trait::async_trait]
        impl CatalogCredentials for Tokens {
            async fn retrieve(&self) -> CatalogResult<Option<String>> {
                Ok(Some(format!("token-{}", self.0.lock().unwrap().len())))
            }

            async fn invalidate(&self, rejected: &str) {
                self.0.lock().unwrap().push(rejected.to_string());
            }
        }

        let app = Router::new().fallback(|headers: axum::http::HeaderMap| async move {
            if headers[reqwest::header::AUTHORIZATION] == "Bearer token-2" {
                AxumStatusCode::OK
            } else {
                AxumStatusCode::UNAUTHORIZED
            }
        });
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let server = tokio::spawn(async move { axum::serve(listener, app).await });
        let tokens = Tokens::default();
        let client = reqwest::Client::new();
        for expected in [StatusCode::UNAUTHORIZED, StatusCode::OK] {
            let response =
                send_dfs_with_auth(&tokens, &reqwest::Method::HEAD, || client.head(&url))
                    .await
                    .unwrap();
            assert_eq!(response.status(), expected);
            assert_eq!(*tokens.0.lock().unwrap(), ["token-0", "token-1"]);
        }
        server.abort();
    }

    #[tokio::test]
    async fn dfs_errors_redact_response_bodies_and_request_urls() {
        let app = Router::new()
            .fallback(|| async { (AxumStatusCode::FORBIDDEN, "private-sentinel-body") });
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });
        let mut provider = make_test_provider(
            "private-sentinel-workspace",
            "private-sentinel-item",
            None,
            OneLakeApiKind::Delta,
            format!("http://{addr}"),
            Arc::new(RecordingCatalog::new(None)),
        );
        let schema = "private-sentinel-schema";
        for result in [
            provider.create_dfs_schema_directory(schema, false).await,
            provider
                .delete_dfs_schema_directory(schema, true, true)
                .await,
        ] {
            let err = result.unwrap_err();
            assert!(matches!(&err, CatalogError::Forbidden(msg) if msg.contains("HTTP 403")));
            assert!(!format!("{err} {err:?}").contains("private-sentinel"));
        }
        provider.dfs_endpoint = "invalid://private-sentinel-host".into();
        let err = provider
            .delete_dfs_schema_directory(schema, true, true)
            .await
            .unwrap_err();
        assert!(matches!(err, CatalogError::External(_)));
        assert!(!format!("{err} {err:?}").contains("private-sentinel"));
    }

    #[tokio::test]
    async fn delta_create_database_only_ignores_existing_directories() {
        let app = Router::new().route(
            "/{ws}/{item}/Tables/{schema}",
            put(
                |axum::extract::Path((_, _, schema)): axum::extract::Path<(
                    String,
                    String,
                    String,
                )>,
                 headers: axum::http::HeaderMap| async move {
                    assert_eq!(headers["if-none-match"], "*");
                    if schema == "uncoded" {
                        return (
                            AxumStatusCode::PRECONDITION_FAILED,
                            axum::http::HeaderMap::new(),
                        );
                    }
                    let (status, code) = match schema.as_str() {
                        "exists" | "file" => (AxumStatusCode::CONFLICT, "PathAlreadyExists"),
                        "conditional" | "conditional_file" => {
                            (AxumStatusCode::PRECONDITION_FAILED, "ConditionNotMet")
                        }
                        "conflict" => (AxumStatusCode::CONFLICT, "PathConflict"),
                        "lease" => (AxumStatusCode::PRECONDITION_FAILED, "LeaseIdMissing"),
                        _ => unreachable!(),
                    };
                    let mut response = axum::http::HeaderMap::new();
                    response.insert(
                        "x-ms-error-code",
                        axum::http::HeaderValue::from_static(code),
                    );
                    (status, response)
                },
            )
            .head(
                |axum::extract::Path((_, _, schema)): axum::extract::Path<(
                    String,
                    String,
                    String,
                )>| async move {
                    let kind = match schema.as_str() {
                        "exists" | "conditional" => "directory",
                        "file" | "conditional_file" => "file",
                        _ => unreachable!(),
                    };
                    [("x-ms-resource-type", kind)]
                },
            ),
        );
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });

        let provider = make_test_provider(
            "My Workspace",
            "lh",
            Some("Lakehouse"),
            OneLakeApiKind::Delta,
            format!("http://{addr}"),
            Arc::new(RecordingCatalog::new(None)),
        );
        for schema in [
            "conflict",
            "lease",
            "exists",
            "conditional",
            "uncoded",
            "file",
            "conditional_file",
        ] {
            for if_not_exists in [true, false] {
                let result = provider
                    .create_database(
                        &OneLakeCatalogProvider::single_level_namespace(schema),
                        CreateDatabaseOptions {
                            if_not_exists,
                            comment: None,
                            location: None,
                            properties: vec![],
                        },
                    )
                    .await;
                match schema {
                    "conflict" | "lease" => assert!(
                        matches!(result, Err(CatalogError::Conflict(_))),
                        "{schema}, IF NOT EXISTS = {if_not_exists}: {result:?}"
                    ),
                    "uncoded" | "file" | "conditional_file" if if_not_exists => {
                        assert!(matches!(result, Err(CatalogError::Conflict(_))))
                    }
                    _ if if_not_exists => assert!(result.is_ok()),
                    _ => assert!(matches!(result, Err(CatalogError::AlreadyExists(_, _)))),
                }
            }
        }
    }

    #[test]
    fn normalize_onelake_location_percent_encodes_workspace_and_path_segments() {
        assert_eq!(
            normalize_onelake_location("My Workspace/lh.Lakehouse/Tables/dbo").as_deref(),
            Some("abfss://My%20Workspace@onelake.dfs.fabric.microsoft.com/lh.Lakehouse/Tables/dbo")
        );
        assert_eq!(
            normalize_onelake_location("My#Workspace/lh.Lakehouse/Tables/dbo").as_deref(),
            Some("abfss://My%23Workspace@onelake.dfs.fabric.microsoft.com/lh.Lakehouse/Tables/dbo")
        );
        // Already percent-encoded workspace names are not double-encoded.
        assert_eq!(
            normalize_onelake_location("My%20Workspace/lh.Lakehouse/Tables/dbo").as_deref(),
            Some("abfss://My%20Workspace@onelake.dfs.fabric.microsoft.com/lh.Lakehouse/Tables/dbo")
        );
    }

    async fn mock_delta_provider(
        app: Router,
    ) -> (OneLakeCatalogProvider, tokio::task::JoinHandle<()>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let uri = format!("http://{}", listener.local_addr().unwrap());
        let task = tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });
        let inner = UnityCatalogProvider::new(
            "onelake".into(),
            UnityCatalogOptions {
                default_catalog: "lh.Lakehouse".into(),
                uri: uri.clone(),
                credentials: Arc::new(OneLakeCredentials::Static {
                    bearer_token: "test-token".into(),
                }),
                user_agent: None,
                vended_credentials: false,
            },
        )
        .unwrap()
        .with_legacy_delta_api()
        .with_schema_drop_error_classification();
        let provider = make_test_provider(
            "ws",
            "lh",
            Some("Lakehouse"),
            OneLakeApiKind::Delta,
            uri,
            Arc::new(inner),
        );
        (provider, task)
    }

    #[tokio::test]
    async fn delta_drop_database_checks_dfs_before_applying_if_exists() {
        use axum::extract::Path;
        use axum::routing::{delete, head};

        let deletes = Arc::new(Mutex::new(Vec::new()));
        let seen = Arc::clone(&deletes);
        let app = Router::new()
            .route(
                "/schemas/{name}",
                delete(|| async { (StatusCode::NOT_FOUND, r#"{"error_code":"SCHEMA_NOT_FOUND"}"#) }),
            )
            .route(
                "/ws/lh.Lakehouse/Tables/{schema}",
                head(|Path(schema): Path<String>, Query(params): Query<HashMap<String, String>>| async move {
                    assert_eq!(params["action"], "getStatus");
                    let (status, kind) = match schema.as_str() {
                        "missing" => (StatusCode::NOT_FOUND, ""),
                        "denied" => (StatusCode::FORBIDDEN, ""),
                        "file" => (StatusCode::OK, "file"),
                        _ => (StatusCode::OK, "directory"),
                    };
                    (status, [("x-ms-resource-type", kind)])
                })
                .delete(move |Path(schema): Path<String>, Query(params): Query<HashMap<String, String>>| {
                    let seen = Arc::clone(&seen);
                    async move {
                        let recursive = params["recursive"].parse::<bool>().unwrap();
                        let nonempty = schema == "nonempty";
                        seen.lock().unwrap().push((schema, recursive));
                        if nonempty && !recursive {
                            StatusCode::CONFLICT
                        } else {
                            StatusCode::OK
                        }
                    }
                }),
            );
        let (provider, task) = mock_delta_provider(app).await;
        for if_exists in [false, true] {
            for (schema, cascade) in [
                ("missing", true),
                ("file", true),
                ("denied", true),
                ("empty", false),
                ("nonempty", false),
                ("nonempty", true),
            ] {
                let result = provider
                    .drop_database(
                        &OneLakeCatalogProvider::single_level_namespace(schema),
                        DropDatabaseOptions { if_exists, cascade },
                    )
                    .await;
                match schema {
                    "missing" | "file" if !if_exists => assert!(matches!(
                        result,
                        Err(CatalogError::NotFound(CatalogObject::Schema, _))
                    )),
                    "denied" => assert!(matches!(result, Err(CatalogError::Forbidden(_)))),
                    "nonempty" if !cascade => {
                        assert!(matches!(result, Err(CatalogError::Conflict(_))))
                    }
                    _ => result.unwrap(),
                }
            }
            assert_eq!(
                *deletes.lock().unwrap(),
                [
                    ("empty".to_string(), false),
                    ("nonempty".to_string(), false),
                    ("nonempty".to_string(), true),
                ]
            );
            deletes.lock().unwrap().clear();
        }
        task.abort();
    }

    #[tokio::test]
    async fn delta_cascade_deletes_only_after_nonempty_and_successful_table_drops() {
        use axum::routing::{delete, get};

        let nonempty = r#"{"error_code":"SCHEMA_NOT_EMPTY"}"#;
        for (schema_status, body, list_status, drop_status, expected_drops, expected_dfs) in [
            (401, nonempty, 200, 200, 0, 0),
            (403, nonempty, 200, 200, 0, 0),
            (500, nonempty, 200, 200, 0, 0),
            (409, r#"{"error_code":"OTHER_CONFLICT"}"#, 200, 200, 0, 0),
            (409, nonempty, 403, 200, 0, 0),
            (409, nonempty, 200, 403, 1, 0),
            (409, nonempty, 200, 200, 1, 1),
            (
                400,
                r#"{"error_code":"FAILED_PRECONDITION","message":"Cannot delete schema with tables"}"#,
                200,
                200,
                1,
                1,
            ),
        ] {
            let drops = Arc::new(AtomicUsize::new(0));
            let dfs = Arc::new(AtomicUsize::new(0));
            let table_calls = Arc::clone(&drops);
            let dfs_calls = Arc::clone(&dfs);
            let app = Router::new()
                .route(
                    "/schemas/{name}",
                    delete(
                        move || async move { (StatusCode::from_u16(schema_status).unwrap(), body) },
                    )
                    .get(|| async { r#"{"name":"analytics"}"# }),
                )
                .route(
                    "/tables",
                    get(move || async move {
                        (
                            StatusCode::from_u16(list_status).unwrap(),
                            r#"{"tables":[{"name":"orders"}]}"#,
                        )
                    }),
                )
                .route(
                    "/tables/{name}",
                    delete(move || async move {
                        table_calls.fetch_add(1, Ordering::SeqCst);
                        StatusCode::from_u16(drop_status).unwrap()
                    }),
                )
                .route(
                    "/ws/lh.Lakehouse/Tables/analytics",
                    delete(move || async move {
                        dfs_calls.fetch_add(1, Ordering::SeqCst);
                        StatusCode::OK
                    }),
                );
            let (provider, task) = mock_delta_provider(app).await;
            let result = provider
                .drop_database(
                    &OneLakeCatalogProvider::single_level_namespace("analytics"),
                    DropDatabaseOptions {
                        if_exists: false,
                        cascade: true,
                    },
                )
                .await;
            task.abort();
            assert_eq!(
                (
                    drops.load(Ordering::SeqCst),
                    dfs.load(Ordering::SeqCst),
                    result.is_ok()
                ),
                (expected_drops, expected_dfs, expected_dfs == 1),
                "schema={schema_status}, list={list_status}, drop={drop_status}, result={result:?}"
            );
        }
    }

    #[tokio::test]
    async fn delta_delete_dfs_schema_directory_follows_continuation_tokens() {
        use axum::Router;
        use axum::extract::Query;
        use axum::http::{HeaderMap, HeaderValue};
        use axum::routing::delete;
        use tokio::net::TcpListener;

        let inner = Arc::new(RecordingCatalog::new(None));
        let seen_tokens = Arc::new(std::sync::Mutex::new(Vec::<Option<String>>::new()));
        let seen_clone = Arc::clone(&seen_tokens);

        let app = Router::new().route(
            "/{*path}",
            delete(move |Query(params): Query<HashMap<String, String>>| {
                let seen = Arc::clone(&seen_clone);
                async move {
                    assert_eq!(params.get("recursive").map(String::as_str), Some("true"));
                    let token = params.get("continuation").cloned();
                    seen.lock().unwrap().push(token.clone());
                    let mut headers = HeaderMap::new();
                    match token.as_deref() {
                        None => {
                            headers.insert("x-ms-continuation", HeaderValue::from_static("page-2"));
                            (axum::http::StatusCode::OK, headers)
                        }
                        Some("page-2") => {
                            headers.insert("x-ms-continuation", HeaderValue::from_static("page-3"));
                            (axum::http::StatusCode::OK, headers)
                        }
                        Some("page-3") => (axum::http::StatusCode::OK, headers),
                        Some("stuck") => {
                            headers.insert("x-ms-continuation", HeaderValue::from_static("stuck"));
                            (axum::http::StatusCode::OK, headers)
                        }
                        _ => (axum::http::StatusCode::BAD_REQUEST, headers),
                    }
                }
            }),
        );
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });

        let provider = make_test_provider(
            "My Workspace",
            "lh",
            Some("Lakehouse"),
            OneLakeApiKind::Delta,
            format!("http://{addr}"),
            inner,
        );
        provider
            .delete_dfs_schema_directory("analytics", true, true)
            .await
            .unwrap();
        assert_eq!(
            *seen_tokens.lock().unwrap(),
            vec![None, Some("page-2".to_string()), Some("page-3".to_string())]
        );
    }

    #[tokio::test]
    async fn delta_restrict_drop_database_uses_dfs_and_never_calls_unity_delete() {
        use axum::extract::Path;
        use axum::routing::{delete, head};

        let unity_deletes = Arc::new(AtomicUsize::new(0));
        let unity_seen = Arc::clone(&unity_deletes);
        let dfs_deletes = Arc::new(Mutex::new(Vec::<(String, bool)>::new()));
        let dfs_seen = Arc::clone(&dfs_deletes);

        let app = Router::new()
            .route(
                "/schemas/{name}",
                delete(move || {
                    let unity_seen = Arc::clone(&unity_seen);
                    async move {
                        unity_seen.fetch_add(1, Ordering::SeqCst);
                        // Live OneLake UC returns 204 and recursively deletes even with force=false.
                        StatusCode::NO_CONTENT
                    }
                }),
            )
            .route(
                "/ws/lh.Lakehouse/Tables/{schema}",
                head(
                    |Path(schema): Path<String>, Query(params): Query<HashMap<String, String>>| async move {
                        assert_eq!(params["action"], "getStatus");
                        let (status, kind) = match schema.as_str() {
                            "missing" => (StatusCode::NOT_FOUND, ""),
                            "file" => (StatusCode::OK, "file"),
                            "denied" => (StatusCode::FORBIDDEN, ""),
                            _ => (StatusCode::OK, "directory"),
                        };
                        (status, [("x-ms-resource-type", kind)])
                    },
                )
                .delete(
                    move |Path(schema): Path<String>,
                          Query(params): Query<HashMap<String, String>>| {
                        let dfs_seen = Arc::clone(&dfs_seen);
                        async move {
                            let recursive = params["recursive"].parse::<bool>().unwrap();
                            dfs_seen.lock().unwrap().push((schema.clone(), recursive));
                            match schema.as_str() {
                                "empty" => StatusCode::OK,
                                "nonempty" => StatusCode::CONFLICT,
                                "raced_missing" => StatusCode::NOT_FOUND,
                                _ => unreachable!("unexpected DFS DELETE for {schema}"),
                            }
                        }
                    },
                ),
            );
        let (provider, task) = mock_delta_provider(app).await;

        for if_exists in [false, true] {
            // Empty schema succeeds via non-recursive DFS delete.
            provider
                .drop_database(
                    &OneLakeCatalogProvider::single_level_namespace("empty"),
                    DropDatabaseOptions {
                        if_exists,
                        cascade: false,
                    },
                )
                .await
                .unwrap();

            // Non-empty schema fails with Conflict and preserves tables.
            let err = provider
                .drop_database(
                    &OneLakeCatalogProvider::single_level_namespace("nonempty"),
                    DropDatabaseOptions {
                        if_exists,
                        cascade: false,
                    },
                )
                .await
                .unwrap_err();
            assert!(matches!(err, CatalogError::Conflict(_)), "{err:?}");

            // Missing schema, non-directory file, and concurrent delete race honor if_exists.
            for schema in ["missing", "file", "raced_missing"] {
                let result = provider
                    .drop_database(
                        &OneLakeCatalogProvider::single_level_namespace(schema),
                        DropDatabaseOptions {
                            if_exists,
                            cascade: false,
                        },
                    )
                    .await;
                if if_exists {
                    result.unwrap();
                } else {
                    assert!(
                        matches!(result, Err(CatalogError::NotFound(CatalogObject::Database, ref name)) if name == schema),
                        "schema={schema}: {result:?}"
                    );
                }
            }

            // Permission error propagates.
            let err = provider
                .drop_database(
                    &OneLakeCatalogProvider::single_level_namespace("denied"),
                    DropDatabaseOptions {
                        if_exists,
                        cascade: false,
                    },
                )
                .await
                .unwrap_err();
            assert!(matches!(err, CatalogError::Forbidden(_)), "{err:?}");

            assert_eq!(unity_deletes.load(Ordering::SeqCst), 0);
            assert_eq!(
                *dfs_deletes.lock().unwrap(),
                vec![
                    ("empty".to_string(), false),
                    ("nonempty".to_string(), false),
                    ("raced_missing".to_string(), false),
                ]
            );
            dfs_deletes.lock().unwrap().clear();
        }
        task.abort();
    }

    #[tokio::test]
    async fn normalize_onelake_https_location_encodes_special_characters_and_round_trips() {
        use sail_common_datafusion::catalog::StorageAccess;

        let cases = [
            (
                "My Workspace",
                "https://onelake.dfs.fabric.microsoft.com/My Workspace/lh.Lakehouse/Tables/dbo/t",
                "abfss://My%20Workspace@onelake.dfs.fabric.microsoft.com/lh.Lakehouse/Tables/dbo/t",
            ),
            (
                "My Workspace",
                "https://onelake.dfs.fabric.microsoft.com/My%20Workspace/lh.Lakehouse/Tables/dbo/t",
                "abfss://My%20Workspace@onelake.dfs.fabric.microsoft.com/lh.Lakehouse/Tables/dbo/t",
            ),
            (
                "My%20Workspace",
                "https://onelake.dfs.fabric.microsoft.com/My%2520Workspace/lh.Lakehouse/Tables/dbo/t",
                "abfss://My%2520Workspace@onelake.dfs.fabric.microsoft.com/lh.Lakehouse/Tables/dbo/t",
            ),
            (
                "Team:A@B#1?x",
                "https://onelake.dfs.fabric.microsoft.com/Team:A@B#1?x/lh.Lakehouse/Tables/dbo/t",
                "abfss://Team%3AA%40B%231%3Fx@onelake.dfs.fabric.microsoft.com/lh.Lakehouse/Tables/dbo/t",
            ),
            (
                "Team:A@B#1?x",
                "https://westus-onelake.dfs.fabric.microsoft.com/Team%3AA%40B%231%3Fx/lh.Lakehouse/Tables/dbo/t",
                "abfss://Team%3AA%40B%231%3Fx@westus-onelake.dfs.fabric.microsoft.com/lh.Lakehouse/Tables/dbo/t",
            ),
        ];

        let ns = OneLakeCatalogProvider::single_level_namespace("dbo");
        for (workspace, https, expected_abfss) in cases {
            let normalized = normalize_onelake_https_location(https).unwrap();
            assert_eq!(normalized, expected_abfss, "input={https}");

            let parsed = Url::parse(&normalized).unwrap();
            assert_eq!(
                sail_object_store::onelake_workspace(&parsed).unwrap(),
                workspace
            );
            assert!(onelake_locations_match(https, &normalized));

            let provider = OneLakeCatalogProvider::new(
                "catalog".into(),
                workspace.into(),
                "lh".into(),
                Some("Lakehouse".into()),
                OneLakeApiKind::Delta,
                Some("test-token".into()),
                false,
            )
            .unwrap()
            .with_bearer_token_forwarding(true)
            .unwrap();
            let canonical = provider.onelake_table_location("dbo", "t");
            if normalized.contains("@onelake.dfs.fabric.microsoft.com/") {
                assert_eq!(normalized, canonical);
                assert!(onelake_locations_match(https, &canonical));
            }
            let creds = provider
                .get_table_storage_credentials(
                    &ns,
                    "t",
                    TableStorageCredentialsRequest {
                        location: normalized,
                        access: StorageAccess::ReadWrite,
                        format: LakehouseFormat::Delta,
                        table_id: None,
                        staging_table_id: None,
                    },
                )
                .await
                .unwrap();
            assert!(creds.is_some());
        }

        // Segments after the workspace (including spaces and special chars) are also encoded.
        assert_eq!(
            normalize_onelake_https_location(
                "https://onelake.dfs.fabric.microsoft.com/My Workspace/my lh#1.Lakehouse/Tables/dbo/t?1/"
            )
            .as_deref(),
            Some(
                "abfss://My%20Workspace@onelake.dfs.fabric.microsoft.com/my%20lh%231.Lakehouse/Tables/dbo/t%3F1/"
            )
        );
        // Dot workspace segments (literal or percent-encoded) are rejected.
        assert_eq!(
            normalize_onelake_https_location(
                "https://onelake.dfs.fabric.microsoft.com/%2e%2e/lh.Lakehouse/Tables/dbo/t"
            ),
            None
        );
    }

    #[test]
    fn onelake_delta_unity_uri_percent_encodes_workspace_and_item_segments() {
        let uri = onelake_delta_unity_uri("My#Workspace?1 100%", "my#lh?1", Some("Lakehouse"));
        assert_eq!(
            uri,
            "https://onelake.table.fabric.microsoft.com/delta/My%23Workspace%3F1%20100%25/my%23lh%3F1.Lakehouse/api/2.1/unity-catalog"
        );
        let parsed = Url::parse(&uri).unwrap();
        assert!(parsed.query().is_none());
        assert!(parsed.fragment().is_none());
        let decoded_segments: Vec<String> = parsed
            .path_segments()
            .unwrap()
            .map(|s| percent_decode_str(s).decode_utf8().unwrap().into_owned())
            .collect();
        assert_eq!(
            decoded_segments,
            vec![
                "delta",
                "My#Workspace?1 100%",
                "my#lh?1.Lakehouse",
                "api",
                "2.1",
                "unity-catalog",
            ]
        );

        let guid_uri = onelake_delta_unity_uri(
            "11111111-2222-3333-4444-555555555555",
            "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee",
            None,
        );
        assert_eq!(
            guid_uri,
            "https://onelake.table.fabric.microsoft.com/delta/11111111-2222-3333-4444-555555555555/aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee/api/2.1/unity-catalog"
        );
    }
}
