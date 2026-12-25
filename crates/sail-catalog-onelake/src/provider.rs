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
};
use sail_catalog::utils::quote_names_if_needed;
use sail_catalog_iceberg::{
    IcebergRestCatalogOptions, IcebergRestCatalogProvider, REST_CATALOG_PROP_URI,
    REST_CATALOG_PROP_WAREHOUSE,
};
use sail_catalog_unity::{UnityCatalogOptions, UnityCatalogProvider};
use sail_common::utils::http::SAIL_USER_AGENT;
use sail_common_datafusion::catalog::delta::{DeltaCatalogCommit, DeltaCatalogMetadataSync};
use sail_common_datafusion::catalog::{
    DatabaseStatus, PartitionTransform, TableColumnStatus, TableKind, TableStatus,
    TableStorageCredentials, canonical_storage_scheme, is_onelake_storage_host,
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
/// DFS directory API and Delta tables directly under `Tables/<schema>/<table>`, then reads
/// back the discovered catalog entry.
pub struct OneLakeCatalogProvider {
    name: String,
    config: OneLakeCatalogConfig,
    credentials: Arc<dyn CatalogCredentials>,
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
        let credentials = Arc::new(credentials) as Arc<dyn CatalogCredentials>;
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
                            credentials: Arc::clone(&credentials),
                            // The default of the Unity Catalog provider names products for
                            // Databricks, which do not concern OneLake.
                            user_agent: Some(SAIL_USER_AGENT.to_string()),
                            vended_credentials,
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
                let uri = ONE_LAKE_ICEBERG_ENDPOINT.to_string();
                let mut properties = HashMap::new();
                properties.insert(REST_CATALOG_PROP_URI.to_string(), uri);
                properties.insert(REST_CATALOG_PROP_WAREHOUSE.to_string(), item_path);
                Arc::new(
                    IcebergRestCatalogProvider::new(
                        name.clone(),
                        IcebergRestCatalogOptions {
                            credentials: Arc::clone(&credentials),
                            properties,
                            sigv4: None,
                            vended_credentials,
                        },
                    )?
                    // OneLake's Iceberg REST endpoint rejects `stage-create: true` with HTTP 400.
                    .with_stage_create_unsupported(),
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
            http_client,
            dfs_endpoint: ONE_LAKE_DFS_ENDPOINT.to_string(),
            inner,
        })
    }

    fn catalog_name(&self) -> String {
        onelake_catalog_name(&self.config.item_name, self.config.item_type.as_deref())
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
        for attempt in 0..2 {
            let token = self.credentials.retrieve().await?;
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
                && attempt == 0
                && let Some(ref rejected) = token
            {
                self.credentials.invalidate(rejected).await;
                continue;
            }
            return Ok(resp);
        }
        Err(CatalogError::Unauthorized(
            "OneLake DFS authentication failed after token refresh".to_string(),
        ))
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
            return if if_not_exists {
                Ok(())
            } else {
                Err(CatalogError::AlreadyExists(
                    CatalogObject::Database,
                    schema.to_string(),
                ))
            };
        }
        Err(map_dfs_status_error(status, "create"))
    }

    async fn delete_dfs_schema_directory(&self, schema: &str) -> CatalogResult<()> {
        const MAX_CONTINUATION_PAGES: usize = 10_000;
        let url = self.onelake_schema_dfs_url(schema);
        let mut continuation: Option<String> = None;
        for _ in 0..MAX_CONTINUATION_PAGES {
            let mut query: Vec<(&str, &str)> = vec![("recursive", "true")];
            if let Some(ref token) = continuation {
                query.push(("continuation", token.as_str()));
            }
            let resp = self
                .send_dfs_request(reqwest::Method::DELETE, &url, &query, &[])
                .await?;
            let status = resp.status();
            if status == StatusCode::NOT_FOUND {
                return Ok(());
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

    async fn await_discovered_delta_table(
        &self,
        database: &Namespace,
        table: &str,
        is_external: bool,
    ) -> CatalogResult<TableStatus> {
        let mut last_not_found = None;
        for delay_ms in [0u64, 100, 250, 500, 1000] {
            if delay_ms > 0 {
                tokio::time::sleep(Duration::from_millis(delay_ms)).await;
            }
            match self.get_table(database, table).await {
                Ok(status) => return Ok(status),
                Err(err @ CatalogError::NotFound(_, _)) => {
                    last_not_found = Some(err);
                }
                Err(err) => return Err(err),
            }
        }
        if is_external {
            return Err(CatalogError::NotSupported(
                "OneLake Delta catalog only discovers tables stored under the Lakehouse Tables/<schema>/<table> path; external locations outside the Lakehouse are not supported by OneLake's Unity Catalog endpoint".to_string(),
            ));
        }
        Err(last_not_found
            .unwrap_or_else(|| CatalogError::NotFound(CatalogObject::Table, table.to_string())))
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
    if workspace.is_empty() || workspace == "." || workspace == ".." || rest.is_empty() {
        return None;
    }
    Some(format!("abfss://{workspace}@{host}/{rest}"))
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
        Some((scheme, user, host, port, segments))
    };
    matches!((normalize(lhs), normalize(rhs)), (Some(a), Some(b)) if a == b)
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
    if workspace.is_empty() || workspace == "." || workspace == ".." || rest.is_empty() {
        return None;
    }
    let encoded_ws = encode_onelake_segment_idempotent(workspace);
    let encoded_rest = rest
        .split('/')
        .map(encode_onelake_segment_idempotent)
        .collect::<Vec<_>>()
        .join("/");
    Some(format!(
        "abfss://{encoded_ws}@onelake.dfs.fabric.microsoft.com/{encoded_rest}"
    ))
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
        self.inner.vended_credentials_enabled()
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
            match self.get_database(&schema_ns).await {
                Ok(existing) if options.if_not_exists => return Ok(existing),
                Ok(_) => {
                    return Err(CatalogError::AlreadyExists(CatalogObject::Database, schema));
                }
                Err(CatalogError::NotFound(_, _)) => {}
                Err(e) => return Err(e),
            }
            self.create_dfs_schema_directory(&schema, options.if_not_exists)
                .await?;
            return match self.get_database(&schema_ns).await {
                Ok(status) => Ok(status),
                Err(CatalogError::NotFound(_, _)) => Ok(DatabaseStatus {
                    catalog: self.name.clone(),
                    database: vec![schema.clone()],
                    comment: options.comment,
                    location: Some(self.onelake_schema_location(&schema)),
                    properties: options.properties,
                }),
                Err(e) => Err(e),
            };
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
            let schema = self.extract_delta_schema_name(database)?;
            let schema_ns = Self::single_level_namespace(&schema);
            match self.inner.drop_database(&schema_ns, options.clone()).await {
                Ok(()) => return Ok(()),
                Err(err @ CatalogError::Conflict(_)) if options.cascade => {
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
                    self.delete_dfs_schema_directory(&schema).await?;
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
            let schema_ns = Self::single_level_namespace(&schema);
            validate_onelake_path_segment("table", table)?;
            let canonical_location = self.onelake_table_location(&schema, table);
            if options.is_write_precondition {
                // For CTAS / DataFrame writes, `CatalogCommand::CreateTable` runs as a
                // precondition before the Delta writer commits version 0 into
                // `Tables/<schema>/<table>`. OneLake discovers the table automatically as
                // soon as the Delta commit lands, so return the planned TableStatus here
                // without waiting for `_delta_log` before the write executes.
                let location = if let Some(loc) = options.location.as_deref() {
                    let normalized =
                        normalize_onelake_https_location(loc).unwrap_or_else(|| loc.to_string());
                    if options.is_external
                        && !onelake_locations_match(&normalized, &canonical_location)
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
                        metadata: col.metadata,
                        name: col.name,
                        data_type: col.data_type,
                        nullable: col.nullable,
                        comment: col.comment,
                        default: col.default,
                        generated_always_as: col.generated_always_as,
                        identity: col.identity,
                        is_partition: false,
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
            return self
                .await_discovered_delta_table(&schema_ns, table, options.is_external)
                .await;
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
            return Ok((status, TableStorageCredentialsUpdate::NotLoaded));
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
        let allow_non_staged_create = matches!(self.config.api, OneLakeApiKind::Iceberg)
            && matches!(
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
                    mode: LakeSourceCreateMetadataMode::PathManaged,
                })
            };
        }
        self.inner.create_table_metadata_requirement(options)
    }

    fn lakehouse_capabilities(&self) -> Vec<LakehouseCapability> {
        if matches!(self.config.api, OneLakeApiKind::Delta) {
            // OneLake's Unity Catalog endpoint does not support `/delta/v1` ratified commits
            // or UC credential vending; Delta tables use filesystem commit authority with
            // OneLake Entra bearer tokens.
            return vec![];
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
            let resolved = resolve_lakehouse_table_status(
                self.get_name(),
                request.catalog_table,
                &status,
                request.operation,
                &[],
            );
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
            return Ok(resolve_lakehouse_table_status(
                self.get_name(),
                request.catalog_table,
                status,
                request.operation,
                &[],
            ));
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
            let schema_ns = Self::single_level_namespace(&schema);
            validate_onelake_path_segment("table", table)?;
            // Verify schema exists before writing any Delta log files.
            self.get_database(&schema_ns).await?;

            let mut plan = plan_lakehouse_create_from_requirement(
                self.get_name(),
                request.catalog_table,
                &request.options,
                requirement,
                &[],
            );

            let canonical_location = self.onelake_table_location(&schema, table);
            let explicit_location = request
                .options
                .is_external
                .then_some(request.options.location.as_deref())
                .flatten()
                .map(|loc| {
                    normalize_onelake_https_location(loc).unwrap_or_else(|| loc.to_string())
                });

            match self.get_table(&schema_ns, table).await {
                Ok(existing) => {
                    let existing_location = match &existing.kind {
                        TableKind::Table { location, .. } => location.clone(),
                        _ => None,
                    }
                    .unwrap_or_else(|| canonical_location.clone());

                    if request.options.mode.is_replace() {
                        if let Some(ref loc) = explicit_location
                            && !onelake_locations_match(loc, &existing_location)
                            && !onelake_locations_match(loc, &canonical_location)
                        {
                            return Err(external_delta_location_error());
                        }
                        plan.table.status.location = Some(existing_location.clone());
                        plan.table.execution.table_identity.table_uri = Some(existing_location);
                        return Ok(plan);
                    }
                    if request.options.mode.ignore_if_exists()
                        && !request.options.is_write_precondition
                    {
                        plan.table.status.location = Some(existing_location.clone());
                        plan.table.execution.table_identity.table_uri = Some(existing_location);
                        plan.materialization = LakehouseCreateMaterialization::None;
                        return Ok(plan);
                    }
                    return Err(CatalogError::AlreadyExists(
                        CatalogObject::Table,
                        quote_names_if_needed(&[&schema, table]),
                    ));
                }
                Err(CatalogError::NotFound(_, _)) => {
                    if request.options.mode.replace_requires_existing() {
                        return Err(CatalogError::NotFound(
                            CatalogObject::Table,
                            quote_names_if_needed(&[&schema, table]),
                        ));
                    }
                    if let Some(ref loc) = explicit_location
                        && !onelake_locations_match(loc, &canonical_location)
                    {
                        return Err(external_delta_location_error());
                    }
                    let target_location = explicit_location.unwrap_or(canonical_location);
                    plan.table.status.location = Some(target_location.clone());
                    plan.table.execution.table_identity.table_uri = Some(target_location);
                    return Ok(plan);
                }
                Err(e) => return Err(e),
            }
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
            return Ok(None);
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

    use axum::Router;
    use axum::extract::Query;
    use axum::http::StatusCode as AxumStatusCode;
    use axum::routing::put;
    use sail_catalog::credentials::StaticCatalogCredentials;
    use sail_catalog::error::CatalogError;
    use tokio::net::TcpListener;

    use super::*;

    type RenameCall = (Namespace, String, Namespace, String);

    struct RecordingCatalog {
        calls: Mutex<Vec<RenameCall>>,
        result: Mutex<Option<CatalogResult<()>>>,
        databases: Mutex<Vec<DatabaseStatus>>,
        tables: Mutex<Vec<TableStatus>>,
    }

    impl RecordingCatalog {
        fn new(result: Option<CatalogResult<()>>) -> Self {
            Self {
                calls: Mutex::new(Vec::new()),
                result: Mutex::new(result),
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
            credentials: Arc::new(StaticCatalogCredentials::new("test-token".into())),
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
                assert!(!provider.case_insensitive_identifiers());
                assert_eq!(
                    Vec::<String>::from(provider.default_namespace()),
                    vec!["dbo".to_string()]
                );
            }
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
            inner.clone(),
        );
        let ns = Namespace {
            head: "analytics".into(),
            tail: vec![],
        };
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
        assert_eq!(status.database, vec!["analytics".to_string()]);
        assert_eq!(
            status.location.as_deref(),
            Some(
                "abfss://My%20Workspace@onelake.dfs.fabric.microsoft.com/lh.Lakehouse/Tables/analytics"
            )
        );
        assert_eq!(
            *created.lock().unwrap(),
            vec!["My Workspace/lh.Lakehouse/Tables/analytics".to_string()]
        );
    }

    #[tokio::test]
    async fn delta_plan_lakehouse_create_targets_canonical_onelake_table_path() {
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
                mode: LakeSourceCreateMetadataMode::PathManaged,
                ..
            }
        ));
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
        let plan = provider
            .plan_lakehouse_create(
                &dbo,
                "orders",
                LakehouseCreateRequest {
                    catalog_table: vec!["onelake".into(), "dbo".into(), "orders".into()],
                    options: CreateTableOptions {
                        columns: vec![],
                        comment: None,
                        constraints: vec![],
                        location: Some(
                            "https://onelake.dfs.fabric.microsoft.com/My%20Workspace/lh.Lakehouse/Tables/dbo/orders/"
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
                        is_write_precondition: false,
                    },
                },
            )
            .await
            .unwrap();
        assert_eq!(
            plan.table.status.location.as_deref(),
            Some(
                "abfss://My%20Workspace@onelake.dfs.fabric.microsoft.com/lh.Lakehouse/Tables/dbo/orders/"
            )
        );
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
            provider.delete_dfs_schema_directory(schema).await,
        ] {
            let err = result.unwrap_err();
            assert!(matches!(&err, CatalogError::Forbidden(msg) if msg.contains("HTTP 403")));
            assert!(!format!("{err} {err:?}").contains("private-sentinel"));
        }
        provider.dfs_endpoint = "invalid://private-sentinel-host".into();
        let err = provider
            .delete_dfs_schema_directory(schema)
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
                        "exists" => (AxumStatusCode::CONFLICT, "PathAlreadyExists"),
                        "conditional" => (AxumStatusCode::PRECONDITION_FAILED, "ConditionNotMet"),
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
        for schema in ["conflict", "lease", "exists", "conditional", "uncoded"] {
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
                    "uncoded" if if_not_exists => {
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

    #[tokio::test]
    async fn delta_cascade_deletes_only_after_nonempty_and_successful_table_drops() {
        use std::sync::atomic::{AtomicUsize, Ordering};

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
                    credentials: Arc::new(StaticCatalogCredentials::new("test-token".into())),
                    user_agent: None,
                    vended_credentials: false,
                },
            )
            .unwrap()
            .with_legacy_delta_api();
            let provider = make_test_provider(
                "ws",
                "lh",
                Some("Lakehouse"),
                OneLakeApiKind::Delta,
                uri,
                Arc::new(inner),
            );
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
            .delete_dfs_schema_directory("analytics")
            .await
            .unwrap();
        assert_eq!(
            *seen_tokens.lock().unwrap(),
            vec![None, Some("page-2".to_string()), Some("page-3".to_string())]
        );
    }
}
