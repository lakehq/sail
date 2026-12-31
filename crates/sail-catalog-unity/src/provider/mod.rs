// SPDX-License-Identifier: Apache-2.0

mod commit;
mod credentials;
mod delta_api;
mod staging;
mod view;

#[cfg(test)]
mod tests;

use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use arrow::datatypes::DataType;
use sail_catalog::credentials::CatalogCredentials;
use sail_catalog::error::{CatalogError, CatalogObject, CatalogResult};
use sail_catalog::lakehouse::{
    DeltaCommitOutcome, DeltaInPlaceReplacePlan, DeltaInPlaceReplaceRequest,
    DeltaRatifiedCommitRequest, DeltaRatifiedCommitResponse, LakehouseCapability,
    LakehouseCreatePlan, LakehouseCreateRequest, LakehouseResolvedTable,
    RegisterStagedDeltaTableRequest, ResolveLakehouseTableRequest, TableStorageCredentialsRequest,
    TableStorageCredentialsUpdate, resolve_lakehouse_table_status,
};
use sail_catalog::openapi::{ApiError, REDACTED, sanitize_url};
use sail_catalog::provider::{
    AlterTableOptions, CatalogProvider, CreateDatabaseOptions, CreateTableColumnOptions,
    CreateTableMetadataRequirement, CreateTableOptions, CreateViewOptions, DropDatabaseOptions,
    DropTableOptions, DropViewOptions, LakeSourceCreateMetadataMode, Namespace, PartitionTransform,
};
use sail_catalog::utils::{get_property, quote_names_if_needed, quote_namespace_if_needed};
use sail_common::spec::SPARK_METADATA_JSON_KEY;
use sail_common_datafusion::catalog::delta::{
    DELTA_UNITY_TABLE_ID_KEY, DeltaCatalogCommit, DeltaCatalogManaged, DeltaCatalogMetadataSync,
};
use sail_common_datafusion::catalog::{
    CommitAuthority, DatabaseStatus, LakehouseAuthority, MetadataPointerAuthority,
    TableColumnStatus, TableKind, TableStatus, TableStorageCredentials, identity_partition_fields,
};
use sail_common_datafusion::column_features::{ColumnFeatureKey, ColumnFeatures};
use tokio::sync::OnceCell;

use self::delta_api::{DeltaCommitApi, ProbedTable, ResolvedDeltaCommitApi};
use crate::data_type::{
    contains_variant_type, field_to_unity_column_type, normalize_unity_delta_column_type,
    unity_type_to_data_type_with_metadata,
};
use crate::r#gen::ApiClient;
use crate::{delta_gen, r#gen};

pub(crate) const DEFAULT_URI: &str = "http://localhost:8080/api/2.1/unity-catalog";

/// The path of the Unity Catalog API in a workspace.
pub(crate) const WORKSPACE_API_PATH: &str = "/api/2.1/unity-catalog";

/// The time allowed to connect to the Unity Catalog server.
pub(crate) const CONNECT_TIMEOUT: Duration = Duration::from_secs(10);

/// The time allowed for a request to the Unity Catalog server, from sending the request
/// to reading the whole response.
pub(crate) const REQUEST_TIMEOUT: Duration = Duration::from_secs(120);

/// The maximum number of pages read for a list request.
const MAX_LIST_PAGES: usize = 10_000;

/// The page tokens of a list request, which stops a listing that the server never ends.
#[derive(Default)]
struct PageTokens {
    seen: HashSet<String>,
}

impl PageTokens {
    /// Returns the token of the next page, or `None` after the last page.
    /// A page can be empty while there are more pages.
    fn next(&mut self, token: Option<String>, list: &str) -> CatalogResult<Option<String>> {
        let Some(token) = token.filter(|token| !token.is_empty()) else {
            return Ok(None);
        };
        if self.seen.len().saturating_add(1) >= MAX_LIST_PAGES {
            return Err(CatalogError::External(format!(
                "Failed to list {list}: the server returned more than {MAX_LIST_PAGES} pages"
            )));
        }
        if !self.seen.insert(token.clone()) {
            return Err(CatalogError::External(format!(
                "Failed to list {list}: the server returned a page token again"
            )));
        }
        Ok(Some(token))
    }
}

/// Provider for Unity Catalog.
pub struct UnityCatalogProvider {
    name: String,
    options: UnityCatalogOptions,
    http_client: reqwest::Client,
    user_agent: reqwest::header::HeaderValue,
    /// Whether this provider is fixed to the legacy `/api/2.1/unity-catalog` surface
    /// (used by Unity-compatible endpoints such as OneLake that do not expose `/delta/v1`).
    use_legacy_delta_api: bool,
    classify_schema_drop_errors: bool,
    /// Optional location normalizer applied to catalog-reported storage locations and
    /// internal location comparisons (e.g. OneLake `https://onelake.dfs...` -> `abfss://...`).
    location_normalizer: Option<fn(&str) -> Option<String>>,
    /// Keep Delta API discovery separate for case-sensitive Unity Catalog names.
    delta_commit_apis: Mutex<HashMap<String, Arc<OnceCell<DeltaCommitApi>>>>,
    /// Lowercased catalog names whose `/delta/v1` endpoint is known to reject external Delta
    /// table metadata updates (such as managed-only `/delta/v1` deployments).
    external_delta_sync_unsupported: Mutex<HashSet<String>>,
}

#[derive(Clone)]
pub struct UnityCatalogOptions {
    pub default_catalog: String,
    pub uri: String,
    pub credentials: Arc<dyn CatalogCredentials>,
    /// The value of the `User-Agent` header of the requests to the catalog,
    /// or `None` for [`crate::config::UNITY_USER_AGENT`].
    pub user_agent: Option<String>,
    pub vended_credentials: bool,
}

impl std::fmt::Debug for UnityCatalogOptions {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("UnityCatalogOptions")
            .field("default_catalog", &self.default_catalog)
            .field("uri", &sanitize_url(&self.uri))
            .field("credentials", &REDACTED)
            .field("user_agent", &self.user_agent)
            .field("vended_credentials", &self.vended_credentials)
            .finish()
    }
}

impl UnityCatalogProvider {
    pub fn new(name: String, options: UnityCatalogOptions) -> CatalogResult<Self> {
        let http_client = reqwest::Client::builder()
            .connect_timeout(CONNECT_TIMEOUT)
            .timeout(REQUEST_TIMEOUT)
            .redirect(reqwest::redirect::Policy::none())
            .build()
            .map_err(|e| CatalogError::External(format!("Failed to create HTTP client: {e}")))?;
        let user_agent =
            crate::config::user_agent_header_or_default(options.user_agent.as_deref())?;
        Ok(Self {
            name,
            options,
            http_client,
            user_agent,
            use_legacy_delta_api: false,
            classify_schema_drop_errors: false,
            location_normalizer: None,
            delta_commit_apis: Mutex::new(HashMap::new()),
            external_delta_sync_unsupported: Mutex::new(HashSet::new()),
        })
    }

    pub(super) fn is_external_delta_sync_unsupported(&self, catalog_name: &str) -> bool {
        self.external_delta_sync_unsupported
            .lock()
            .map(|set| set.contains(&catalog_name.to_ascii_lowercase()))
            .unwrap_or(false)
    }

    pub(super) fn mark_external_delta_sync_unsupported(&self, catalog_name: &str) {
        if let Ok(mut set) = self.external_delta_sync_unsupported.lock() {
            set.insert(catalog_name.to_ascii_lowercase());
        }
    }

    /// Configures this provider to use the legacy Unity Catalog Delta API without probing
    /// `/delta/v1/config`. Used by Unity-compatible endpoints (such as Microsoft Fabric
    /// OneLake) that do not implement the UC Delta REST API surface.
    pub fn with_legacy_delta_api(mut self) -> Self {
        self.use_legacy_delta_api = true;
        self
    }

    /// Distinguish missing and non-empty schemas for catalogs with a storage fallback.
    /// Standalone Unity clients keep the original request error for a failed DROP.
    pub fn with_schema_drop_error_classification(mut self) -> Self {
        self.classify_schema_drop_errors = true;
        self
    }

    /// Configures a location normalizer applied uniformly to storage locations returned
    /// by Unity Catalog and compared internally (such as OneLake `https://` -> `abfss://`).
    pub fn with_location_normalizer(mut self, normalizer: fn(&str) -> Option<String>) -> Self {
        self.location_normalizer = Some(normalizer);
        self
    }

    pub(super) fn normalize_location(&self, location: String) -> String {
        match self.location_normalizer {
            Some(normalizer) => normalizer(&location).unwrap_or(location),
            None => location,
        }
    }

    #[cfg(test)]
    pub(super) async fn get_client(&self) -> CatalogResult<ApiClient> {
        self.get_client_with_token().await.map(|(client, _)| client)
    }

    pub(super) async fn get_client_with_token(&self) -> CatalogResult<(ApiClient, Option<String>)> {
        let (headers, token) = self.get_request_headers_with_token().await?;
        Ok((
            ApiClient::new(self.options.uri.clone(), self.http_client.clone(), headers),
            token,
        ))
    }

    pub(super) async fn get_delta_client_with_token(
        &self,
    ) -> CatalogResult<(delta_gen::ApiClient, Option<String>)> {
        let (headers, token) = self.get_request_headers_with_token().await?;
        Ok((
            delta_gen::ApiClient::new(self.options.uri.clone(), self.http_client.clone(), headers),
            token,
        ))
    }

    async fn get_request_headers_with_token(
        &self,
    ) -> CatalogResult<(reqwest::header::HeaderMap, Option<String>)> {
        let mut headers = reqwest::header::HeaderMap::new();
        let token = self.options.credentials.retrieve().await?;

        if let Some(token) = token.as_deref() {
            let mut header = reqwest::header::HeaderValue::from_str(&format!("Bearer {token}"))
                .map_err(|e| {
                    CatalogError::External(format!("Failed to create header value from token: {e}"))
                })?;
            header.set_sensitive(true);
            headers.insert(reqwest::header::AUTHORIZATION, header);
        }

        headers.insert(reqwest::header::USER_AGENT, self.user_agent.clone());

        Ok((headers, token))
    }

    pub(super) fn get_catalog_and_schema_name(
        &self,
        namespace: &Namespace,
    ) -> CatalogResult<(String, String)> {
        match namespace.tail.as_slice() {
            [] => Ok((
                self.options.default_catalog.to_string(),
                namespace.head.to_string(),
            )),
            [x] => Ok((namespace.head.to_string(), x.to_string())),
            _ => Err(CatalogError::InvalidNamespace(format!(
                "Unity Catalog does not support multi-level schema name: {}",
                quote_namespace_if_needed(namespace)
            ))),
        }
    }

    /// Returns full name of an object for the REST API (`catalog.schema.table`).
    ///
    /// Names are joined without SQL quoting. Unity Catalog does not parse backticks in
    /// full names, so `` main.`a-b` `` would refer to a schema named `` `a-b` `` instead of `a-b`.
    fn full_name(names: &[&str]) -> String {
        names.join(".")
    }

    fn schema_info_to_database_status(
        &self,
        schema_info: r#gen::SchemaInfo,
        catalog_name: &str,
        schema_name: Option<&str>,
    ) -> DatabaseStatus {
        let catalog_name = schema_info.catalog_name.unwrap_or(catalog_name.to_string());
        let schema_name = if let Some(schema_name) = schema_name {
            schema_info.name.unwrap_or(schema_name.to_string())
        } else {
            schema_info.name.unwrap_or_default()
        };
        let database = vec![catalog_name, schema_name];

        let mut properties: HashMap<String, String> = schema_info
            .properties
            .map(|p| p.0.into_iter().collect())
            .unwrap_or_default();
        for (key, value) in &mut properties {
            if key.eq_ignore_ascii_case("location") {
                let normalized = self.normalize_location(std::mem::take(value));
                *value = normalized;
            }
        }
        if let Some(created_at) = schema_info.created_at
            && !properties.contains_key("created_at")
        {
            properties.insert("created_at".to_string(), created_at.to_string());
        }
        if let Some(created_by) = schema_info.created_by
            && !properties.contains_key("created_by")
        {
            properties.insert("created_by".to_string(), created_by);
        }
        if let Some(owner) = schema_info.owner
            && !properties.contains_key("owner")
        {
            properties.insert("owner".to_string(), owner);
        }
        if let Some(schema_id) = schema_info.schema_id
            && !properties.contains_key("schema_id")
        {
            properties.insert("schema_id".to_string(), schema_id);
        }
        if let Some(updated_at) = schema_info.updated_at
            && !properties.contains_key("updated_at")
        {
            properties.insert("updated_at".to_string(), updated_at.to_string());
        }
        if let Some(updated_by) = schema_info.updated_by
            && !properties.contains_key("updated_by")
        {
            properties.insert("updated_by".to_string(), updated_by);
        }

        let location = get_property(&properties, "location").map(|l| self.normalize_location(l));

        DatabaseStatus {
            catalog: self.name.clone(),
            database,
            comment: schema_info.comment,
            location,
            properties: properties.into_iter().collect(),
        }
    }

    pub(super) fn column_info_to_status(
        mut col: r#gen::ColumnInfo,
        is_partition: bool,
    ) -> CatalogResult<TableColumnStatus> {
        let resolved = unity_type_to_data_type_with_metadata(
            col.type_name.map(|type_name| *type_name),
            col.type_json.take(),
            col.type_text.take(),
            col.type_precision,
            col.type_scale,
            col.type_interval_type.take(),
        )?;
        let metadata: BTreeMap<String, String> = resolved.metadata.into_iter().collect();
        let features = ColumnFeatures::from_metadata_map(&metadata);
        let comment = col.comment.take().or_else(|| features.comment());
        let default = features.current_default();
        let generated_always_as = features.generation_expression();
        let identity = features.identity();
        Ok(TableColumnStatus {
            metadata,
            name: col.name.unwrap_or_default(),
            data_type: resolved.data_type,
            nullable: col.nullable.unwrap_or(true),
            comment,
            default,
            generated_always_as,
            identity,
            is_partition,
            is_bucket: false,
            is_cluster: false,
        })
    }

    pub(super) fn table_info_to_table_status(
        &self,
        table_info: r#gen::TableInfo,
        catalog_name: &str,
        schema_name: &str,
        require_columns: bool,
    ) -> CatalogResult<TableStatus> {
        let r#gen::TableInfo {
            catalog_name: table_catalog_name,
            columns,
            comment,
            created_at,
            created_by,
            data_source_format,
            name,
            owner,
            properties,
            schema_name: table_schema_name,
            storage_location,
            table_id,
            table_type,
            updated_at,
            updated_by,
            view_definition,
            ..
        } = table_info;

        let name = name.unwrap_or_default();
        let catalog = table_catalog_name.unwrap_or(catalog_name.to_string());
        let schema = table_schema_name.unwrap_or(schema_name.to_string());
        let database = vec![catalog, schema];

        let raw_columns = columns.unwrap_or_default();
        // If all columns report partition_index == 0, treat the table as unpartitioned.
        // This happens on Microsoft Fabric OneLake's Unity Catalog endpoint.
        let ignore_partition_index =
            !raw_columns.is_empty() && raw_columns.iter().all(|col| col.partition_index == Some(0));
        let mut partition_entries: Vec<(i32, i64, usize, String)> = Vec::new();
        let converted_columns = raw_columns
            .into_iter()
            .enumerate()
            .map(|(col_idx, mut col)| {
                let partition_index = if ignore_partition_index {
                    None
                } else {
                    col.partition_index.filter(|&idx| idx >= 0)
                };
                if let Some(idx) = partition_index
                    && let Some(name) = col.name.as_deref().filter(|n| !n.is_empty())
                {
                    let pos_tie = col.position.map_or(i64::MAX, i64::from);
                    partition_entries.push((idx, pos_tie, col_idx, name.to_string()));
                }
                col.name = Some(col.name.unwrap_or_default());
                Self::column_info_to_status(col, partition_index.is_some())
            })
            .collect::<CatalogResult<Vec<_>>>();

        let is_view = is_view_type(table_type.as_deref());
        let format = data_source_format
            .map(|f| f.to_string().to_lowercase())
            .unwrap_or_else(|| "delta".to_string());

        let (columns, partition_by) = match converted_columns {
            Ok(columns) => {
                partition_entries.sort_by_key(|(partition_idx, pos_tie, col_idx, _)| {
                    (*partition_idx, *pos_tie, *col_idx)
                });
                let partition_by = partition_entries
                    .into_iter()
                    .map(|(_, _, _, name)| name)
                    .collect();
                (columns, partition_by)
            }
            // The schema of a Delta table is in its transaction log, and the table is
            // resolved with the schema of the log if the catalog columns are missing.
            // Clear `partition_by` alongside `columns` so status never references missing columns.
            Err(_) if (!is_view && format == "delta") || !require_columns => (vec![], vec![]),
            // The manager treats NotSupported from get_view as a catalog without views.
            // A known view must still block same-name table writes even if its type is unknown.
            Err(CatalogError::NotSupported(reason)) if is_view => {
                return Err(CatalogError::UnsupportedCapability(reason));
            }
            Err(e) => return Err(e),
        };

        let mut user_properties: HashMap<String, String> = properties
            .map(|p| p.0.into_iter().collect())
            .unwrap_or_default();
        let comment = comment
            .filter(|c| !c.is_empty())
            .or_else(|| get_property(&user_properties, "comment").filter(|c| !c.is_empty()));

        let mut catalog_metadata = Vec::new();
        if let Some(table_id) = table_id {
            catalog_metadata.push(("table_id".to_string(), table_id));
        }
        if let Some(table_type_val) = &table_type {
            catalog_metadata.push(("table_type".to_string(), table_type_val.to_string()));
        }
        if let Some(owner) = owner {
            catalog_metadata.push(("owner".to_string(), owner));
        }
        if let Some(created_at) = created_at {
            catalog_metadata.push(("created_at".to_string(), created_at.to_string()));
        }
        if let Some(created_by) = created_by {
            catalog_metadata.push(("created_by".to_string(), created_by));
        }
        if let Some(updated_at) = updated_at {
            catalog_metadata.push(("updated_at".to_string(), updated_at.to_string()));
        }
        if let Some(updated_by) = updated_by {
            catalog_metadata.push(("updated_by".to_string(), updated_by));
        }

        if is_view {
            let resolution_context = view::extract_creation_context(
                &self.name,
                &database,
                &mut user_properties,
                &columns,
                require_columns,
            )?;
            let definition = view_definition.unwrap_or_default();
            if require_columns && definition.trim().is_empty() {
                return Err(CatalogError::RemoteProtocol(format!(
                    "Unity Catalog view {name} has no SQL definition"
                )));
            }
            return Ok(TableStatus {
                catalog: Some(self.name.clone()),
                database,
                name,
                kind: TableKind::View {
                    resolution_context,
                    definition,
                    columns,
                    comment,
                    properties: user_properties.into_iter().collect(),
                },
                catalog_metadata,
            });
        }

        // Only `MANAGED` and `MANAGED_SHALLOW_CLONE` are managed tables; unknown and
        // non-managed table types are treated as external.
        let is_external = table_type.as_deref().is_none_or(|t| {
            !matches!(
                t,
                r#gen::TableType::Managed | r#gen::TableType::ManagedShallowClone
            )
        });

        let storage_location = storage_location.map(|loc| self.normalize_location(loc));

        Ok(TableStatus {
            catalog: Some(self.name.clone()),
            database,
            name,
            kind: TableKind::Table {
                columns,
                comment,
                constraints: vec![],
                location: storage_location,
                format,
                partition_by: identity_partition_fields(&partition_by),
                sort_by: vec![],
                bucket_by: None,
                properties: user_properties.into_iter().collect(),
                is_external,
            },
            catalog_metadata,
        })
    }

    async fn get_relation(
        &self,
        database: &Namespace,
        table: &str,
        kind: CatalogObject,
    ) -> CatalogResult<TableStatus> {
        let (catalog_name, schema_name) = self.get_catalog_and_schema_name(database)?;
        let resolution = self.next_credential_resolution();
        let info = self
            .get_relation_info(&catalog_name, &schema_name, table, kind)
            .await?;
        let mut status =
            self.table_info_to_table_status(info, &catalog_name, &schema_name, true)?;
        credentials::record_resolution(&mut status, resolution);
        Ok(status)
    }

    // IF NOT EXISTS can reuse a table, but a view still occupies the name.
    // Check the raw kind before allocating a managed staging location or
    // interpreting a create conflict as an idempotent success.
    async fn get_table_for_create(
        &self,
        catalog: &str,
        schema: &str,
        table: &str,
    ) -> CatalogResult<TableStatus> {
        let resolution = self.next_credential_resolution();
        let info = self
            .fetch_relation_info(catalog, schema, table, &CatalogObject::Table)
            .await?;
        if is_view_type(info.table_type.as_deref()) {
            return Err(CatalogError::AlreadyExists(
                CatalogObject::Table,
                quote_names_if_needed(&[catalog, schema, table]),
            ));
        }
        let mut status = self.table_info_to_table_status(info, catalog, schema, true)?;
        credentials::record_resolution(&mut status, resolution);
        Ok(status)
    }

    async fn get_relation_info(
        &self,
        catalog_name: &str,
        schema_name: &str,
        table: &str,
        kind: CatalogObject,
    ) -> CatalogResult<r#gen::TableInfo> {
        let info = self
            .fetch_relation_info(catalog_name, schema_name, table, &kind)
            .await?;
        if is_non_sql_view(info.table_type.as_deref()) {
            return Err(CatalogError::NotSupported(format!(
                "Unity Catalog object {} cannot be read or written as a table or SQL view",
                quote_names_if_needed(&[catalog_name, schema_name, table])
            )));
        }
        if !matches_relation(&info, &kind) {
            return Err(CatalogError::NotFound(
                kind,
                quote_names_if_needed(&[catalog_name, schema_name, table]),
            ));
        }
        Ok(info)
    }

    async fn fetch_relation_info(
        &self,
        catalog_name: &str,
        schema_name: &str,
        table: &str,
        kind: &CatalogObject,
    ) -> CatalogResult<r#gen::TableInfo> {
        let full_name = Self::full_name(&[catalog_name, schema_name, table]);

        let result = self
            .send_legacy_with_resends(|client| {
                let full_name = full_name.clone();
                async move { client.get_table(full_name, None, None, None).await }
            })
            .await?;

        match result {
            Ok(response) => Ok(response.inner),
            Err(e) if e.status() == Some(reqwest::StatusCode::NOT_FOUND) => {
                Err(CatalogError::NotFound(
                    kind.clone(),
                    quote_names_if_needed(&[catalog_name, schema_name, table]),
                ))
            }
            Err(e) => Err(request_error(
                e.status(),
                legacy_error_code(&e).as_deref(),
                format!("Failed to get {}: {e}", kind.to_string().to_lowercase()),
            )),
        }
    }

    async fn list_relations(
        &self,
        database: &Namespace,
        kind: CatalogObject,
    ) -> CatalogResult<Vec<TableStatus>> {
        let (catalog_name, schema_name) = self.get_catalog_and_schema_name(database)?;

        let resolution = self.next_credential_resolution();
        let mut output = vec![];
        let mut page_tokens = PageTokens::default();
        let mut page_token = None;
        loop {
            let response = self
                .send_legacy_with_resends(|client| {
                    let catalog_name = catalog_name.clone();
                    let schema_name = schema_name.clone();
                    let page_token = page_token.clone();
                    async move {
                        client
                            .list_tables(catalog_name, schema_name, None, page_token, None)
                            .await
                    }
                })
                .await?
                .map_err(|e| {
                    request_error(
                        e.status(),
                        legacy_error_code(&e).as_deref(),
                        format!("Failed to list tables: {e}"),
                    )
                })?
                .inner;
            for table_info in response.tables.unwrap_or_default() {
                if !matches_relation(&table_info, &kind) {
                    continue;
                }
                let mut status = self.table_info_to_table_status(
                    table_info,
                    &catalog_name,
                    &schema_name,
                    false,
                )?;
                credentials::record_resolution(&mut status, resolution);
                output.push(status);
            }
            page_token = page_tokens.next(response.next_page_token, "tables")?;
            if page_token.is_none() {
                return Ok(output);
            }
        }
    }

    async fn drop_relation(
        &self,
        database: &Namespace,
        table: &str,
        kind: CatalogObject,
        if_exists: bool,
    ) -> CatalogResult<()> {
        let (catalog_name, schema_name) = self.get_catalog_and_schema_name(database)?;
        // DELETE is shared by tables and views and has no type precondition.
        match self
            .fetch_relation_info(&catalog_name, &schema_name, table, &kind)
            .await
        {
            Ok(info)
                if matches_relation(&info, &kind)
                    && !is_non_sql_view(info.table_type.as_deref()) => {}
            Ok(_) if if_exists => return Ok(()),
            Ok(_) => {
                return Err(CatalogError::NotFound(
                    kind,
                    quote_names_if_needed(&[&catalog_name, &schema_name, table]),
                ));
            }
            Err(CatalogError::NotFound(_, _)) if if_exists => return Ok(()),
            Err(e) => return Err(e),
        }
        let full_name = Self::full_name(&[&catalog_name, &schema_name, table]);

        let result = self
            .send_legacy_with_auth_refresh(|client| {
                let full_name = full_name.clone();
                async move { client.delete_table(full_name).await }
            })
            .await?;

        match result {
            Ok(_) => Ok(()),
            Err(e) if e.status() == Some(reqwest::StatusCode::NOT_FOUND) => {
                if if_exists {
                    Ok(())
                } else {
                    Err(CatalogError::NotFound(
                        kind,
                        quote_names_if_needed(&[&catalog_name, &schema_name, table]),
                    ))
                }
            }
            Err(e) => {
                let message = format!("Failed to drop {kind}: {e}");
                let code = legacy_error_code(&e);
                if kind == CatalogObject::View {
                    Err(view::view_mutation_error(
                        e.status(),
                        code.as_deref(),
                        message,
                    ))
                } else {
                    Err(request_error(e.status(), code.as_deref(), message))
                }
            }
        }
    }

    fn resolve_table_status(
        &self,
        status: &TableStatus,
        request: ResolveLakehouseTableRequest,
    ) -> CatalogResult<LakehouseResolvedTable> {
        ensure_table_access(status)?;
        let mut resolved = resolve_lakehouse_table_status(
            self.get_name(),
            request.catalog_table,
            status,
            request.operation,
            &self.lakehouse_capabilities(),
        );
        if resolved.execution.commit != CommitAuthority::DeltaRatifiedCommit {
            // Use only the UC table ID, never a user property or the Iceberg UUID.
            resolved.initial_credentials = credentials::credentials_by_id(status);
        }
        Ok(resolved)
    }

    async fn resolve_lakehouse_table_with_prefetched(
        &self,
        database: &Namespace,
        table: &str,
        mut resolved: LakehouseResolvedTable,
        prefetched_table: Option<ProbedTable>,
    ) -> CatalogResult<LakehouseResolvedTable> {
        // A managed Delta table of Unity Catalog may be catalog-managed, which is decided
        // here once for the statement.
        if resolved.execution.commit == CommitAuthority::DeltaRatifiedCommit {
            let state = self
                .get_delta_catalog_state_with_probed(database, table, &resolved, prefetched_table)
                .await?;
            if state.catalog_managed == DeltaCatalogManaged::No {
                resolved.execution.commit = CommitAuthority::Filesystem;
                resolved.execution.pointer = MetadataPointerAuthority::StorageDiscovery;
                if let LakehouseAuthority::CatalogAuthoritative { lifecycle, .. } =
                    resolved.execution.authority
                {
                    resolved.execution.authority = LakehouseAuthority::CatalogRegistered {
                        lifecycle,
                        pointer: MetadataPointerAuthority::StorageDiscovery,
                        commit: CommitAuthority::Filesystem,
                    };
                }
            }
            resolved.execution.delta = Some(state);
            if self.options.vended_credentials {
                resolved.initial_credentials = TableStorageCredentialsUpdate::FetchOnDemand;
            }
        }
        Ok(resolved)
    }
}

#[async_trait::async_trait]
impl CatalogProvider for UnityCatalogProvider {
    fn get_name(&self) -> &str {
        &self.name
    }

    fn canonical_namespace(&self, database: &Namespace) -> Namespace {
        if database.tail.is_empty() {
            Namespace {
                head: Arc::from(self.options.default_catalog.as_str()),
                tail: vec![Arc::clone(&database.head)],
            }
        } else {
            database.clone()
        }
    }

    fn case_insensitive_identifiers(&self) -> bool {
        true
    }

    fn vended_credentials_enabled(&self) -> bool {
        self.options.vended_credentials
    }

    async fn create_database(
        &self,
        database: &Namespace,
        options: CreateDatabaseOptions,
    ) -> CatalogResult<DatabaseStatus> {
        let CreateDatabaseOptions {
            if_not_exists,
            comment,
            location,
            properties,
        } = options;

        let mut props: HashMap<String, String> = properties.into_iter().collect();
        if let Some(c) = &comment {
            props.insert("comment".to_string(), c.to_string());
        }
        if let Some(l) = location {
            props.insert("location".to_string(), l);
        }

        let (catalog_name, schema_name) = self.get_catalog_and_schema_name(database)?;

        let request = r#gen::CreateSchema {
            catalog_name: catalog_name.clone(),
            name: schema_name.clone(),
            comment,
            properties: if props.is_empty() {
                None
            } else {
                Some(Box::new(r#gen::SecurablePropertiesMap(
                    props.into_iter().collect(),
                )))
            },
            storage_root: None,
        };

        let result = self
            .send_legacy_with_auth_refresh(|client| {
                let request = request.clone();
                async move { client.create_schema(request).await }
            })
            .await?;

        match result {
            Ok(response) => {
                let schema_info = response.inner;
                Ok(self.schema_info_to_database_status(
                    schema_info,
                    &catalog_name,
                    Some(&schema_name),
                ))
            }
            Err(e) if is_already_exists_error(&e, "SCHEMA_ALREADY_EXISTS") => {
                if if_not_exists {
                    self.get_database(database).await
                } else {
                    Err(CatalogError::AlreadyExists(
                        CatalogObject::Schema,
                        quote_names_if_needed(&[&catalog_name, &schema_name]),
                    ))
                }
            }
            Err(e) => Err(request_error(
                e.status(),
                legacy_error_code(&e).as_deref(),
                format!("Failed to create schema: {e}"),
            )),
        }
    }

    async fn get_database(&self, database: &Namespace) -> CatalogResult<DatabaseStatus> {
        let (catalog_name, schema_name) = self.get_catalog_and_schema_name(database)?;
        let full_name = Self::full_name(&[&catalog_name, &schema_name]);

        let result = self
            .send_legacy_with_resends(|client| {
                let full_name = full_name.clone();
                async move { client.get_schema(full_name, None).await }
            })
            .await?;

        match result {
            Ok(response) => {
                let schema_info = response.inner;
                Ok(self.schema_info_to_database_status(
                    schema_info,
                    &catalog_name,
                    Some(&schema_name),
                ))
            }
            Err(e) if e.status() == Some(reqwest::StatusCode::NOT_FOUND) => {
                Err(CatalogError::NotFound(
                    CatalogObject::Schema,
                    quote_names_if_needed(&[&catalog_name, &schema_name]),
                ))
            }
            Err(e) => Err(request_error(
                e.status(),
                legacy_error_code(&e).as_deref(),
                format!("Failed to get schema: {e}"),
            )),
        }
    }

    async fn list_databases(
        &self,
        prefix: Option<&Namespace>,
    ) -> CatalogResult<Vec<DatabaseStatus>> {
        let catalog_name = match prefix {
            None => self.options.default_catalog.to_string(),
            Some(Namespace { head, tail }) if tail.is_empty() => head.to_string(),
            Some(x) => {
                return Err(CatalogError::InvalidArgument(format!(
                    "invalid prefix: {}",
                    quote_namespace_if_needed(x)
                )));
            }
        };
        let mut output = vec![];
        let mut page_tokens = PageTokens::default();
        let mut page_token = None;
        loop {
            let response = self
                .send_legacy_with_resends(|client| {
                    let catalog_name = catalog_name.clone();
                    let page_token = page_token.clone();
                    async move {
                        client
                            .list_schemas(catalog_name, None, page_token, None)
                            .await
                    }
                })
                .await?
                .map_err(|e| {
                    request_error(
                        e.status(),
                        legacy_error_code(&e).as_deref(),
                        format!("Failed to list schemas: {e}"),
                    )
                })?
                .inner;
            output.extend(
                response
                    .schemas
                    .unwrap_or_default()
                    .into_iter()
                    .map(|schema_info| {
                        self.schema_info_to_database_status(schema_info, &catalog_name, None)
                    }),
            );
            page_token = page_tokens.next(response.next_page_token, "schemas")?;
            if page_token.is_none() {
                return Ok(output);
            }
        }
    }

    async fn drop_database(
        &self,
        database: &Namespace,
        options: DropDatabaseOptions,
    ) -> CatalogResult<()> {
        let DropDatabaseOptions { if_exists, cascade } = options;

        let (catalog_name, schema_name) = self.get_catalog_and_schema_name(database)?;
        let full_name = Self::full_name(&[&catalog_name, &schema_name]);

        let result = self
            .send_legacy_with_auth_refresh(|client| {
                let full_name = full_name.clone();
                async move { client.delete_schema(full_name, Some(cascade)).await }
            })
            .await?;

        match result {
            Ok(_) => Ok(()),
            Err(e) if e.status() == Some(reqwest::StatusCode::NOT_FOUND) && if_exists => Ok(()),
            Err(e)
                if self.classify_schema_drop_errors
                    && e.status() == Some(reqwest::StatusCode::NOT_FOUND) =>
            {
                Err(CatalogError::NotFound(
                    CatalogObject::Schema,
                    quote_names_if_needed(&[&catalog_name, &schema_name]),
                ))
            }
            Err(e) if self.classify_schema_drop_errors && is_nonempty_schema_error(&e) => Err(
                CatalogError::Conflict(format!("Failed to drop non-empty schema: {e}")),
            ),
            Err(e) => Err(request_error(
                e.status(),
                legacy_error_code(&e).as_deref(),
                format!("Failed to drop schema: {e}"),
            )),
        }
    }

    async fn create_table(
        &self,
        database: &Namespace,
        table: &str,
        options: CreateTableOptions,
    ) -> CatalogResult<TableStatus> {
        self.create_table_metadata_requirement(&options)?;
        let CreateTableOptions {
            columns,
            comment,
            constraints: _,
            location,
            format,
            partition_by,
            sort_by: _,
            bucket_by: _,
            cluster_by: _,
            mode,
            properties,
            is_external,
            is_write_precondition,
        } = options;

        let (catalog_name, schema_name) = self.get_catalog_and_schema_name(database)?;

        // Avoid allocating an orphaned legacy staging location if the table already exists.
        if !is_external && mode.ignore_if_exists() {
            match self
                .get_table_for_create(&catalog_name, &schema_name, table)
                .await
            {
                Ok(status) => return Ok(status),
                Err(CatalogError::NotFound(_, _)) => {}
                Err(e) => return Err(e),
            }
        }

        let data_source_format = parse_data_source_format(&format)?;
        let is_delta = format.eq_ignore_ascii_case("delta");

        let effective_column_types: Vec<DataType> = columns
            .iter()
            .map(|col| {
                if is_delta {
                    normalize_unity_delta_column_type(&col.data_type, &col.metadata)
                } else {
                    col.data_type.clone()
                }
            })
            .collect();

        // The servers with the Delta REST API have the variant type, while the variant
        // type is a struct of its storage fields for the other servers.
        let has_variant = columns
            .iter()
            .zip(&effective_column_types)
            .any(|(col, effective_dt)| {
                contains_variant_type(
                    effective_dt,
                    col.metadata.iter().map(|(k, v)| (k.as_str(), v.as_str())),
                )
            });
        let variant_type = has_variant
            && matches!(
                self.resolve_delta_commit_api(&catalog_name, None).await?,
                ResolvedDeltaCommitApi::V1 { .. }
            );

        let unity_columns: Vec<r#gen::ColumnInfo> = columns
            .iter()
            .zip(&effective_column_types)
            .enumerate()
            .map(|(idx, (col, effective_dt))| {
                let col_metadata = enrich_unity_column_metadata(col);
                let unity_type = field_to_unity_column_type(
                    &col.name,
                    effective_dt,
                    col.nullable,
                    &col_metadata,
                    variant_type,
                )?;
                let partition_index = partition_by
                    .iter()
                    .position(|p| p.column.trim().eq_ignore_ascii_case(col.name.trim()))
                    .map(|i| {
                        i32::try_from(i).map_err(|_| {
                            CatalogError::InvalidArgument(format!(
                                "Unity Catalog partition index {i} exceeds i32::MAX"
                            ))
                        })
                    })
                    .transpose()?;
                column_info(
                    col.name.clone(),
                    col.comment.clone(),
                    col.nullable,
                    idx,
                    partition_index,
                    unity_type,
                )
            })
            .collect::<CatalogResult<Vec<_>>>()?;

        let mut props: HashMap<String, String> = properties.into_iter().collect();

        let table_type = if is_external {
            r#gen::TableType::External
        } else {
            r#gen::TableType::Managed
        };
        let storage_location = if is_external {
            location.ok_or_else(|| {
                CatalogError::External(
                    "Storage location is required for external Unity Catalog tables".to_string(),
                )
            })?
        } else if is_write_precondition {
            // CTAS/data-write preconditions run before the writer, so they must use
            // the staging location already returned by plan_lakehouse_create.
            location.ok_or_else(|| {
                CatalogError::External(
                    "Unity Catalog managed table write precondition is missing a planned staging \
                     location"
                        .to_string(),
                )
            })?
        } else {
            // The SQL planner supplies generated default locations for managed tables. Unity
            // managed table creation must use a staging location allocated by the catalog.
            match self
                .create_managed_staging_table(&catalog_name, &schema_name, table)
                .await
            {
                Ok((table_id, location)) => {
                    props.insert(DELTA_UNITY_TABLE_ID_KEY.to_string(), table_id);
                    location
                }
                Err(CatalogError::AlreadyExists(_, _)) if mode.ignore_if_exists() => {
                    return self
                        .get_table_for_create(&catalog_name, &schema_name, table)
                        .await;
                }
                Err(e) => return Err(e),
            }
        };

        let request = r#gen::CreateTable {
            name: table.to_string(),
            catalog_name: catalog_name.clone(),
            schema_name: schema_name.clone(),
            table_type: Box::new(table_type),
            data_source_format: Some(Box::new(data_source_format)),
            columns: unity_columns,
            storage_location: Some(storage_location),
            comment,
            properties: if props.is_empty() {
                None
            } else {
                Some(Box::new(r#gen::SecurablePropertiesMap(
                    props.into_iter().collect(),
                )))
            },
            view_definition: None,
            view_dependencies: None,
        };

        let resolution = self.next_credential_resolution();
        let result = self
            .send_legacy_with_auth_refresh(|client| {
                let request = request.clone();
                async move { client.create_table(request).await }
            })
            .await?;

        match result {
            Ok(response) => {
                let mut status = self.table_info_to_table_status(
                    response.inner,
                    &catalog_name,
                    &schema_name,
                    true,
                )?;
                credentials::record_resolution(&mut status, resolution);
                Ok(status)
            }
            Err(e) if is_already_exists_error(&e, "TABLE_ALREADY_EXISTS") => {
                if mode.ignore_if_exists() {
                    self.get_table_for_create(&catalog_name, &schema_name, table)
                        .await
                } else {
                    Err(CatalogError::AlreadyExists(
                        CatalogObject::Table,
                        quote_names_if_needed(&[&catalog_name, &schema_name, table]),
                    ))
                }
            }
            Err(e) => Err(request_error(
                e.status(),
                legacy_error_code(&e).as_deref(),
                format!("Failed to create table: {e}"),
            )),
        }
    }

    async fn create_table_with_credentials(
        &self,
        database: &Namespace,
        table: &str,
        options: CreateTableOptions,
    ) -> CatalogResult<(TableStatus, TableStorageCredentialsUpdate)> {
        // CTAS registers the table before the writer runs. Only the registration
        // response identifies the table that the writer will access.
        let writing = options.is_write_precondition;
        let status = self.create_table(database, table, options).await?;
        let update = if writing {
            credentials::credentials_by_id(&status)
        } else {
            TableStorageCredentialsUpdate::NotLoaded
        };
        Ok((status, update))
    }

    async fn register_staged_delta_table(
        &self,
        database: &Namespace,
        table: &str,
        request: RegisterStagedDeltaTableRequest,
    ) -> CatalogResult<TableStatus> {
        self.register_staged_delta_table_impl(database, table, request)
            .await
    }

    async fn prepare_delta_in_place_replace(
        &self,
        database: &Namespace,
        table: &str,
        request: DeltaInPlaceReplaceRequest,
    ) -> CatalogResult<Option<DeltaInPlaceReplacePlan>> {
        self.prepare_delta_in_place_replace_impl(database, table, request)
            .await
    }

    async fn get_table(&self, database: &Namespace, table: &str) -> CatalogResult<TableStatus> {
        self.get_relation(database, table, CatalogObject::Table)
            .await
    }

    async fn list_tables(&self, database: &Namespace) -> CatalogResult<Vec<TableStatus>> {
        self.list_relations(database, CatalogObject::Table).await
    }

    async fn drop_table(
        &self,
        database: &Namespace,
        table: &str,
        options: DropTableOptions,
    ) -> CatalogResult<()> {
        if options.purge {
            return Err(CatalogError::NotSupported(
                "Open source Unity Catalog does not support PURGE option".to_string(),
            ));
        }
        self.drop_relation(database, table, CatalogObject::Table, options.if_exists)
            .await
    }

    fn validate_alter_table(
        &self,
        format: Option<&str>,
        options: &AlterTableOptions,
    ) -> CatalogResult<()> {
        if matches!(options, AlterTableOptions::SetLocation { .. }) {
            return Err(CatalogError::NotSupported(
                "Unity Catalog does not support ALTER TABLE SET LOCATION".to_string(),
            ));
        }
        if !format.is_some_and(|format| format.eq_ignore_ascii_case("delta")) {
            return Err(CatalogError::NotSupported(
                "Unity Catalog does not support ALTER TABLE metadata updates for non-Delta tables"
                    .to_string(),
            ));
        }
        Ok(())
    }

    async fn rename_table(
        &self,
        database: &Namespace,
        table: &str,
        destination_database: &Namespace,
        destination_table: &str,
    ) -> CatalogResult<()> {
        self.rename_delta_table_impl(database, table, destination_database, destination_table)
            .await
    }

    async fn alter_table(
        &self,
        _database: &Namespace,
        _table: &str,
        options: AlterTableOptions,
    ) -> CatalogResult<()> {
        // Delta updates are handled by the dedicated commit and synchronization hooks.
        self.validate_alter_table(None, &options)
    }

    fn lakehouse_capabilities(&self) -> Vec<LakehouseCapability> {
        vec![
            LakehouseCapability::CredentialVending,
            LakehouseCapability::CatalogCommit,
            LakehouseCapability::DeltaRatifiedCommits,
        ]
    }

    async fn get_lakehouse_table(
        &self,
        database: &Namespace,
        table: &str,
        request: ResolveLakehouseTableRequest,
    ) -> CatalogResult<(TableStatus, LakehouseResolvedTable)> {
        if let Ok((catalog_name, schema_name)) = self.get_catalog_and_schema_name(database)
            && self.is_delta_v1_latched(&catalog_name)
        {
            let mut get_fut = std::pin::pin!(self.get_table(database, table));
            let mut load_fut = std::pin::pin!(self.send_delta_with_resends(|client| {
                let catalog_name = catalog_name.clone();
                let schema_name = schema_name.clone();
                let table = table.to_string();
                async move { client.load_table(catalog_name, schema_name, table).await }
            }));
            let mut prefetched_res = None;
            let status = loop {
                tokio::select! {
                    res = &mut get_fut => break res?,
                    res = &mut load_fut, if prefetched_res.is_none() => {
                        prefetched_res = Some(res);
                    }
                }
            };
            let preview = self.resolve_table_status(&status, request)?;
            if preview.execution.commit != CommitAuthority::DeltaRatifiedCommit {
                // Drop `load_fut` immediately without awaiting it for non-Delta or external tables.
                return Ok((status, preview));
            }
            let load_res = match prefetched_res {
                Some(res) => res,
                None => load_fut.await,
            };
            // A failed credential refresh is terminal for this lookup. Treating it
            // as a cache miss would send another request with the same credentials.
            let prefetched = Some(match load_res? {
                Ok(response) => ProbedTable::Response(Box::new(response.inner)),
                Err(err) => ProbedTable::Error(Box::new(err)),
            });
            let resolved = self
                .resolve_lakehouse_table_with_prefetched(database, table, preview, prefetched)
                .await?;
            return Ok((status, resolved));
        }

        let status = self.get_table(database, table).await?;
        let resolved = self
            .resolve_lakehouse_table(database, table, &status, request)
            .await?;
        Ok((status, resolved))
    }

    async fn resolve_lakehouse_table(
        &self,
        database: &Namespace,
        table: &str,
        status: &TableStatus,
        request: ResolveLakehouseTableRequest,
    ) -> CatalogResult<LakehouseResolvedTable> {
        let resolved = self.resolve_table_status(status, request)?;
        self.resolve_lakehouse_table_with_prefetched(database, table, resolved, None)
            .await
    }

    async fn get_table_storage_credentials(
        &self,
        database: &Namespace,
        table: &str,
        request: TableStorageCredentialsRequest,
    ) -> CatalogResult<Option<TableStorageCredentials>> {
        if !self.options.vended_credentials {
            return Ok(None);
        }
        self.get_table_storage_credentials_impl(database, table, request)
            .await
    }

    fn create_table_metadata_requirement(
        &self,
        options: &CreateTableOptions,
    ) -> CatalogResult<CreateTableMetadataRequirement> {
        if options.mode.is_replace() && !options.format.eq_ignore_ascii_case("delta") {
            return Err(CatalogError::NotSupported(
                "Unity Catalog supports REPLACE for Delta tables only".to_string(),
            ));
        }

        if !options.sort_by.is_empty() {
            return Err(CatalogError::NotSupported(
                "Open source Unity Catalog does not support SORT BY option".to_string(),
            ));
        }

        if options.bucket_by.is_some() {
            return Err(CatalogError::NotSupported(
                "Open source Unity Catalog does not support BUCKET BY option".to_string(),
            ));
        }

        if !options.constraints.is_empty() {
            return Err(CatalogError::NotSupported(
                "Open source Unity Catalog does not support CONSTRAINT option".to_string(),
            ));
        }

        if options
            .partition_by
            .iter()
            .any(|f| f.transform.is_some() && f.transform != Some(PartitionTransform::Identity))
        {
            return Err(CatalogError::NotSupported(
                "partition transforms are not supported by Unity catalog".to_string(),
            ));
        }

        if options.format.eq_ignore_ascii_case("iceberg") {
            return Err(CatalogError::NotSupported(
                "Native Iceberg table DDL requires an Iceberg REST catalog; the Unity Catalog table API does not support it".to_string(),
            ));
        }
        if options.is_external
            && !options.is_write_precondition
            && options.format.eq_ignore_ascii_case("delta")
        {
            Ok(CreateTableMetadataRequirement::LakeSource {
                mode: LakeSourceCreateMetadataMode::PathManaged,
            })
        } else {
            Ok(CreateTableMetadataRequirement::None)
        }
    }

    async fn plan_lakehouse_create(
        &self,
        database: &Namespace,
        table: &str,
        request: LakehouseCreateRequest,
    ) -> CatalogResult<LakehouseCreatePlan> {
        self.plan_lakehouse_create_impl(database, table, request)
            .await
    }

    async fn commit_delta_table(
        &self,
        database: &Namespace,
        table: &str,
        commit: DeltaCatalogCommit,
    ) -> CatalogResult<DeltaCommitOutcome> {
        self.commit_delta_table_impl(database, table, commit).await
    }

    async fn get_delta_ratified_commits(
        &self,
        database: &Namespace,
        table: &str,
        request: DeltaRatifiedCommitRequest,
    ) -> CatalogResult<DeltaRatifiedCommitResponse> {
        self.get_delta_ratified_commits_impl(database, table, request)
            .await
    }

    async fn sync_delta_table_metadata(
        &self,
        database: &Namespace,
        table: &str,
        sync: DeltaCatalogMetadataSync,
    ) -> CatalogResult<bool> {
        self.sync_delta_table_metadata_impl(database, table, sync)
            .await
    }

    async fn create_view(
        &self,
        database: &Namespace,
        view: &str,
        options: CreateViewOptions,
    ) -> CatalogResult<TableStatus> {
        self.create_view_impl(database, view, options).await
    }

    async fn get_view(&self, database: &Namespace, view: &str) -> CatalogResult<TableStatus> {
        self.get_relation(database, view, CatalogObject::View).await
    }

    async fn list_views(&self, database: &Namespace) -> CatalogResult<Vec<TableStatus>> {
        self.list_relations(database, CatalogObject::View).await
    }

    async fn rename_view(
        &self,
        database: &Namespace,
        view: &str,
        destination_database: &Namespace,
        destination_view: &str,
    ) -> CatalogResult<()> {
        self.rename_view_impl(database, view, destination_database, destination_view)
            .await
    }

    async fn drop_view(
        &self,
        database: &Namespace,
        view: &str,
        options: DropViewOptions,
    ) -> CatalogResult<()> {
        self.drop_relation(database, view, CatalogObject::View, options.if_exists)
            .await
    }
}

fn column_info(
    name: String,
    comment: Option<String>,
    nullable: bool,
    index: usize,
    partition_index: Option<i32>,
    ty: crate::data_type::UnityColumnType,
) -> CatalogResult<r#gen::ColumnInfo> {
    let position = i32::try_from(index).map_err(|_| {
        CatalogError::InvalidArgument(format!(
            "Unity Catalog column position {index} exceeds i32::MAX"
        ))
    })?;
    Ok(r#gen::ColumnInfo {
        comment,
        name: Some(name),
        nullable: Some(nullable),
        partition_index,
        position: Some(position),
        type_interval_type: ty.type_interval_type,
        type_json: Some(ty.type_json),
        type_name: Some(Box::new(ty.type_name)),
        type_precision: ty.type_precision,
        type_scale: ty.type_scale,
        type_text: Some(ty.type_text),
    })
}

/// Enriches top-level column metadata with `comment`, `CURRENT_DEFAULT`,
/// `delta.generationExpression`, and `delta.identity.*` from [`CreateTableColumnOptions`]
/// so Unity Catalog `ColumnInfo.type_json` preserves full column features.
fn enrich_unity_column_metadata(col: &CreateTableColumnOptions) -> Vec<(String, String)> {
    let mut col_metadata = col.metadata.clone();
    if let Some(comment) = &col.comment {
        col_metadata
            .entry("comment".to_string())
            .or_insert_with(|| comment.clone());
    }
    if let Some(default) = &col.default {
        col_metadata
            .entry(ColumnFeatureKey::CurrentDefault.as_str().to_string())
            .or_insert_with(|| default.clone());
    }
    if let Some(gen_expr) = &col.generated_always_as {
        col_metadata
            .entry(ColumnFeatureKey::GenerationExpression.as_str().to_string())
            .or_insert_with(|| gen_expr.clone());
    }
    if let Some(identity) = &col.identity {
        let mut spark_json: serde_json::Map<String, serde_json::Value> = col_metadata
            .get(SPARK_METADATA_JSON_KEY)
            .and_then(|raw| serde_json::from_str(raw).ok())
            .unwrap_or_default();
        spark_json
            .entry(ColumnFeatureKey::IdentityStart.as_str().to_string())
            .or_insert_with(|| serde_json::Value::Number(identity.start.into()));
        spark_json
            .entry(ColumnFeatureKey::IdentityStep.as_str().to_string())
            .or_insert_with(|| serde_json::Value::Number(identity.step.into()));
        spark_json
            .entry(
                ColumnFeatureKey::IdentityAllowExplicitInsert
                    .as_str()
                    .to_string(),
            )
            .or_insert_with(|| serde_json::Value::Bool(identity.allow_explicit_insert));
        if let Some(hwm) = identity.high_water_mark {
            spark_json
                .entry(ColumnFeatureKey::IdentityHighWaterMark.as_str().to_string())
                .or_insert_with(|| serde_json::Value::Number(hwm.into()));
        }
        col_metadata.insert(
            SPARK_METADATA_JSON_KEY.to_string(),
            serde_json::Value::Object(spark_json).to_string(),
        );
    }
    col_metadata.into_iter().collect()
}

/// Returns the error of a request that the server refuses or fails, by the status of the
/// response. The message has the answer of the server. A status that means something else
/// for a request (e.g. a conflict, or an object that is not found) is handled by the
/// request.
pub(super) fn request_error(
    status: Option<reqwest::StatusCode>,
    error_type: Option<&str>,
    message: String,
) -> CatalogError {
    match status {
        Some(reqwest::StatusCode::BAD_REQUEST) => {
            CatalogError::InvalidArgument(crate::config::bad_request_message(error_type, message))
        }
        Some(reqwest::StatusCode::UNAUTHORIZED) => CatalogError::Unauthorized(message),
        Some(reqwest::StatusCode::FORBIDDEN) => CatalogError::Forbidden(message),
        Some(reqwest::StatusCode::NOT_IMPLEMENTED) => CatalogError::NotSupported(message),
        _ => CatalogError::External(message),
    }
}

/// Only a confirmed non-empty schema can trigger a provider's cascade fallback.
/// In particular, an unrelated conflict must not authorize a recursive delete.
fn is_nonempty_schema_error<E>(error: &ApiError<E>) -> bool {
    use reqwest::StatusCode;

    if !matches!(
        error.status(),
        Some(StatusCode::BAD_REQUEST | StatusCode::CONFLICT | StatusCode::PRECONDITION_FAILED)
    ) {
        return false;
    }
    legacy_error_code(error).is_some_and(|code| {
        code.eq_ignore_ascii_case("SCHEMA_NOT_EMPTY")
            || code.eq_ignore_ascii_case("SchemaNotEmpty")
            || code.eq_ignore_ascii_case("DirectoryNotEmpty")
            || (code.eq_ignore_ascii_case("FAILED_PRECONDITION")
                && error.message() == Some("Cannot delete schema with tables"))
    })
}

/// Whether the error of creating an object says that the object exists.
/// Some servers report it as a conflict with `ALREADY_EXISTS` or an object-specific
/// error code (such as `SCHEMA_ALREADY_EXISTS` or `TABLE_ALREADY_EXISTS`), while others
/// report the object-specific error code as a bad request. Other 409 conflicts are not
/// treated as already-exists.
pub(super) fn is_already_exists_error<E>(error: &ApiError<E>, error_code: &str) -> bool {
    let allow_generic_code = match error.status() {
        Some(reqwest::StatusCode::CONFLICT) => true,
        Some(reqwest::StatusCode::BAD_REQUEST) => false,
        _ => return false,
    };
    legacy_error_code(error).as_deref().is_some_and(|code| {
        code.eq_ignore_ascii_case(error_code)
            || (allow_generic_code && code.eq_ignore_ascii_case("ALREADY_EXISTS"))
    })
}

/// Returns the error code in the error response of the legacy Unity Catalog API.
///
/// Prefers the structured `error_type` extracted by [`sail_catalog::openapi`] and falls
/// back to the top-level `"error_code"` field in the scrubbed response body when present.
pub(super) fn legacy_error_code<E>(error: &ApiError<E>) -> Option<String> {
    if let Some(error_type) = error.error_type() {
        return Some(error_type.to_string());
    }
    let body = serde_json::from_str::<serde_json::Value>(error.body()?).ok()?;
    body.get("error_code")
        .and_then(serde_json::Value::as_str)
        .map(str::trim)
        .filter(|code| !code.is_empty())
        .map(str::to_string)
}

fn matches_relation(info: &r#gen::TableInfo, kind: &CatalogObject) -> bool {
    is_view_type(info.table_type.as_deref()) == (*kind == CatalogObject::View)
}

fn is_view_type(ty: Option<&r#gen::TableType>) -> bool {
    matches!(ty, Some(r#gen::TableType::View)) || is_non_sql_view(ty)
}

// These are listed with views, but Sail cannot interpret or modify their definitions.
fn is_non_sql_view(ty: Option<&r#gen::TableType>) -> bool {
    matches!(
        ty,
        Some(r#gen::TableType::MaterializedView | r#gen::TableType::MetricView)
    )
}

/// Fails for the Unity Catalog objects that are not accessible as tables.
///
/// Views are not tables, and Databricks does not let external engines access
/// the data of materialized views, streaming tables, and foreign tables.
/// Such objects are still returned as catalog metadata.
pub(super) fn ensure_table_access(status: &TableStatus) -> CatalogResult<()> {
    let table_type = status
        .catalog_metadata_value("table_type")
        .or_else(|| matches!(status.kind, TableKind::View { .. }).then_some("VIEW"));
    if let Some(table_type) = table_type
        && (table_type.eq_ignore_ascii_case("VIEW")
            || table_type.eq_ignore_ascii_case("MATERIALIZED_VIEW")
            || table_type.eq_ignore_ascii_case("METRIC_VIEW")
            || table_type.eq_ignore_ascii_case("STREAMING_TABLE")
            || table_type.eq_ignore_ascii_case("FOREIGN"))
    {
        let mut names = status
            .database
            .iter()
            .map(String::as_str)
            .collect::<Vec<_>>();
        names.push(&status.name);
        return Err(CatalogError::NotSupported(format!(
            "Unity Catalog object {} of type {table_type} cannot be read or written as a table",
            quote_names_if_needed(&names),
        )));
    }
    Ok(())
}

fn parse_data_source_format(format: &str) -> CatalogResult<r#gen::DataSourceFormat> {
    match format.trim().to_ascii_uppercase().as_str() {
        "DELTA" => Ok(r#gen::DataSourceFormat::Delta),
        "CSV" => Ok(r#gen::DataSourceFormat::Csv),
        "JSON" => Ok(r#gen::DataSourceFormat::Json),
        "AVRO" => Ok(r#gen::DataSourceFormat::Avro),
        "PARQUET" => Ok(r#gen::DataSourceFormat::Parquet),
        "ORC" => Ok(r#gen::DataSourceFormat::Orc),
        "TEXT" => Ok(r#gen::DataSourceFormat::Text),
        "ICEBERG" => Ok(r#gen::DataSourceFormat::Iceberg),
        other => Err(CatalogError::InvalidArgument(format!(
            "Invalid data source format: {other}"
        ))),
    }
}
