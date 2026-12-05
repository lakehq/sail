// SPDX-License-Identifier: Apache-2.0

mod commit;
mod credentials;
mod delta_api;
mod staging;

#[cfg(test)]
mod tests;

use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use arrow::datatypes::{DataType, Field, Metadata};
use sail_catalog::credentials::CatalogCredentials;
use sail_catalog::error::{CatalogError, CatalogObject, CatalogResult};
use sail_catalog::lakehouse::{
    DeltaCommitOutcome, DeltaRatifiedCommitRequest, DeltaRatifiedCommitResponse,
    LakehouseCapability, LakehouseCreatePlan, LakehouseCreateRequest, LakehouseResolvedTable,
    ResolveLakehouseTableRequest, TableStorageCredentialsRequest, resolve_lakehouse_table_status,
};
use sail_catalog::provider::{
    AlterTableOptions, CatalogProvider, CreateDatabaseOptions, CreateTableMetadataRequirement,
    CreateTableOptions, CreateViewOptions, DropDatabaseOptions, DropTableOptions, DropViewOptions,
    LakeSourceCreateMetadataMode, Namespace, PartitionTransform, StageTableOptions,
};
use sail_catalog::utils::{get_property, quote_names_if_needed, quote_namespace_if_needed};
use sail_common_datafusion::catalog::delta::{
    DELTA_UNITY_TABLE_ID_KEY, DELTA_UNITY_TABLE_ID_LEGACY_KEY, DeltaCatalogCommit,
};
use sail_common_datafusion::catalog::{
    CatalogPartitionField, CommitAuthority, DatabaseStatus, TableColumnStatus, TableKind,
    TableReplacement, TableStatus, TableStorageCredentials,
};
use sail_common_datafusion::variant::{
    is_marked_variant_storage_type, with_variant_extension_if_marked_storage,
};
use tokio::sync::OnceCell;

use self::delta_api::DeltaCommitApi;
use crate::data_type::{
    data_type_to_unity_type_with_metadata, is_variant_type_with_metadata,
    unity_struct_field_type_json, unity_type_to_data_type,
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
    /// Optional fixed Delta commit API mode (used by Unity-compatible endpoints such as
    /// OneLake that only expose the legacy `/api/2.1/unity-catalog` surface).
    fixed_delta_commit_api: Option<DeltaCommitApi>,
    /// Per-catalog single-flight discovery cells for the Delta commit API.
    delta_commit_apis: Mutex<HashMap<String, Arc<OnceCell<DeltaCommitApi>>>>,
}

#[derive(Debug, Clone)]
pub struct UnityCatalogOptions {
    pub default_catalog: String,
    pub uri: String,
    pub credentials: Arc<dyn CatalogCredentials>,
    /// The value of the `User-Agent` header of the requests to the catalog,
    /// or `None` for [`crate::config::UNITY_USER_AGENT`].
    pub user_agent: Option<String>,
}

impl UnityCatalogProvider {
    pub fn new(name: String, options: UnityCatalogOptions) -> CatalogResult<Self> {
        let http_client = reqwest::Client::builder()
            .connect_timeout(CONNECT_TIMEOUT)
            .timeout(REQUEST_TIMEOUT)
            .build()
            .map_err(|e| CatalogError::External(format!("Failed to create HTTP client: {e}")))?;
        let user_agent =
            crate::config::user_agent_header_or_default(options.user_agent.as_deref())?;
        Ok(Self {
            name,
            options,
            http_client,
            user_agent,
            fixed_delta_commit_api: None,
            delta_commit_apis: Mutex::new(HashMap::new()),
        })
    }

    /// Configures this provider to use the legacy Unity Catalog Delta API without probing
    /// `/delta/v1/config`. Used by Unity-compatible endpoints (such as Microsoft Fabric
    /// OneLake) that do not implement the UC Delta REST API surface.
    pub fn with_legacy_delta_api(mut self) -> Self {
        self.fixed_delta_commit_api = Some(DeltaCommitApi::Preview);
        self
    }

    pub(super) async fn get_client(&self) -> CatalogResult<ApiClient> {
        Ok(ApiClient::new(
            self.options.uri.clone(),
            self.http_client.clone(),
            self.get_request_headers().await?,
        ))
    }

    pub(super) async fn get_delta_client(&self) -> CatalogResult<delta_gen::ApiClient> {
        Ok(delta_gen::ApiClient::new(
            self.options.uri.clone(),
            self.http_client.clone(),
            self.get_request_headers().await?,
        ))
    }

    async fn get_request_headers(&self) -> CatalogResult<reqwest::header::HeaderMap> {
        let mut headers = reqwest::header::HeaderMap::new();

        if let Some(token) = self.options.credentials.retrieve().await? {
            let mut header = reqwest::header::HeaderValue::from_str(&format!("Bearer {token}"))
                .map_err(|e| {
                    CatalogError::External(format!("Failed to create header value from token: {e}"))
                })?;
            header.set_sensitive(true);
            headers.insert(reqwest::header::AUTHORIZATION, header);
        }

        headers.insert(reqwest::header::USER_AGENT, self.user_agent.clone());

        Ok(headers)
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
            _ => Err(CatalogError::InvalidArgument(format!(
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

        DatabaseStatus {
            catalog: self.name.clone(),
            database,
            comment: schema_info.comment,
            location: get_property(&properties, "location"),
            properties: properties.into_iter().collect(),
        }
    }

    fn table_info_to_table_status(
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
            ..
        } = table_info;

        let name = name.unwrap_or_default();
        let catalog = table_catalog_name.unwrap_or(catalog_name.to_string());
        let schema = table_schema_name.unwrap_or(schema_name.to_string());
        let database = vec![catalog, schema];

        let mut partition_by: Vec<(i32, String)> = vec![];
        // If all partition indices are 0, treat the table as unpartitioned.
        // This happens in Microsoft OneLake's Unity Catalog endpoint, which reports
        // `partition_index: 0` on every column of an unpartitioned table. Keeping this
        // heuristic even for single-column tables is safe because both Spark
        // (`ALL_PARTITION_COLUMNS_NOT_ALLOWED`) and Delta
        // (`DELTA_CANNOT_USE_ALL_COLUMNS_FOR_PARTITION`) forbid partitioning a table by
        // all of its columns.
        let columns = columns.unwrap_or_default();
        let ignore_partition_index =
            !columns.is_empty() && columns.iter().all(|col| col.partition_index == Some(0));
        let columns = columns
            .into_iter()
            .map(|col| {
                let r#gen::ColumnInfo {
                    comment,
                    name,
                    nullable,
                    partition_index,
                    position: _,
                    type_interval_type,
                    type_json,
                    type_name,
                    type_precision,
                    type_scale,
                    type_text,
                } = col;
                let partition_index = if ignore_partition_index {
                    None
                } else {
                    partition_index
                };
                if let Some(index) = partition_index
                    && let Some(col_name) = &name
                {
                    partition_by.push((index, col_name.clone()));
                }
                let name = name.unwrap_or_default();
                let data_type = unity_type_to_data_type(
                    type_name.map(|type_name| *type_name),
                    type_json,
                    type_text,
                    type_precision,
                    type_scale,
                    type_interval_type,
                )?;
                let nullable = nullable.unwrap_or(true);
                let metadata = if is_marked_variant_storage_type(&data_type) {
                    with_variant_extension_if_marked_storage(Field::new(
                        &name,
                        data_type.clone(),
                        nullable,
                    ))
                    .metadata()
                    .iter()
                    .map(|(k, v)| (k.clone(), v.clone()))
                    .collect()
                } else {
                    Default::default()
                };
                Ok(TableColumnStatus {
                    metadata,
                    name,
                    data_type,
                    nullable,
                    comment,
                    default: None,
                    generated_always_as: None,
                    identity: None,
                    is_partition: partition_index.is_some(),
                    is_bucket: false,
                    is_cluster: false,
                })
            })
            // All the columns are visited for the partition columns.
            .collect::<Vec<_>>()
            .into_iter()
            .collect::<CatalogResult<Vec<_>>>();
        partition_by.sort_by_key(|(idx, _)| *idx);
        let partition_by: Vec<CatalogPartitionField> = partition_by
            .into_iter()
            .map(|(_, column)| CatalogPartitionField {
                column,
                transform: None,
            })
            .collect();

        let format = data_source_format
            .map(|f| f.to_string().to_lowercase())
            .unwrap_or_else(|| "delta".to_string());

        let columns = match columns {
            Ok(columns) => columns,
            // The schema of a Delta table is in its transaction log, and the table is
            // resolved with the schema of the log if the catalog columns are missing.
            // So the columns that cannot be converted do not fail the table.
            // They do not fail the table list either, which does not need the columns.
            Err(_) if format == "delta" || !require_columns => vec![],
            Err(e) => return Err(e),
        };

        let mut properties: HashMap<String, String> = properties
            .map(|p| p.0.into_iter().collect())
            .unwrap_or_default();

        let comment = comment.or(get_property(&properties, "comment"));

        if let Some(created_at) = created_at {
            properties.insert("created_at".to_string(), created_at.to_string());
        }
        if let Some(created_by) = created_by {
            properties.insert("created_by".to_string(), created_by);
        }
        if let Some(owner) = owner {
            properties.insert("owner".to_string(), owner);
        }
        if let Some(table_id) = table_id {
            properties.insert(
                DELTA_UNITY_TABLE_ID_LEGACY_KEY.to_string(),
                table_id.clone(),
            );
            properties.insert(DELTA_UNITY_TABLE_ID_KEY.to_string(), table_id);
        }
        if let Some(updated_at) = updated_at {
            properties.insert("updated_at".to_string(), updated_at.to_string());
        }
        if let Some(updated_by) = updated_by {
            properties.insert("updated_by".to_string(), updated_by);
        }
        // A table type unknown to the client is not handled as a managed table.
        let is_external = table_type.as_ref().is_none_or(|table_type| {
            matches!(
                &**table_type,
                r#gen::TableType::External
                    | r#gen::TableType::ExternalShallowClone
                    | r#gen::TableType::Unknown(_)
            )
        });
        if let Some(table_type) = table_type {
            properties.insert("table_type".to_string(), table_type.to_string());
        }

        let properties: Vec<_> = properties.into_iter().collect();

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
                partition_by,
                sort_by: vec![],
                bucket_by: None,
                properties,
                is_external,
            },
        })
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

        let client = self.get_client().await?;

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

        let result = client.create_schema(request).await;

        match result {
            Ok(response) => {
                let schema_info = response.inner;
                Ok(self.schema_info_to_database_status(
                    schema_info,
                    &catalog_name,
                    Some(&schema_name),
                ))
            }
            Err(e) if if_not_exists && is_already_exists_error(&e, "SCHEMA_ALREADY_EXISTS") => {
                self.get_database(database).await
            }
            Err(e) => Err(CatalogError::External(format!(
                "Failed to create schema: {e}"
            ))),
        }
    }

    async fn get_database(&self, database: &Namespace) -> CatalogResult<DatabaseStatus> {
        let client = self.get_client().await?;

        let (catalog_name, schema_name) = self.get_catalog_and_schema_name(database)?;
        let full_name = Self::full_name(&[&catalog_name, &schema_name]);

        let result = client.get_schema(full_name).await;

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
            Err(e) => Err(CatalogError::External(format!("Failed to get schema: {e}"))),
        }
    }

    async fn list_databases(
        &self,
        prefix: Option<&Namespace>,
    ) -> CatalogResult<Vec<DatabaseStatus>> {
        let client = self.get_client().await?;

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
            let response = client
                .list_schemas(catalog_name.clone(), None, page_token)
                .await
                .map_err(|e| CatalogError::External(format!("Failed to list schemas: {e}")))?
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

        let client = self.get_client().await?;

        let (catalog_name, schema_name) = self.get_catalog_and_schema_name(database)?;
        let full_name = Self::full_name(&[&catalog_name, &schema_name]);

        let result = client.delete_schema(full_name, Some(cascade)).await;

        match result {
            Ok(_) => Ok(()),
            Err(e) if e.status() == Some(reqwest::StatusCode::NOT_FOUND) && if_exists => Ok(()),
            Err(e) => Err(CatalogError::External(format!(
                "Failed to drop schema: {e}"
            ))),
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
            mode,
            properties,
            is_external,
            is_write_precondition,
            staged,
        } = options;

        let (catalog_name, schema_name) = self.get_catalog_and_schema_name(database)?;

        // Version 0 of a managed Delta table staged with the Delta REST API is written
        // before the table is registered with the same API. Send `POST /tables` directly
        // without a pre-emptive `GET /tables`: the Delta REST API atomically reports 409
        // if another writer created the table concurrently.
        if !is_external
            && let Some(staged) = staged.as_ref()
            && let Some(create_commit) = staged.created_metadata.as_ref()
        {
            return match self
                .create_staged_delta_table(
                    database,
                    table,
                    location,
                    comment,
                    columns,
                    staged.staging_table_id.as_deref(),
                    create_commit,
                )
                .await
            {
                Err(CatalogError::AlreadyExists(_, _)) if mode.ignore_if_exists() => {
                    self.get_table(database, table).await
                }
                result => result,
            };
        }

        let client = self.get_client().await?;

        // Avoid allocating an orphaned legacy staging location if the table already exists.
        if !is_external && mode.ignore_if_exists() {
            match self.get_table(database, table).await {
                Ok(status) => return Ok(status),
                Err(CatalogError::NotFound(_, _)) => {}
                Err(e) => return Err(e),
            }
        }

        let data_source_format = parse_data_source_format(&format)?;

        // The servers with the Delta REST API have the variant type, while the variant
        // type is a struct of its storage fields for the other servers.
        let variant_type = columns.iter().any(|col| {
            contains_variant_type(
                &col.data_type,
                col.metadata.iter().map(|(k, v)| (k.as_str(), v.as_str())),
            )
        }) && self
            .get_delta_commit_api(&catalog_name, &schema_name, table)
            .await?
            == DeltaCommitApi::V1;

        let unity_columns: Vec<r#gen::ColumnInfo> = columns
            .iter()
            .enumerate()
            .map(|(idx, col)| {
                let unity_type = data_type_to_unity_type_with_metadata(
                    &col.data_type,
                    col.metadata.iter().map(|(k, v)| (k.as_str(), v.as_str())),
                    variant_type,
                )?;
                let col_metadata: Metadata = col
                    .metadata
                    .iter()
                    .map(|(k, v)| (k.clone(), v.clone()))
                    .collect();
                let mut unwrapped_type = &col.data_type;
                while let DataType::Dictionary(_, value_type) = unwrapped_type {
                    unwrapped_type = value_type.as_ref();
                }
                let (type_precision, type_scale) = match unwrapped_type {
                    DataType::Decimal32(precision, scale)
                    | DataType::Decimal64(precision, scale)
                    | DataType::Decimal128(precision, scale)
                    | DataType::Decimal256(precision, scale) => {
                        (Some(i32::from(*precision)), Some(i32::from(*scale)))
                    }
                    _ => (None, None),
                };
                let type_interval_type = match unwrapped_type {
                    DataType::Interval(arrow::datatypes::IntervalUnit::YearMonth) => {
                        Some("YearMonth".to_string())
                    }
                    DataType::Interval(arrow::datatypes::IntervalUnit::DayTime)
                    | DataType::Duration(arrow::datatypes::TimeUnit::Microsecond) => {
                        Some("DayTime".to_string())
                    }
                    DataType::Interval(arrow::datatypes::IntervalUnit::MonthDayNano) => {
                        Some("MonthDayNano".to_string())
                    }
                    _ => None,
                };
                let partition_index = partition_by
                    .iter()
                    .position(|p| p.column.trim().eq_ignore_ascii_case(col.name.trim()))
                    .and_then(|i| i32::try_from(i).ok());
                Ok(r#gen::ColumnInfo {
                    comment: col.comment.clone(),
                    name: Some(col.name.clone()),
                    nullable: Some(col.nullable),
                    partition_index,
                    position: i32::try_from(idx).ok(),
                    type_interval_type,
                    type_json: Some(
                        unity_struct_field_type_json(
                            &col.name,
                            &col.data_type,
                            col.nullable,
                            &col_metadata,
                            variant_type,
                        )?
                        .to_string(),
                    ),
                    type_name: Some(Box::new(unity_type.type_name)),
                    type_precision,
                    type_scale,
                    type_text: Some(unity_type.type_text),
                })
            })
            .collect::<CatalogResult<Vec<_>>>()?;

        let mut props = HashMap::new();
        if let Some(c) = &comment {
            props.insert("comment".to_string(), c.to_string());
        }
        for (k, v) in properties {
            props.insert(k, v);
        }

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
                    "Unity Catalog managed table write precondition is missing a planned staging location"
                        .to_string(),
                )
            })?
        } else {
            // The SQL planner supplies generated default locations for managed tables. Unity
            // managed table creation must use a staging location allocated by the catalog.
            match self
                .create_managed_staging_location(&client, &catalog_name, &schema_name, table)
                .await
            {
                Ok(location) => location,
                Err(CatalogError::AlreadyExists(_, _)) if mode.ignore_if_exists() => {
                    return self.get_table(database, table).await;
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

        let result = client.create_table(request).await;

        match result {
            Ok(response) => {
                let table_info = response.inner;
                self.table_info_to_table_status(table_info, &catalog_name, &schema_name, true)
            }
            Err(e) if is_already_exists_error(&e, "TABLE_ALREADY_EXISTS") => {
                if mode.ignore_if_exists() {
                    self.get_table(database, table).await
                } else {
                    Err(CatalogError::AlreadyExists(
                        CatalogObject::Table,
                        quote_names_if_needed(&[&catalog_name, &schema_name, table]),
                    ))
                }
            }
            Err(e) => Err(request_error(
                e.status(),
                format!("Failed to create table: {e}"),
            )),
        }
    }

    async fn stage_table_replacement(
        &self,
        database: &Namespace,
        table: &str,
        options: StageTableOptions,
    ) -> CatalogResult<TableReplacement> {
        self.stage_table_replacement_impl(database, table, options)
            .await
    }

    async fn get_table(&self, database: &Namespace, table: &str) -> CatalogResult<TableStatus> {
        let client = self.get_client().await?;

        let (catalog_name, schema_name) = self.get_catalog_and_schema_name(database)?;
        let full_name = Self::full_name(&[&catalog_name, &schema_name, table]);

        let result = client.get_table(full_name, None, None).await;

        match result {
            Ok(response) => {
                let table_info = response.inner;
                self.table_info_to_table_status(table_info, &catalog_name, &schema_name, true)
            }
            Err(e) if e.status() == Some(reqwest::StatusCode::NOT_FOUND) => {
                Err(CatalogError::NotFound(
                    CatalogObject::Table,
                    quote_names_if_needed(&[&catalog_name, &schema_name, table]),
                ))
            }
            Err(e) => Err(CatalogError::External(format!("Failed to get table: {e}"))),
        }
    }

    async fn list_tables(&self, database: &Namespace) -> CatalogResult<Vec<TableStatus>> {
        let client = self.get_client().await?;

        let (catalog_name, schema_name) = self.get_catalog_and_schema_name(database)?;

        let mut output = vec![];
        let mut page_tokens = PageTokens::default();
        let mut page_token = None;
        loop {
            let response = client
                .list_tables(catalog_name.clone(), schema_name.clone(), None, page_token)
                .await
                .map_err(|e| CatalogError::External(format!("Failed to list tables: {e}")))?
                .inner;
            for table_info in response.tables.unwrap_or_default() {
                output.push(self.table_info_to_table_status(
                    table_info,
                    &catalog_name,
                    &schema_name,
                    false,
                )?);
            }
            page_token = page_tokens.next(response.next_page_token, "tables")?;
            if page_token.is_none() {
                return Ok(output);
            }
        }
    }

    async fn drop_table(
        &self,
        database: &Namespace,
        table: &str,
        options: DropTableOptions,
    ) -> CatalogResult<()> {
        let DropTableOptions { if_exists, purge } = options;

        if purge {
            return Err(CatalogError::NotSupported(
                "Open source Unity Catalog does not support PURGE option".to_string(),
            ));
        }

        let client = self.get_client().await?;

        let (catalog_name, schema_name) = self.get_catalog_and_schema_name(database)?;
        let full_name = Self::full_name(&[&catalog_name, &schema_name, table]);

        match client.delete_table(full_name).await {
            Ok(_) => Ok(()),
            Err(e) if e.status() == Some(reqwest::StatusCode::NOT_FOUND) && if_exists => Ok(()),
            Err(e) => Err(CatalogError::External(format!("Failed to drop table: {e}"))),
        }
    }

    async fn alter_table(
        &self,
        _database: &Namespace,
        _table: &str,
        _options: AlterTableOptions,
    ) -> CatalogResult<()> {
        // External Delta tables use their transaction log as metadata authority.
        // The Unity table API has no schema/property update endpoint. Managed Delta
        // updates arrive through commit_delta_table instead.
        Ok(())
    }

    fn lakehouse_capabilities(&self) -> Vec<LakehouseCapability> {
        vec![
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
        ensure_table_access(status)?;
        let mut resolved = resolve_lakehouse_table_status(
            self.get_name(),
            request.catalog_table,
            status,
            request.operation,
            &self.lakehouse_capabilities(),
        );
        // A managed Delta table of Unity Catalog may be catalog-managed, which is decided
        // here once for the statement.
        if resolved.execution.commit == CommitAuthority::DeltaRatifiedCommit {
            let state = self
                .get_delta_catalog_state(database, table, &resolved)
                .await?;
            resolved.execution.delta = Some(state);
        }
        Ok(resolved)
    }

    async fn get_table_storage_credentials(
        &self,
        database: &Namespace,
        table: &str,
        request: TableStorageCredentialsRequest,
    ) -> CatalogResult<Option<TableStorageCredentials>> {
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

    async fn create_view(
        &self,
        _database: &Namespace,
        _view: &str,
        _options: CreateViewOptions,
    ) -> CatalogResult<TableStatus> {
        Err(CatalogError::NotSupported(
            "Open source Unity Catalog does not support creating views".to_string(),
        ))
    }

    async fn get_view(&self, _database: &Namespace, _view: &str) -> CatalogResult<TableStatus> {
        Err(CatalogError::NotSupported(
            "Open source Unity Catalog does not support getting views".to_string(),
        ))
    }

    async fn list_views(&self, _database: &Namespace) -> CatalogResult<Vec<TableStatus>> {
        Err(CatalogError::NotSupported(
            "Open source Unity Catalog does not support listing views".to_string(),
        ))
    }

    async fn drop_view(
        &self,
        _database: &Namespace,
        _view: &str,
        _options: DropViewOptions,
    ) -> CatalogResult<()> {
        Err(CatalogError::NotSupported(
            "Open source Unity Catalog does not support dropping views".to_string(),
        ))
    }
}

/// Returns the error of a request that the server refuses or fails, by the status of the
/// response. The message has the answer of the server. A status that means something else
/// for a request (e.g. a conflict, or an object that is not found) is handled by the
/// request.
pub(super) fn request_error(status: Option<reqwest::StatusCode>, message: String) -> CatalogError {
    match status {
        Some(reqwest::StatusCode::BAD_REQUEST) => {
            CatalogError::InvalidArgument(crate::config::bad_request_message(message))
        }
        Some(reqwest::StatusCode::UNAUTHORIZED) => CatalogError::Unauthorized(message),
        Some(reqwest::StatusCode::FORBIDDEN) => CatalogError::Forbidden(message),
        Some(reqwest::StatusCode::NOT_IMPLEMENTED) => CatalogError::NotSupported(message),
        _ => CatalogError::External(message),
    }
}

/// Whether the error of creating an object says that the object exists.
/// Some servers report it as a bad request with an error code for the kind of object,
/// such as `SCHEMA_ALREADY_EXISTS`, instead of a conflict.
pub(super) fn is_already_exists_error<E>(error: &r#gen::ApiError<E>, error_code: &str) -> bool {
    match error.status() {
        Some(reqwest::StatusCode::CONFLICT) => true,
        Some(reqwest::StatusCode::BAD_REQUEST) => {
            legacy_error_code(error).as_deref() == Some(error_code)
        }
        _ => false,
    }
}

/// Returns the error code in the error response of the legacy API.
pub(super) fn legacy_error_code<E>(error: &r#gen::ApiError<E>) -> Option<String> {
    let body = serde_json::from_str::<serde_json::Value>(error.body()?).ok()?;
    body.get("error_code")?.as_str().map(str::to_string)
}

/// Whether the data type is the variant type or has the variant type nested in it.
fn contains_variant_type<'a>(
    data_type: &DataType,
    metadata: impl Iterator<Item = (&'a str, &'a str)>,
) -> bool {
    is_variant_type_with_metadata(data_type, metadata) || contains_variant_in_data_type(data_type)
}

fn contains_variant_in_field(field: &Field) -> bool {
    contains_variant_type(
        field.data_type(),
        field
            .metadata()
            .iter()
            .map(|(k, v)| (k.as_str(), v.as_str())),
    )
}

fn contains_variant_in_data_type(data_type: &DataType) -> bool {
    match data_type {
        DataType::List(field)
        | DataType::LargeList(field)
        | DataType::ListView(field)
        | DataType::LargeListView(field)
        | DataType::FixedSizeList(field, _)
        | DataType::Map(field, _) => contains_variant_in_field(field.as_ref()),
        DataType::Struct(fields) => fields
            .iter()
            .any(|field| contains_variant_in_field(field.as_ref())),
        DataType::Dictionary(_, value_type) => {
            contains_variant_type(value_type, std::iter::empty())
        }
        _ => false,
    }
}

/// Fails for the Unity Catalog objects that are not accessible as tables.
///
/// Views are not tables, and Databricks does not let external engines access
/// the data of materialized views, streaming tables, and foreign tables.
/// Such objects are still returned as catalog metadata.
pub(super) fn ensure_table_access(status: &TableStatus) -> CatalogResult<()> {
    let TableKind::Table { properties, .. } = &status.kind else {
        return Ok(());
    };
    let table_type = properties
        .iter()
        .find(|(key, _)| key == "table_type")
        .map(|(_, value)| value.as_str());
    match table_type {
        Some(
            table_type @ ("VIEW" | "MATERIALIZED_VIEW" | "METRIC_VIEW" | "STREAMING_TABLE"
            | "FOREIGN"),
        ) => {
            let mut names = status
                .database
                .iter()
                .map(String::as_str)
                .collect::<Vec<_>>();
            names.push(&status.name);
            Err(CatalogError::NotSupported(format!(
                "Unity Catalog object {} of type {table_type} cannot be read or written as a table",
                quote_names_if_needed(&names),
            )))
        }
        _ => Ok(()),
    }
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
