// SPDX-License-Identifier: Apache-2.0

#![expect(clippy::unwrap_used)]

mod commit;
mod delta_api;

use std::collections::HashMap;
use std::sync::Arc;

use arrow::datatypes::DataType;
use sail_catalog::credentials::{CatalogCredentials, EmptyCatalogCredentials};
use sail_catalog::error::{CatalogError, CatalogResult};
use sail_catalog::lakehouse::{
    DeltaRatifiedCommitRequest, DeltaRatifiedCommitResponse, ResolveLakehouseTableRequest,
};
use sail_catalog::provider::{
    CatalogProvider, CreateDatabaseOptions, DropDatabaseOptions, DropTableOptions, Namespace,
};
use sail_common_datafusion::catalog::delta::{
    DeltaCatalogCommit, DeltaCatalogManaged, DeltaCatalogState,
};
use sail_common_datafusion::catalog::{
    CatalogProviderId, CatalogTableIdentity, LakehouseAuthority, LakehouseExecutionContext,
    LakehouseFormat, LakehouseOperation, ScanAuthority, TableKind,
};
use secrecy::ExposeSecret;
use wiremock::matchers::{method, path, path_regex, query_param};
use wiremock::{Mock, MockServer, ResponseTemplate};

use super::{DEFAULT_URI, MAX_LIST_PAGES, PageTokens, UnityCatalogOptions, UnityCatalogProvider};
use crate::config::UnityCatalogConfig;
use crate::r#gen;

pub(super) fn options_from_config(
    default_catalog: impl Into<String>,
    config: UnityCatalogConfig,
) -> UnityCatalogOptions {
    let credentials = config
        .get_credential_provider()
        .map(|credentials| Arc::new(credentials) as Arc<dyn CatalogCredentials>)
        .unwrap_or_else(|| Arc::new(EmptyCatalogCredentials));
    UnityCatalogOptions {
        default_catalog: default_catalog.into(),
        uri: config.uri,
        credentials,
        user_agent: config.user_agent,
    }
}

pub(super) fn empty_options(default_catalog: impl Into<String>) -> UnityCatalogOptions {
    UnityCatalogOptions {
        default_catalog: default_catalog.into(),
        uri: DEFAULT_URI.to_string(),
        credentials: Arc::new(EmptyCatalogCredentials),
        user_agent: None,
    }
}

#[test]
fn test_config_with_token() {
    let mut options = HashMap::new();
    options.insert("databricks_token".to_string(), "test_token".to_string());
    options.insert(
        "databricks_host".to_string(),
        "https://test.databricks.com".to_string(),
    );

    let config = UnityCatalogConfig::new(None, &None, Some(options)).unwrap();
    assert!(config.bearer_token.is_some());
    assert_eq!(config.bearer_token.unwrap().expose_secret(), "test_token");
    assert_eq!(
        config.uri,
        "https://test.databricks.com/api/2.1/unity-catalog"
    );
}

#[test]
fn test_config_with_client_credentials() {
    let mut options = HashMap::new();
    options.insert(
        "databricks_host".to_string(),
        "https://test.databricks.com".to_string(),
    );
    options.insert(
        "databricks_client_id".to_string(),
        "test_client_id".to_string(),
    );
    options.insert(
        "databricks_client_secret".to_string(),
        "test_secret".to_string(),
    );
    options.insert(
        "databricks_authority_id".to_string(),
        "test_tenant".to_string(),
    );

    let config = UnityCatalogConfig::new(None, &None, Some(options)).unwrap();
    assert_eq!(
        config.uri,
        "https://test.databricks.com/api/2.1/unity-catalog"
    );
    assert_eq!(config.client_id, Some("test_client_id".to_string()));
    assert!(config.client_secret.is_some());
    assert_eq!(config.authority_id, Some("test_tenant".to_string()));
}

#[test]
fn test_config_boolean_options() {
    let test_cases = vec![
        ("true", true),
        ("false", false),
        ("1", true),
        ("0", false),
        ("yes", true),
        ("no", false),
    ];

    for (value, expected) in test_cases {
        let mut options = HashMap::new();
        options.insert("unity_allow_http_url".to_string(), value.to_string());
        options.insert("unity_use_azure_cli".to_string(), value.to_string());

        let config = UnityCatalogConfig::new(None, &None, Some(options)).unwrap();
        assert_eq!(config.allow_http_url, expected, "Failed for value: {value}");
        assert_eq!(config.use_azure_cli, expected, "Failed for value: {value}");
    }
}

#[test]
fn test_config_key_variations() {
    let test_cases = vec![
        ("databricks_host", "uri"),
        ("unity_workspace_url", "uri"),
        ("databricks_workspace_url", "uri"),
        ("databricks_token", "token"),
        ("token", "token"),
        ("unity_client_id", "client_id"),
        ("databricks_client_id", "client_id"),
        ("client_id", "client_id"),
    ];

    for (key, field) in test_cases {
        let mut options = HashMap::new();
        let test_value = format!("test_value_for_{key}");
        options.insert(key.to_string(), test_value.clone());

        let result = UnityCatalogConfig::new(None, &None, Some(options));
        assert!(result.is_ok(), "Failed to parse key: {key}");

        let config = result.unwrap();
        match field {
            "uri" => assert_eq!(config.uri, test_value),
            "token" => assert_eq!(config.bearer_token.unwrap().expose_secret(), &test_value),
            "client_id" => assert_eq!(config.client_id, Some(test_value)),
            _ => {}
        }
    }
}

#[test]
fn test_provider_with_options() {
    let mut options = HashMap::new();
    options.insert("databricks_token".to_string(), "test_token".to_string());
    options.insert(
        "databricks_host".to_string(),
        "https://test.databricks.com".to_string(),
    );

    let config = UnityCatalogConfig::new(None, &None, Some(options)).unwrap();
    assert!(config.bearer_token.is_some());

    let provider = UnityCatalogProvider::new(
        "test".to_string(),
        options_from_config("test_catalog", config),
    )
    .unwrap();

    assert_eq!(provider.name, "test");
    assert_eq!(provider.options.default_catalog, "test_catalog");
    assert_eq!(
        provider.options.uri,
        "https://test.databricks.com/api/2.1/unity-catalog"
    );
}

/// A request that cannot get its credentials fails with the error of the credentials.
#[tokio::test]
async fn test_credential_errors_keep_their_kind() {
    #[derive(Debug)]
    struct NoCredentials;

    #[async_trait::async_trait]
    impl CatalogCredentials for NoCredentials {
        async fn retrieve(&self) -> CatalogResult<Option<String>> {
            Err(CatalogError::InvalidArgument("no token".to_string()))
        }
    }

    let options = UnityCatalogOptions {
        credentials: Arc::new(NoCredentials),
        ..empty_options("main")
    };
    let provider = UnityCatalogProvider::new("test".to_string(), options).unwrap();
    let database = Namespace::try_from(vec!["default"]).unwrap();
    let errors = [
        provider.get_database(&database).await.unwrap_err(),
        provider.list_tables(&database).await.unwrap_err(),
        provider.get_table(&database, "events").await.unwrap_err(),
        provider
            .get_delta_ratified_commits(&database, "events", delta_ratified_commit_request(1, None))
            .await
            .unwrap_err(),
        provider
            .commit_delta_table(
                &database,
                "events",
                delta_commit_request(legacy_delta_commit(1)),
            )
            .await
            .unwrap_err(),
    ];
    for error in errors {
        assert!(
            matches!(&error, CatalogError::InvalidArgument(message) if message == "no token"),
            "{error:?}"
        );
    }
}

pub(super) fn mock_provider(server: &MockServer, default_catalog: &str) -> UnityCatalogProvider {
    let options = UnityCatalogOptions {
        uri: server.uri(),
        ..empty_options(default_catalog)
    };
    UnityCatalogProvider::new("test".to_string(), options).unwrap()
}

/// Returns the method and the percent-decoded path and query of each received request.
pub(super) async fn received_targets(server: &MockServer) -> Vec<String> {
    server
        .received_requests()
        .await
        .unwrap()
        .iter()
        .map(|request| {
            let url = &request.url;
            let target = match url.query() {
                Some(query) => format!("{}?{query}", url.path()),
                None => url.path().to_string(),
            };
            let target = percent_encoding::percent_decode_str(&target)
                .decode_utf8()
                .unwrap();
            format!("{} {target}", request.method)
        })
        .collect()
}

#[tokio::test]
async fn test_schema_requests_do_not_quote_names() {
    let server = MockServer::start().await;
    let schema = serde_json::json!({"catalog_name": "cat-x", "name": "a12b34cd-5678"});
    Mock::given(method("POST"))
        .and(path("/schemas"))
        .respond_with(ResponseTemplate::new(200).set_body_json(&schema))
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(path("/schemas"))
        .respond_with(
            ResponseTemplate::new(200).set_body_json(serde_json::json!({"schemas": [schema]})),
        )
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(path_regex("^/schemas/"))
        .respond_with(ResponseTemplate::new(200).set_body_json(&schema))
        .mount(&server)
        .await;
    Mock::given(method("DELETE"))
        .and(path_regex("^/schemas/"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({})))
        .mount(&server)
        .await;

    let provider = mock_provider(&server, "main");
    let catalog = Namespace::try_from(vec!["cat-x"]).unwrap();
    let database = Namespace::try_from(vec!["cat-x", "a12b34cd-5678"]).unwrap();
    provider
        .create_database(
            &database,
            CreateDatabaseOptions {
                comment: None,
                location: None,
                if_not_exists: false,
                properties: vec![],
            },
        )
        .await
        .unwrap();
    provider.get_database(&database).await.unwrap();
    provider.list_databases(Some(&catalog)).await.unwrap();
    provider
        .drop_database(
            &database,
            DropDatabaseOptions {
                if_exists: false,
                cascade: false,
            },
        )
        .await
        .unwrap();

    assert_eq!(
        received_targets(&server).await,
        vec![
            "POST /schemas",
            "GET /schemas/cat-x.a12b34cd-5678",
            "GET /schemas?catalog_name=cat-x",
            "DELETE /schemas/cat-x.a12b34cd-5678?force=false",
        ]
    );
    let requests = server.received_requests().await.unwrap();
    let body: serde_json::Value = requests[0].body_json().unwrap();
    assert_eq!(body["catalog_name"], "cat-x");
    assert_eq!(body["name"], "a12b34cd-5678");
}

#[tokio::test]
async fn test_table_requests_do_not_quote_names() {
    let server = MockServer::start().await;
    // OneLake catalog names contain a dot, which must not be quoted either.
    let table = serde_json::json!({
        "catalog_name": "lakehouse.Lakehouse",
        "schema_name": "a12b34cd-5678",
        "name": "dash-table",
        "columns": []
    });
    Mock::given(method("GET"))
        .and(path("/tables"))
        .respond_with(
            ResponseTemplate::new(200).set_body_json(serde_json::json!({"tables": [table]})),
        )
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(path_regex("^/tables/"))
        .respond_with(ResponseTemplate::new(200).set_body_json(&table))
        .mount(&server)
        .await;
    Mock::given(method("DELETE"))
        .and(path_regex("^/tables/"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({})))
        .mount(&server)
        .await;

    let provider = mock_provider(&server, "lakehouse.Lakehouse");
    let database = Namespace::try_from(vec!["a12b34cd-5678"]).unwrap();
    provider.get_table(&database, "dash-table").await.unwrap();
    provider.list_tables(&database).await.unwrap();
    provider
        .drop_table(
            &database,
            "dash-table",
            DropTableOptions {
                if_exists: false,
                purge: false,
            },
        )
        .await
        .unwrap();

    assert_eq!(
        received_targets(&server).await,
        vec![
            "GET /tables/lakehouse.Lakehouse.a12b34cd-5678.dash-table",
            "GET /tables?catalog_name=lakehouse.Lakehouse&schema_name=a12b34cd-5678",
            "DELETE /tables/lakehouse.Lakehouse.a12b34cd-5678.dash-table",
        ]
    );
}

#[tokio::test]
async fn test_not_found_errors_quote_names_for_display() {
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .respond_with(ResponseTemplate::new(404).set_body_json(serde_json::json!({
            "error_code": "NOT_FOUND",
            "message": "not found"
        })))
        .mount(&server)
        .await;

    let provider = mock_provider(&server, "main");
    let database = Namespace::try_from(vec!["a12b34cd-5678"]).unwrap();
    let schema_error = provider.get_database(&database).await.unwrap_err();
    let table_error = provider.get_table(&database, "t").await.unwrap_err();

    assert_eq!(
        schema_error.to_string(),
        "Schema not found: main.`a12b34cd-5678`"
    );
    assert_eq!(
        table_error.to_string(),
        "Table not found: main.`a12b34cd-5678`.t"
    );
    assert_eq!(
        received_targets(&server).await,
        vec![
            "GET /schemas/main.a12b34cd-5678",
            "GET /tables/main.a12b34cd-5678.t",
        ]
    );
}

#[tokio::test]
async fn test_client_debug_hides_bearer_token() {
    let mut options = HashMap::new();
    options.insert("databricks_token".to_string(), "secret-token".to_string());
    let config = UnityCatalogConfig::new(
        Some("https://example.invalid".to_string()),
        &None,
        Some(options),
    )
    .unwrap();
    let provider =
        UnityCatalogProvider::new("test".to_string(), options_from_config("main", config)).unwrap();
    let client = provider.get_client().await.unwrap();
    let client_debug = format!("{client:?}");
    assert!(
        !client_debug.contains("secret-token"),
        "Authorization header must be marked sensitive in Debug output: {client_debug}"
    );
}

#[test]
#[expect(clippy::panic)]
fn test_table_info_accepts_null_columns_and_lowercase_column_type_name() {
    let response: r#gen::ListTablesResponse = serde_json::from_value(serde_json::json!({
        "tables": [{
            "catalog_name": "catalog",
            "schema_name": "schema",
            "name": "empty_table",
            "columns": null
        }, {
            "catalog_name": "catalog",
            "schema_name": "schema",
            "name": "typed_table",
            "columns": [{
                "name": "value",
                "type_name": "string",
                "type_text": "string",
                "nullable": true
            }]
        }]
    }))
    .unwrap();

    let provider = UnityCatalogProvider::new("test".to_string(), empty_options("catalog")).unwrap();

    let mut tables = response.tables.unwrap_or_default().into_iter();
    let empty_table = provider
        .table_info_to_table_status(tables.next().unwrap(), "catalog", "schema", true)
        .unwrap();
    let typed_table = provider
        .table_info_to_table_status(tables.next().unwrap(), "catalog", "schema", true)
        .unwrap();

    let TableKind::Table {
        columns, comment, ..
    } = empty_table.kind
    else {
        panic!("expected table status");
    };
    assert_eq!(comment, None);
    assert!(columns.is_empty());

    let TableKind::Table { columns, .. } = typed_table.kind else {
        panic!("expected table status");
    };
    assert_eq!(columns[0].data_type, DataType::Utf8);
}

#[test]
#[expect(clippy::panic)]
fn test_table_info_ignores_onelake_all_zero_partition_indexes() {
    let response: r#gen::TableInfo = serde_json::from_value(serde_json::json!({
        "catalog_name": "catalog",
        "schema_name": "schema",
        "name": "typed_table",
        "columns": [{
            "name": "id",
            "type_name": "int",
            "type_text": "int",
            "nullable": true,
            "partition_index": 0
        }, {
            "name": "value",
            "type_name": "string",
            "type_text": "string",
            "nullable": true,
            "partition_index": 0
        }]
    }))
    .unwrap();

    let provider = UnityCatalogProvider::new("test".to_string(), empty_options("catalog")).unwrap();

    let status = provider
        .table_info_to_table_status(response, "catalog", "schema", true)
        .unwrap();

    let TableKind::Table {
        columns,
        partition_by,
        ..
    } = status.kind
    else {
        panic!("expected table status");
    };
    assert!(partition_by.is_empty());
    assert!(columns.iter().all(|column| !column.is_partition));

    // OneLake also emits `partition_index: 0` on single-column unpartitioned tables;
    // Spark (`ALL_PARTITION_COLUMNS_NOT_ALLOWED`) and Delta
    // (`DELTA_CANNOT_USE_ALL_COLUMNS_FOR_PARTITION`) forbid all-partition tables.
    let single_column: r#gen::TableInfo = serde_json::from_value(serde_json::json!({
        "catalog_name": "catalog",
        "schema_name": "schema",
        "name": "single_col_table",
        "columns": [{
            "name": "id",
            "type_name": "int",
            "type_text": "int",
            "nullable": true,
            "partition_index": 0
        }]
    }))
    .unwrap();
    let single_status = provider
        .table_info_to_table_status(single_column, "catalog", "schema", true)
        .unwrap();
    let TableKind::Table {
        columns,
        partition_by,
        ..
    } = single_status.kind
    else {
        panic!("expected table status");
    };
    assert!(partition_by.is_empty());
    assert!(columns.iter().all(|column| !column.is_partition));
}

#[test]
#[expect(clippy::panic)]
fn test_table_info_preserves_real_partition_index() {
    let response: r#gen::TableInfo = serde_json::from_value(serde_json::json!({
        "catalog_name": "catalog",
        "schema_name": "schema",
        "name": "typed_table",
        "columns": [{
            "name": "id",
            "type_name": "int",
            "type_text": "int",
            "nullable": true
        }, {
            "name": "value",
            "type_name": "string",
            "type_text": "string",
            "nullable": true,
            "partition_index": 0
        }]
    }))
    .unwrap();

    let provider = UnityCatalogProvider::new("test".to_string(), empty_options("catalog")).unwrap();

    let status = provider
        .table_info_to_table_status(response, "catalog", "schema", true)
        .unwrap();

    let TableKind::Table {
        columns,
        partition_by,
        ..
    } = status.kind
    else {
        panic!("expected table status");
    };
    assert_eq!(partition_by.len(), 1);
    assert_eq!(partition_by[0].column, "value");
    assert!(!columns[0].is_partition);
    assert!(columns[1].is_partition);
}

pub(super) const DELTA_TABLE_ID: &str = "8a1b9c3e-0f5d-4a6b-9c7d-2e1f0a3b4c5d";
pub(super) const DELTA_TABLE_URI: &str = "s3://bucket/tables/8a1b9c3e";
pub(super) const DELTA_TABLE_PATH: &str = "/delta/v1/catalogs/main/schemas/default/tables/events";

pub(super) fn delta_execution_context() -> LakehouseExecutionContext {
    LakehouseExecutionContext::catalog_table_context(
        CatalogProviderId("test".to_string()),
        vec![
            "main".to_string(),
            "default".to_string(),
            "events".to_string(),
        ],
        CatalogTableIdentity {
            table_id: Some(DELTA_TABLE_ID.to_string()),
            table_uri: Some(DELTA_TABLE_URI.to_string()),
        },
        LakehouseOperation::Read,
        LakehouseFormat::Delta,
        LakehouseAuthority::PathManaged,
        ScanAuthority::ClientLakeSource,
    )
}

pub(super) fn delta_ratified_commit_request(
    start_version: i64,
    end_version: Option<i64>,
) -> DeltaRatifiedCommitRequest {
    DeltaRatifiedCommitRequest {
        context: delta_execution_context(),
        start_version,
        end_version,
    }
}

pub(super) fn delta_catalog_state(
    catalog_managed: DeltaCatalogManaged,
    commits: Option<DeltaRatifiedCommitResponse>,
    registered_before_log: bool,
) -> DeltaCatalogState {
    DeltaCatalogState {
        catalog_managed,
        commits,
        registered_before_log,
    }
}

pub(super) fn lakehouse_table_request(
    operation: LakehouseOperation,
) -> ResolveLakehouseTableRequest {
    ResolveLakehouseTableRequest {
        catalog_table: vec![
            "main".to_string(),
            "default".to_string(),
            "events".to_string(),
        ],
        operation,
        requested_format: None,
        options: vec![],
    }
}

/// Resolves the table for a read, and returns what the catalog told about its commits.
pub(super) async fn resolve_delta_catalog_state(
    provider: &UnityCatalogProvider,
) -> CatalogResult<Option<DeltaCatalogState>> {
    let database = Namespace::try_from(vec!["default"]).unwrap();
    let request = lakehouse_table_request(LakehouseOperation::Read);
    let (_, resolved) = provider
        .get_lakehouse_table(&database, "events", request)
        .await?;
    Ok(resolved.execution.delta)
}

/// Mounts the table of the legacy API, which the catalog returns when it resolves a table.
pub(super) async fn mount_legacy_table(
    server: &MockServer,
    table_type: &str,
    format: &str,
    table_id: Option<&str>,
    properties: serde_json::Value,
) {
    let mut table = serde_json::json!({
        "catalog_name": "main",
        "schema_name": "default",
        "name": "events",
        "table_type": table_type,
        "data_source_format": format,
        "storage_location": DELTA_TABLE_URI,
        "columns": []
    });
    if !properties.is_null() {
        table["properties"] = properties;
    }
    if let Some(table_id) = table_id {
        table["table_id"] = serde_json::json!(table_id);
    }
    Mock::given(method("GET"))
        .and(path_regex("^/tables/"))
        .respond_with(ResponseTemplate::new(200).set_body_json(table))
        .mount(server)
        .await;
}

/// Mounts the table of the Delta REST API.
pub(super) async fn mount_load_table(server: &MockServer, response: ResponseTemplate) {
    Mock::given(method("GET"))
        .and(path(DELTA_TABLE_PATH))
        .respond_with(response)
        .mount(server)
        .await;
}

pub(super) const LEGACY_TABLE_TARGET: &str = "GET /tables/main.default.events";

pub(super) fn delta_commit_request(commit: serde_json::Value) -> DeltaCatalogCommit {
    serde_json::from_value(commit).unwrap()
}

pub(super) fn legacy_delta_commit(version: i64) -> serde_json::Value {
    serde_json::json!({
        "table_id": DELTA_TABLE_ID,
        "table_uri": DELTA_TABLE_URI,
        "commit_info": {
            "version": version,
            "timestamp": 1700000000000i64 + version,
            "file_name": format!("{version:020}.uuid.json"),
            "file_size": 100 + version,
            "file_modification_timestamp": 1700000001000i64 + version,
        }
    })
}

pub(super) async fn mount_delta_config(server: &MockServer, response: ResponseTemplate) {
    Mock::given(method("GET"))
        .and(path("/delta/v1/config"))
        .and(query_param("catalog", "main"))
        .and(query_param("protocol-versions", "1.0"))
        .respond_with(response)
        .mount(server)
        .await;
}

pub(super) async fn mount_delta_config_ok(server: &MockServer) {
    let config = serde_json::json!({
        "endpoints": [
            "GET /v1/catalogs/main/schemas/{schema}/tables/{table}",
            "POST /v1/catalogs/main/schemas/{schema}/tables/{table}"
        ],
        "protocol-version": "1.0"
    });
    mount_delta_config(server, ResponseTemplate::new(200).set_body_json(config)).await;
}

pub(super) async fn mount_legacy_delta_table(server: &MockServer) {
    mount_existing_table(server, "MANAGED", "DELTA").await;
}

/// Mounts the table of the legacy API with the table ID, without properties.
pub(super) async fn mount_existing_table(server: &MockServer, table_type: &str, format: &str) {
    let properties = serde_json::Value::Null;
    mount_legacy_table(server, table_type, format, Some(DELTA_TABLE_ID), properties).await;
}

#[test]
fn test_page_tokens_are_bounded() {
    let mut page_tokens = PageTokens::default();
    assert_eq!(page_tokens.next(None, "tables").unwrap(), None);
    assert_eq!(
        page_tokens.next(Some(String::new()), "tables").unwrap(),
        None
    );
    for page in 1..MAX_LIST_PAGES {
        assert_eq!(
            page_tokens
                .next(Some(format!("p{page}")), "tables")
                .unwrap(),
            Some(format!("p{page}"))
        );
    }
    let error = page_tokens
        .next(Some(format!("p{MAX_LIST_PAGES}")), "tables")
        .unwrap_err();
    assert!(
        error.to_string().contains("more than 10000 pages"),
        "{error:?}"
    );
}

#[test]
fn test_unknown_enum_values_are_kept() {
    let value = serde_json::json!({
        "table_type": "FUTURE_TABLE_TYPE",
        "data_source_format": "FUTURE_FORMAT",
        "columns": [{"type_name": "GEOMETRY"}, {"type_name": "variant"}]
    });
    let table: r#gen::TableInfo = serde_json::from_value(value.clone()).unwrap();
    assert!(matches!(
        table.table_type.as_deref(),
        Some(r#gen::TableType::Unknown(x)) if x == "FUTURE_TABLE_TYPE"
    ));
    assert!(matches!(
        table.data_source_format.as_deref(),
        Some(r#gen::DataSourceFormat::Unknown(x)) if x == "FUTURE_FORMAT"
    ));
    let columns = table.columns.as_deref().unwrap();
    assert!(matches!(
        columns[0].type_name.as_deref(),
        Some(r#gen::ColumnTypeName::Unknown(x)) if x == "GEOMETRY"
    ));
    assert!(matches!(
        columns[1].type_name.as_deref(),
        Some(r#gen::ColumnTypeName::Variant)
    ));
    let output = serde_json::to_value(&table).unwrap();
    assert_eq!(output["table_type"], value["table_type"]);
    assert_eq!(output["data_source_format"], value["data_source_format"]);
    assert_eq!(output["columns"][0]["type_name"], "GEOMETRY");
    assert_eq!(output["columns"][1]["type_name"], "VARIANT");

    let known: r#gen::TableType = serde_json::from_value(serde_json::json!("VIEW")).unwrap();
    assert!(matches!(known, r#gen::TableType::View));
}
