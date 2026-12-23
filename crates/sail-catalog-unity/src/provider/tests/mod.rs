// SPDX-License-Identifier: Apache-2.0

#![expect(clippy::unwrap_used)]

mod commit;
mod delta_api;

use std::collections::HashMap;
use std::sync::Arc;

use arrow::datatypes::DataType;
use sail_catalog::credentials::{CatalogCredentials, EmptyCatalogCredentials};
use sail_catalog::error::{CatalogError, CatalogResult};
use sail_catalog::lakehouse::{DeltaRatifiedCommitResponse, ResolveLakehouseTableRequest};
use sail_catalog::provider::{
    CatalogProvider, CreateDatabaseOptions, DropDatabaseOptions, DropTableOptions,
    LakehouseResolverPort, Namespace,
};
use sail_common_datafusion::catalog::delta::{
    DeltaCatalogCommit, DeltaCatalogManaged, DeltaCatalogState,
};
use sail_common_datafusion::catalog::{LakehouseOperation, TableKind};
use secrecy::ExposeSecret;
use wiremock::matchers::{method, path, path_regex, query_param};
use wiremock::{Mock, MockServer, ResponseTemplate};

use super::{
    DEFAULT_URI, MAX_LIST_PAGES, PageTokens, UnityCatalogOptions, UnityCatalogProvider,
    ensure_table_access, parse_data_source_format,
};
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
        vended_credentials: false,
    }
}

pub(super) fn empty_options(default_catalog: impl Into<String>) -> UnityCatalogOptions {
    UnityCatalogOptions {
        default_catalog: default_catalog.into(),
        uri: DEFAULT_URI.to_string(),
        credentials: Arc::new(EmptyCatalogCredentials),
        user_agent: None,
        vended_credentials: false,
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

pub(super) fn delta_catalog_state(
    catalog_managed: DeltaCatalogManaged,
    commits: Option<DeltaRatifiedCommitResponse>,
    registered_before_log: bool,
) -> DeltaCatalogState {
    DeltaCatalogState {
        catalog_managed,
        commits,
        data_reorganization_allowed: false,
        data_cleanup_allowed: false,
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
        .await?
        .unwrap();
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
fn test_databricks_table_types_and_data_source_formats() {
    fn round_trip<T>(raw: &str) -> T
    where
        T: std::fmt::Display + serde::Serialize + serde::de::DeserializeOwned,
    {
        let value: T = serde_json::from_value(serde_json::json!(raw)).unwrap();
        assert_eq!(value.to_string(), raw);
        assert_eq!(
            serde_json::to_value(&value).unwrap(),
            serde_json::json!(raw)
        );
        value
    }

    assert!(matches!(
        round_trip("MANAGED_SHALLOW_CLONE"),
        r#gen::TableType::ManagedShallowClone
    ));
    assert!(matches!(round_trip("FOREIGN"), r#gen::TableType::Foreign));
    assert!(matches!(
        round_trip("EXTERNAL_SHALLOW_CLONE"),
        r#gen::TableType::ExternalShallowClone
    ));
    assert!(matches!(
        round_trip("FUTURE_TABLE_TYPE"),
        r#gen::TableType::Unknown(value) if value == "FUTURE_TABLE_TYPE"
    ));

    assert!(matches!(
        round_trip("DELTA_UNIFORM_ICEBERG"),
        r#gen::DataSourceFormat::DeltaUniformIceberg
    ));
    assert!(matches!(
        round_trip("UNITY_CATALOG"),
        r#gen::DataSourceFormat::UnityCatalog
    ));
    assert!(matches!(
        round_trip("FUTURE_FORMAT"),
        r#gen::DataSourceFormat::Unknown(value) if value == "FUTURE_FORMAT"
    ));

    let provider = UnityCatalogProvider::new("test".to_string(), empty_options("catalog")).unwrap();
    let status_for = |table_type: &str, data_source_format: &str| {
        let info: r#gen::TableInfo = serde_json::from_value(serde_json::json!({
            "catalog_name": "catalog",
            "schema_name": "schema",
            "name": "tbl",
            "table_type": table_type,
            "data_source_format": data_source_format,
            "columns": []
        }))
        .unwrap();
        provider
            .table_info_to_table_status(info, "catalog", "schema", false)
            .unwrap()
    };

    for (raw_type, raw_format, expected_external, expected_format) in [
        ("MANAGED", "DELTA", false, "delta"),
        ("MANAGED_SHALLOW_CLONE", "DELTA", false, "delta"),
        ("EXTERNAL", "PARQUET", true, "parquet"),
        (
            "EXTERNAL_SHALLOW_CLONE",
            "DELTA_UNIFORM_ICEBERG",
            true,
            "delta_uniform_iceberg",
        ),
        ("FUTURE_TABLE_TYPE", "UNITY_CATALOG", true, "unity_catalog"),
    ] {
        let status = status_for(raw_type, raw_format);
        assert!(
            matches!(
                &status.kind,
                TableKind::Table { is_external, format, .. }
                    if *is_external == expected_external && format == expected_format
            ),
            "unexpected status for ({raw_type}, {raw_format}): {status:?}"
        );
        ensure_table_access(&status).unwrap();
    }

    let foreign_status = status_for("FOREIGN", "UNITY_CATALOG");
    assert!(matches!(
        &foreign_status.kind,
        TableKind::Table {
            is_external: true,
            format,
            ..
        } if format == "unity_catalog"
    ));
    assert!(matches!(
        ensure_table_access(&foreign_status),
        Err(CatalogError::NotSupported(message)) if message.contains("FOREIGN")
    ));

    assert!(matches!(
        parse_data_source_format("delta"),
        Ok(r#gen::DataSourceFormat::Delta)
    ));
    assert!(matches!(
        parse_data_source_format("iceberg"),
        Ok(r#gen::DataSourceFormat::Iceberg)
    ));
    for unsupported in [
        "UNITY_CATALOG",
        "DELTA_UNIFORM_ICEBERG",
        "HIVE",
        "FUTURE_FORMAT",
    ] {
        assert!(
            matches!(
                parse_data_source_format(unsupported),
                Err(CatalogError::InvalidArgument(_))
            ),
            "expected {unsupported} to be rejected for table creation"
        );
    }
}

#[test]
#[expect(clippy::panic)]
fn test_table_info_incomplete_complex_column_fallback() {
    let provider = UnityCatalogProvider::new("test".to_string(), empty_options("catalog")).unwrap();

    // Mixed scalar + complex Delta table missing type_json/type_text clears columns for _delta_log inference.
    let incomplete_delta: r#gen::TableInfo = serde_json::from_value(serde_json::json!({
        "catalog_name": "catalog",
        "schema_name": "schema",
        "name": "delta_complex_incomplete",
        "data_source_format": "DELTA",
        "storage_location": "abfss://ws@onelake.dfs.fabric.microsoft.com/lh/Tables/t",
        "columns": [
            {"name": "id", "type_name": "integer", "nullable": true},
            {"name": "tags", "type_name": "array", "nullable": true}
        ]
    }))
    .unwrap();
    let status = provider
        .table_info_to_table_status(incomplete_delta, "catalog", "schema", true)
        .unwrap();
    let TableKind::Table { columns, .. } = status.kind else {
        panic!("expected table status");
    };
    assert!(columns.is_empty());

    // Complete complex Delta table retains all parsed columns.
    let complete_delta: r#gen::TableInfo = serde_json::from_value(serde_json::json!({
        "catalog_name": "catalog",
        "schema_name": "schema",
        "name": "delta_complex_complete",
        "data_source_format": "DELTA",
        "columns": [
            {"name": "id", "type_name": "INT", "type_text": "int", "nullable": false},
            {
                "name": "tags",
                "type_name": "ARRAY",
                "type_text": "array<string>",
                "type_json": "{\"type\":\"array\",\"elementType\":\"string\",\"containsNull\":true}",
                "nullable": true
            }
        ]
    }))
    .unwrap();
    let status = provider
        .table_info_to_table_status(complete_delta, "catalog", "schema", true)
        .unwrap();
    let TableKind::Table { columns, .. } = status.kind else {
        panic!("expected table status");
    };
    assert_eq!(columns.len(), 2);
    assert_eq!(columns[0].name, "id");
    assert_eq!(columns[1].name, "tags");

    // Non-Delta table with incomplete complex column still returns an error.
    let incomplete_parquet: r#gen::TableInfo = serde_json::from_value(serde_json::json!({
        "catalog_name": "catalog",
        "schema_name": "schema",
        "name": "parquet_complex_incomplete",
        "data_source_format": "PARQUET",
        "columns": [
            {"name": "id", "type_name": "INT", "nullable": true},
            {"name": "tags", "type_name": "ARRAY", "nullable": true}
        ]
    }))
    .unwrap();
    assert!(
        provider
            .table_info_to_table_status(incomplete_parquet, "catalog", "schema", true)
            .is_err()
    );
}

#[tokio::test]
async fn test_create_mirror_entry_pre_rpc_validation_rejects_without_uncertain() {
    use sail_catalog::mirror::{MetadataMirrorPort, MirrorTableCreate, MirrorWriteResult};
    use sail_catalog::provider::{CreateTableMode, CreateTableOptions};

    let provider = UnityCatalogProvider::new("test".to_string(), empty_options("catalog")).unwrap();
    let db = Namespace::try_from(vec!["schema".to_string()]).unwrap();
    let base_opts = |mode: CreateTableMode,
                     is_external: bool,
                     is_write_precondition: bool,
                     location: Option<String>| {
        CreateTableOptions {
            columns: vec![],
            comment: None,
            constraints: vec![],
            location,
            format: "delta".to_string(),
            partition_by: vec![],
            sort_by: vec![],
            bucket_by: None,
            cluster_by: None,
            mode,
            properties: vec![],
            is_external,
            is_write_precondition,
        }
    };

    // External table missing location must be Rejected(InvalidArgument), never Uncertain.
    assert!(matches!(
        provider
            .create_mirror_entry(
                &db,
                "t",
                MirrorTableCreate::Definition(base_opts(
                    CreateTableMode::Create,
                    true,
                    false,
                    None
                )),
            )
            .await
            .unwrap(),
        MirrorWriteResult::Rejected(CatalogError::InvalidArgument(_))
    ));

    // Managed write precondition missing planned staging location must be Rejected(InvalidArgument).
    assert!(matches!(
        provider
            .create_mirror_entry(
                &db,
                "t",
                MirrorTableCreate::Definition(base_opts(
                    CreateTableMode::Create,
                    false,
                    true,
                    None
                )),
            )
            .await
            .unwrap(),
        MirrorWriteResult::Rejected(CatalogError::InvalidArgument(_))
    ));

    // Replace mode must be Rejected(InvalidArgument).
    assert!(matches!(
        provider
            .create_mirror_entry(
                &db,
                "t",
                MirrorTableCreate::Definition(base_opts(
                    CreateTableMode::CreateOrReplace,
                    true,
                    false,
                    Some("s3://bucket/t".to_string()),
                )),
            )
            .await
            .unwrap(),
        MirrorWriteResult::Rejected(CatalogError::InvalidArgument(_))
    ));
}
