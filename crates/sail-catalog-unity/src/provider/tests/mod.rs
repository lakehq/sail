// SPDX-License-Identifier: Apache-2.0

#![expect(clippy::unwrap_used)]

mod commit;
mod credentials;
mod delta_api;
mod staging;

use std::collections::HashMap;
use std::sync::Arc;

use arrow::datatypes::DataType;
use sail_catalog::credentials::{CatalogCredentials, EmptyCatalogCredentials};
use sail_catalog::error::{CatalogError, CatalogObject, CatalogResult};
use sail_catalog::lakehouse::{
    DeltaRatifiedCommit, DeltaRatifiedCommitRequest, DeltaRatifiedCommitResponse,
    LakehouseCreateRequest, ResolveLakehouseTableRequest, TableStorageCredentialsRequest,
};
use sail_catalog::provider::{
    CatalogProvider, CreateDatabaseOptions, CreateTableMode, CreateTableOptions,
    DropDatabaseOptions, DropTableOptions, Namespace, StagedTableCreate,
};
use sail_catalog::utils::get_property;
use sail_common_datafusion::catalog::delta::{
    DeltaCatalogCommit, DeltaCatalogManaged, DeltaCatalogState, DeltaCreatedVersion,
    DeltaMetadataInfo, DeltaProtocolInfo,
};
use sail_common_datafusion::catalog::{
    CatalogProviderId, CatalogTableIdentity, CommitAuthority, LakehouseAuthority,
    LakehouseExecutionContext, LakehouseFormat, LakehouseOperation, ScanAuthority, StorageAccess,
    TableKind, identity_partition_fields,
};
use secrecy::ExposeSecret;
use wiremock::matchers::{method, path, path_regex, query_param, query_param_is_missing};
use wiremock::{Mock, MockServer, ResponseTemplate};

use super::delta_api::DeltaCommitApi;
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

#[test]
fn test_canonical_namespace_expands_single_segment_only() {
    let provider = UnityCatalogProvider::new("uc".to_string(), empty_options("unity")).unwrap();
    let one = Namespace::try_from(vec!["default"]).unwrap();
    assert_eq!(
        provider.canonical_namespace(&one),
        Namespace::try_from(vec!["unity", "default"]).unwrap()
    );
    let two = Namespace::try_from(vec!["other_cat", "sch"]).unwrap();
    assert_eq!(provider.canonical_namespace(&two), two);
    let three = Namespace::try_from(vec!["a", "b", "c"]).unwrap();
    assert_eq!(provider.canonical_namespace(&three), three);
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

/// Sends a request for an access token, a request of the Unity Catalog API, and a
/// request of the Delta REST API, and returns the `User-Agent` header of each request.
pub(super) async fn received_user_agents(
    user_agent: Option<&str>,
) -> Vec<(String, Option<String>)> {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/oidc/v1/token"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "access_token": "workspace-token",
            "token_type": "Bearer",
            "expires_in": 3600
        })))
        .mount(&server)
        .await;
    let schema = serde_json::json!({"catalog_name": "main", "name": "default"});
    Mock::given(method("GET"))
        .and(path_regex("^/api/2.1/unity-catalog/schemas/"))
        .respond_with(ResponseTemplate::new(200).set_body_json(&schema))
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(path("/api/2.1/unity-catalog/delta/v1/config"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({})))
        .mount(&server)
        .await;

    let mut options = HashMap::from([
        ("client_id".to_string(), "client".to_string()),
        ("client_secret".to_string(), "secret".to_string()),
    ]);
    if let Some(user_agent) = user_agent {
        options.insert("user_agent".to_string(), user_agent.to_string());
    }
    let uri = format!("{}/api/2.1/unity-catalog", server.uri());
    let config = UnityCatalogConfig::new(Some(uri), &None, Some(options)).unwrap();
    let provider =
        UnityCatalogProvider::new("test".to_string(), options_from_config("main", config)).unwrap();
    let database = Namespace::try_from(vec!["main", "default"]).unwrap();
    provider.get_database(&database).await.unwrap();
    let client = provider.get_delta_client().await.unwrap();
    provider
        .get_delta_commit_api(&client, "main", "default", "t")
        .await
        .unwrap();

    server
        .received_requests()
        .await
        .unwrap()
        .iter()
        .map(|request| {
            let user_agent = request
                .headers
                .get(reqwest::header::USER_AGENT)
                .map(|value| value.to_str().unwrap().to_string());
            let path = percent_encoding::percent_decode_str(request.url.path())
                .decode_utf8()
                .unwrap()
                .to_string();
            (path, user_agent)
        })
        .collect()
}

#[tokio::test]
async fn test_user_agent_option_is_sent_with_every_request() {
    let configured = "ExampleEngine/1.2 ExampleConnector/0.3";
    let requests = received_user_agents(Some(configured)).await;
    let paths: Vec<_> = requests.iter().map(|(path, _)| path.as_str()).collect();
    assert_eq!(
        paths,
        vec![
            "/oidc/v1/token",
            "/api/2.1/unity-catalog/schemas/main.default",
            "/api/2.1/unity-catalog/delta/v1/config",
        ]
    );
    for (path, user_agent) in &requests {
        assert_eq!(user_agent.as_deref(), Some(configured), "{path}");
    }

    // Without the option, the request for an access token and the requests to the
    // catalog, with the legacy API and with the Delta REST API, name Sail and the
    // products that Databricks requires of a client that writes.
    let default = format!("Sail/{} Delta Spark", env!("CARGO_PKG_VERSION"));
    let requests = received_user_agents(None).await;
    assert_eq!(requests.len(), 3);
    for (path, user_agent) in &requests {
        assert_eq!(user_agent.as_deref(), Some(default.as_str()), "{path}");
    }

    // A value that cannot be sent is refused when the catalog is configured.
    for invalid in ["", "  ", "Example\nEngine"] {
        let options = HashMap::from([("user_agent".to_string(), invalid.to_string())]);
        let result = UnityCatalogConfig::new(None, &None, Some(options));
        assert!(
            matches!(result, Err(CatalogError::InvalidArgument(_))),
            "{invalid:?}"
        );
        let options = UnityCatalogOptions {
            user_agent: Some(invalid.to_string()),
            ..empty_options("main")
        };
        assert!(
            matches!(
                UnityCatalogProvider::new("test".to_string(), options),
                Err(CatalogError::InvalidArgument(_))
            ),
            "{invalid:?}"
        );
    }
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
async fn test_error_responses_include_body_without_credentials() {
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/delta/preview/commits"))
        .respond_with(ResponseTemplate::new(401).set_body_json(serde_json::json!({
            "error_code": "UNAUTHENTICATED",
            "message": "Credential was not sent or was of an unsupported type"
        })))
        .mount(&server)
        .await;

    let mut options = HashMap::new();
    options.insert("databricks_token".to_string(), "secret-token".to_string());
    let config = UnityCatalogConfig::new(Some(server.uri()), &None, Some(options)).unwrap();
    let provider =
        UnityCatalogProvider::new("test".to_string(), options_from_config("main", config)).unwrap();
    let client = provider.get_client().await.unwrap();
    let client_debug = format!("{client:?}");
    assert!(
        !client_debug.contains("secret-token"),
        "Authorization header must be marked sensitive in Debug output: {client_debug}"
    );
    let error = client
        .get_commits(r#gen::DeltaGetCommits {
            end_version: None,
            start_version: 1,
            table_id: "table-id".to_string(),
            table_uri: "s3://bucket/table".to_string(),
        })
        .await
        .unwrap_err();

    assert_eq!(error.status(), Some(reqwest::StatusCode::UNAUTHORIZED));
    let message = error.to_string();
    assert!(
        message.contains("Credential was not sent or was of an unsupported type"),
        "unexpected message: {message}"
    );
    assert!(
        !message.contains("secret-token"),
        "unexpected message: {message}"
    );
    let requests = server.received_requests().await.unwrap();
    assert_eq!(
        requests[0]
            .headers
            .get(reqwest::header::AUTHORIZATION)
            .and_then(|value| value.to_str().ok()),
        Some("Bearer secret-token")
    );
}

#[derive(Debug)]
struct NoopSigner;

impl r#gen::RequestSigner for NoopSigner {
    fn sign(
        &self,
        _: &mut reqwest::Request,
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        Ok(())
    }
}

#[tokio::test]
async fn test_error_response_body_is_bounded_and_hidden_for_signed_requests() {
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/delta/preview/commits"))
        .respond_with(ResponseTemplate::new(403).set_body_string("x".repeat(100_000)))
        .mount(&server)
        .await;
    let request = || r#gen::DeltaGetCommits {
        end_version: None,
        start_version: 1,
        table_id: "table-id".to_string(),
        table_uri: "s3://bucket/table".to_string(),
    };

    let mut client = mock_provider(&server, "main").get_client().await.unwrap();
    let error = client.get_commits(request()).await.unwrap_err();
    assert_eq!(error.status(), Some(reqwest::StatusCode::FORBIDDEN));
    assert_eq!(
        error.to_string(),
        format!(
            "response error: status code 403 Forbidden: {}...",
            "x".repeat(4096)
        )
    );

    client.signer = Some(Arc::new(NoopSigner));
    let error = client.get_commits(request()).await.unwrap_err();
    assert_eq!(error.status(), Some(reqwest::StatusCode::FORBIDDEN));
    assert_eq!(
        error.to_string(),
        "response error: status code 403 Forbidden"
    );

    // Multi-byte UTF-8 error body straddling the 4096-byte boundary truncates on a valid char boundary.
    let utf8_server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/delta/preview/commits"))
        .respond_with(ResponseTemplate::new(403).set_body_string(format!("a{}", "é".repeat(3000))))
        .mount(&utf8_server)
        .await;
    let utf8_client = mock_provider(&utf8_server, "main")
        .get_client()
        .await
        .unwrap();
    let error = utf8_client.get_commits(request()).await.unwrap_err();
    assert_eq!(
        error.to_string(),
        format!(
            "response error: status code 403 Forbidden: a{}...",
            "é".repeat(2047)
        )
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

pub(super) fn ratified_commits(
    latest_table_version: i64,
    versions: &[i64],
) -> DeltaRatifiedCommitResponse {
    DeltaRatifiedCommitResponse {
        latest_table_version,
        commits: versions
            .iter()
            .map(|version| DeltaRatifiedCommit {
                version: *version,
                timestamp: 1700000000000 + version,
                file_name: format!("{version:020}.uuid.json"),
                file_size: 100 + version,
                file_modification_timestamp: 1700000001000 + version,
            })
            .collect(),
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
pub(super) const DELTA_CONFIG_TARGET: &str =
    "GET /delta/v1/config?catalog=main&protocol-versions=1.0";
pub(super) const DELTA_TABLE_TARGET: &str =
    "GET /delta/v1/catalogs/main/schemas/default/tables/events";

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

pub(super) fn delta_commit_json(version: i64) -> serde_json::Value {
    serde_json::json!({
        "version": version,
        "timestamp": 1700000000000i64 + version,
        "file-name": format!("{version:020}.uuid.json"),
        "file-size": 100 + version,
        "file-modification-timestamp": 1700000001000i64 + version,
    })
}

pub(super) fn delta_load_table_json(
    table_uuid: &str,
    commits: Option<Vec<i64>>,
    latest_table_version: Option<i64>,
) -> serde_json::Value {
    let mut response = serde_json::json!({
        "metadata": {
            "etag": "etag-1",
            "table-type": "MANAGED",
            "table-uuid": table_uuid,
            "location": DELTA_TABLE_URI,
            "created-time": 1700000000000i64,
            "updated-time": 1700000000000i64,
            "columns": {
                "type": "struct",
                "fields": [
                    {"name": "id", "type": "long", "nullable": true, "metadata": {}},
                    {
                        "name": "tags",
                        "type": {
                            "type": "array",
                            "element-type": "string",
                            "contains-null": true
                        },
                        "nullable": true,
                        "metadata": {"comment": "tags"}
                    }
                ]
            },
            "properties": {"delta.feature.catalogManaged": "supported"}
        }
    });
    if let Some(commits) = commits {
        response["commits"] = commits.into_iter().map(delta_commit_json).collect();
    }
    if let Some(latest_table_version) = latest_table_version {
        response["latest-table-version"] = serde_json::json!(latest_table_version);
    }
    response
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

pub(super) async fn received_json_bodies(
    server: &MockServer,
    path: &str,
) -> Vec<serde_json::Value> {
    server
        .received_requests()
        .await
        .unwrap()
        .iter()
        .filter(|request| request.method.as_str() == "POST" && request.url.path() == path)
        .map(|request| serde_json::from_slice(&request.body).unwrap())
        .collect()
}

pub(super) fn delta_api_error_json(error_type: &str, code: u16) -> serde_json::Value {
    serde_json::json!({
        "error": {"message": format!("{error_type} message"), "type": error_type, "code": code}
    })
}

pub(super) const DELTA_STAGING_PATH: &str =
    "/delta/v1/catalogs/main/schemas/default/staging-tables";
pub(super) const DELTA_TABLES_PATH: &str = "/delta/v1/catalogs/main/schemas/default/tables";

pub(super) fn managed_delta_create_options(
    properties: Vec<(&str, &str)>,
    is_write_precondition: bool,
) -> CreateTableOptions {
    CreateTableOptions {
        columns: vec![],
        comment: None,
        constraints: vec![],
        location: Some("file:///warehouse/default/events".to_string()),
        format: "delta".to_string(),
        partition_by: vec![],
        sort_by: vec![],
        bucket_by: None,
        mode: Default::default(),
        properties: properties
            .into_iter()
            .map(|(key, value)| (key.to_string(), value.to_string()))
            .collect(),
        is_external: false,
        is_write_precondition,
        staged: None,
    }
}

pub(super) fn lakehouse_create_request(options: CreateTableOptions) -> LakehouseCreateRequest {
    LakehouseCreateRequest {
        catalog_table: vec![
            "test".to_string(),
            "default".to_string(),
            "events".to_string(),
        ],
        options,
    }
}

pub(super) fn cached_delta_commit_api(
    provider: &UnityCatalogProvider,
    catalog_name: &str,
) -> Option<DeltaCommitApi> {
    provider
        .delta_commit_api_cell(catalog_name)
        .unwrap()
        .get()
        .copied()
}

pub(super) fn set_delta_commit_api(
    provider: &UnityCatalogProvider,
    catalog_name: &str,
    api: DeltaCommitApi,
) {
    let cell = provider.delta_commit_api_cell(catalog_name).unwrap();
    let _ = cell.set(api);
}

/// The staging table response with fields that the client does not use.
pub(super) fn delta_staging_table_json() -> serde_json::Value {
    serde_json::json!({
        "table-id": DELTA_TABLE_ID,
        "table-type": "MANAGED",
        "location": DELTA_TABLE_URI,
        "storage-credentials": [{
            "prefix": DELTA_TABLE_URI,
            "operation": "READ_WRITE",
            "config": {"s3.access-key-id": "key"}
        }],
        "required-protocol": {
            "min-reader-version": 3,
            "min-writer-version": 7,
            "reader-features": ["catalogManaged", "deletionVectors", "v2Checkpoint"],
            "writer-features": [
                "catalogManaged", "deletionVectors", "inCommitTimestamp", "v2Checkpoint"
            ]
        },
        "suggested-protocol": {"writer-features": ["rowTracking"]},
        "required-properties": {
            "delta.checkpointPolicy": "v2",
            "delta.enableDeletionVectors": "true",
            "io.unitycatalog.tableId": DELTA_TABLE_ID
        },
        "suggested-properties": {"delta.columnMapping.maxColumnId": null}
    })
}

pub(super) async fn mount_delta_staging_table(server: &MockServer, response: serde_json::Value) {
    Mock::given(method("POST"))
        .and(path(DELTA_STAGING_PATH))
        .respond_with(ResponseTemplate::new(200).set_body_json(response))
        .mount(server)
        .await;
}

/// Version 0 of the table as reported after it is written to the Delta log.
pub(super) fn delta_create_commit() -> DeltaCreatedVersion {
    let schema = serde_json::json!({
        "type": "struct",
        "fields": [
            {"name": "id", "type": "long", "nullable": false, "metadata": {"comment": "key"}},
            {
                "name": "tags",
                "type": {
                    "type": "map",
                    "keyType": "string",
                    "valueType": {
                        "type": "array",
                        "elementType": {
                            "type": "struct",
                            "fields": [{"name": "x", "type": "decimal(10,2)", "nullable": true}]
                        },
                        "containsNull": false
                    },
                    "valueContainsNull": true
                },
                "nullable": true,
                "metadata": {}
            }
        ]
    });
    let strings = |values: &[&str]| values.iter().map(|value| value.to_string()).collect();
    DeltaCreatedVersion {
        protocol: DeltaProtocolInfo {
            min_reader_version: 3,
            min_writer_version: 7,
            reader_features: Some(strings(&["catalogManaged", "deletionVectors"])),
            writer_features: Some(strings(&[
                "catalogManaged",
                "deletionVectors",
                "inCommitTimestamp",
            ])),
        },
        metadata: DeltaMetadataInfo {
            schema_string: schema.to_string(),
            partition_columns: strings(&["id"]),
            configuration: [
                ("delta.enableDeletionVectors", "true"),
                ("io.unitycatalog.tableId", DELTA_TABLE_ID),
            ]
            .into_iter()
            .map(|(key, value)| (key.to_string(), value.to_string()))
            .collect(),
            description: Some("events table".to_string()),
        },
        in_commit_timestamp: 1700000000123,
        row_id_high_water_mark: None,
        clustering_columns: None,
    }
}

pub(super) fn staged_delta_create_options() -> CreateTableOptions {
    let mut options = managed_delta_create_options(vec![("owner", "sail")], true);
    options.location = Some(DELTA_TABLE_URI.to_string());
    options.staged = Some(Box::new(StagedTableCreate {
        staging_table_id: Some(DELTA_TABLE_ID.to_string()),
        properties: options.properties.clone(),
        required_properties: std::collections::BTreeMap::new(),
        required_protocol: Some(DeltaProtocolInfo::default()),
        created_metadata: Some(delta_create_commit()),
        initial_credentials: None,
    }));
    options
}

pub(super) const DELTA_CREDENTIALS_PATH: &str =
    "/delta/v1/catalogs/main/schemas/default/tables/events/credentials";

pub(super) fn storage_credentials_request(access: StorageAccess) -> TableStorageCredentialsRequest {
    TableStorageCredentialsRequest {
        location: format!("{DELTA_TABLE_URI}/"),
        access,
        staging_table_id: None,
        s3_defaults: None,
    }
}

#[tokio::test]
async fn test_create_schema_if_not_exists_with_existing_schema() {
    let already_exists = serde_json::json!({
        "error_code": "SCHEMA_ALREADY_EXISTS",
        "details": [{"reason": "SCHEMA_ALREADY_EXISTS"}],
        "message": "Schema already exists: default"
    });
    let invalid = serde_json::json!({
        "error_code": "INVALID_ARGUMENT",
        "message": "\"SCHEMA_ALREADY_EXISTS\" is not the error code"
    });
    for (response, exists) in [
        (ResponseTemplate::new(409), true),
        (
            ResponseTemplate::new(400).set_body_json(already_exists),
            true,
        ),
        (ResponseTemplate::new(400).set_body_json(invalid), false),
    ] {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/schemas"))
            .respond_with(response)
            .mount(&server)
            .await;
        Mock::given(method("GET"))
            .and(path_regex("^/schemas/"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "catalog_name": "main",
                "name": "default"
            })))
            .mount(&server)
            .await;

        let provider = mock_provider(&server, "main");
        let database = Namespace::try_from(vec!["default"]).unwrap();
        let create = |if_not_exists| {
            provider.create_database(
                &database,
                CreateDatabaseOptions {
                    comment: None,
                    location: None,
                    if_not_exists,
                    properties: vec![],
                },
            )
        };
        let result = create(true).await;
        assert_eq!(result.is_ok(), exists, "{result:?}");
        assert!(create(false).await.is_err());
    }
}

#[tokio::test]
async fn test_create_table_already_exists_error_mapping() {
    let already_exists = serde_json::json!({
        "error_code": "TABLE_ALREADY_EXISTS",
        "details": [{"reason": "TABLE_ALREADY_EXISTS"}],
        "message": "Table already exists: main.default.events"
    });
    let invalid = serde_json::json!({
        "error_code": "INVALID_ARGUMENT",
        "message": "\"TABLE_ALREADY_EXISTS\" is not the error code"
    });
    for (response, exists) in [
        (ResponseTemplate::new(409), true),
        (
            ResponseTemplate::new(400).set_body_json(already_exists.clone()),
            true,
        ),
        (ResponseTemplate::new(400).set_body_json(invalid), false),
    ] {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/tables"))
            .respond_with(response)
            .mount(&server)
            .await;
        mount_legacy_delta_table(&server).await;

        let provider = mock_provider(&server, "main");
        let database = Namespace::try_from(vec!["default"]).unwrap();
        let make_options = |mode| {
            let mut options = managed_delta_create_options(vec![], false);
            options.is_external = true;
            options.mode = mode;
            options
        };

        let result_if_not_exists = provider
            .create_table(
                &database,
                "events",
                make_options(CreateTableMode::CreateIfNotExists),
            )
            .await;
        let result_create = provider
            .create_table(&database, "events", make_options(CreateTableMode::Create))
            .await;

        if exists {
            let status = result_if_not_exists.unwrap();
            assert_eq!(status.name, "events");
            let err = result_create.unwrap_err();
            assert!(
                matches!(
                    &err,
                    CatalogError::AlreadyExists(CatalogObject::Table, name)
                        if name == "main.default.events"
                ),
                "expected AlreadyExists for duplicate table, got: {err:?}"
            );
        } else {
            assert!(
                matches!(result_if_not_exists, Err(CatalogError::InvalidArgument(_))),
                "expected InvalidArgument, got: {result_if_not_exists:?}"
            );
            assert!(
                matches!(result_create, Err(CatalogError::InvalidArgument(_))),
                "expected InvalidArgument, got: {result_create:?}"
            );
        }
    }

    // Legacy managed table creation via POST /staging-tables returning HTTP 400
    // TABLE_ALREADY_EXISTS also maps to AlreadyExists and honors CreateIfNotExists
    // if the table appears between the initial GET and staging allocation.
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/staging-tables"))
        .respond_with(ResponseTemplate::new(400).set_body_json(already_exists))
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(path("/tables/main.default.events"))
        .respond_with(ResponseTemplate::new(404))
        .up_to_n_times(1)
        .mount(&server)
        .await;
    mount_legacy_delta_table(&server).await;

    let provider = mock_provider(&server, "main");
    let database = Namespace::try_from(vec!["default"]).unwrap();
    let mut options = managed_delta_create_options(vec![], false);
    options.mode = CreateTableMode::CreateIfNotExists;
    let status = provider
        .create_table(&database, "events", options)
        .await
        .unwrap();
    assert_eq!(status.name, "events");

    let mut options = managed_delta_create_options(vec![], false);
    options.mode = CreateTableMode::Create;
    let err = provider
        .create_table(&database, "events", options)
        .await
        .unwrap_err();
    assert!(
        matches!(
            &err,
            CatalogError::AlreadyExists(CatalogObject::Table, name)
                if name == "main.default.events"
        ),
        "expected AlreadyExists for duplicate staging table, got: {err:?}"
    );
}

#[tokio::test]
async fn test_delta_api_configuration_for_missing_catalog() {
    // The error type is found in an error body that is longer than what is reported.
    for message in [
        "Catalog not found: main".to_string(),
        format!("Catalog not found: main {}", "x".repeat(100_000)),
    ] {
        let server = MockServer::start().await;
        mount_delta_config(
            &server,
            ResponseTemplate::new(404).set_body_json(serde_json::json!({
                "error": {
                    "message": message,
                    "type": "NoSuchCatalogException",
                    "code": 404
                }
            })),
        )
        .await;

        let provider = mock_provider(&server, "main");
        let database = Namespace::try_from(vec!["default"]).unwrap();
        // The legacy API is not selected, and the failure is not remembered.
        for _ in 0..2 {
            let options = managed_delta_create_options(vec![], false);
            let error = provider
                .plan_lakehouse_create(&database, "events", lakehouse_create_request(options))
                .await
                .unwrap_err();
            assert!(
                matches!(error, CatalogError::NotFound(CatalogObject::Catalog, _)),
                "{error:?}"
            );
        }
        assert_eq!(
            received_targets(&server).await,
            vec!["GET /delta/v1/config?catalog=main&protocol-versions=1.0"; 2]
        );
    }
}

#[tokio::test]
async fn test_list_requests_follow_page_tokens() {
    let server = MockServer::start().await;
    let schema = |name: &str| serde_json::json!({"catalog_name": "main", "name": name});
    let table = |name: &str| {
        serde_json::json!({
            "catalog_name": "main",
            "schema_name": "default",
            "name": name,
            "table_type": "MANAGED",
            "data_source_format": "DELTA",
            "columns": []
        })
    };
    // A page can be empty while there are more pages, and the last page can have
    // an empty token.
    for (endpoint, key, pages) in [
        (
            "/schemas",
            "schemas",
            vec![
                (None, serde_json::json!([schema("a")]), Some("p1")),
                (Some("p1"), serde_json::json!([]), Some("p2")),
                (
                    Some("p2"),
                    serde_json::json!([schema("b"), schema("c")]),
                    Some(""),
                ),
            ],
        ),
        (
            "/tables",
            "tables",
            vec![
                (None, serde_json::json!([table("a")]), Some("p1")),
                (Some("p1"), serde_json::Value::Null, Some("p2")),
                (
                    Some("p2"),
                    serde_json::json!([table("b"), table("c")]),
                    None,
                ),
            ],
        ),
    ] {
        for (page_token, items, next_page_token) in pages {
            let mut response = serde_json::json!({ key: items });
            if let Some(next_page_token) = next_page_token {
                response["next_page_token"] = serde_json::json!(next_page_token);
            }
            let mock = Mock::given(method("GET")).and(path(endpoint));
            let mock = match page_token {
                Some(page_token) => mock.and(query_param("page_token", page_token)),
                None => mock.and(query_param_is_missing("page_token")),
            };
            mock.respond_with(ResponseTemplate::new(200).set_body_json(response))
                .mount(&server)
                .await;
        }
    }

    let provider = mock_provider(&server, "main");
    let schemas = provider.list_databases(None).await.unwrap();
    let names = schemas
        .iter()
        .map(|x| x.database.last().unwrap().as_str())
        .collect::<Vec<_>>();
    assert_eq!(names, vec!["a", "b", "c"]);

    let database = Namespace::try_from(vec!["default"]).unwrap();
    let tables = provider.list_tables(&database).await.unwrap();
    let names = tables.iter().map(|x| x.name.as_str()).collect::<Vec<_>>();
    assert_eq!(names, vec!["a", "b", "c"]);

    assert_eq!(
        received_targets(&server).await,
        vec![
            "GET /schemas?catalog_name=main",
            "GET /schemas?catalog_name=main&page_token=p1",
            "GET /schemas?catalog_name=main&page_token=p2",
            "GET /tables?catalog_name=main&schema_name=default",
            "GET /tables?catalog_name=main&schema_name=default&page_token=p1",
            "GET /tables?catalog_name=main&schema_name=default&page_token=p2",
        ]
    );
}

#[tokio::test]
async fn test_list_requests_stop_on_repeated_page_tokens() {
    let server = MockServer::start().await;
    // The server returns a page token that was returned before.
    for (endpoint, key) in [("/schemas", "schemas"), ("/tables", "tables")] {
        for (page_token, next_page_token) in [(None, "p1"), (Some("p1"), "p2"), (Some("p2"), "p1")]
        {
            let response = serde_json::json!({ key: [], "next_page_token": next_page_token });
            let mock = Mock::given(method("GET")).and(path(endpoint));
            let mock = match page_token {
                Some(page_token) => mock.and(query_param("page_token", page_token)),
                None => mock.and(query_param_is_missing("page_token")),
            };
            mock.respond_with(ResponseTemplate::new(200).set_body_json(response))
                .mount(&server)
                .await;
        }
    }

    let provider = mock_provider(&server, "main");
    let error = provider.list_databases(None).await.unwrap_err();
    assert!(error.to_string().contains("page token again"), "{error:?}");
    let database = Namespace::try_from(vec!["default"]).unwrap();
    let error = provider.list_tables(&database).await.unwrap_err();
    assert!(error.to_string().contains("page token again"), "{error:?}");
    assert_eq!(server.received_requests().await.unwrap().len(), 6);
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

fn unknown_type_table_json(name: &str, format: &str) -> serde_json::Value {
    serde_json::json!({
        "catalog_name": "main",
        "schema_name": "default",
        "name": name,
        "table_type": "MANAGED",
        "data_source_format": format,
        "storage_location": DELTA_TABLE_URI,
        "table_id": DELTA_TABLE_ID,
        "columns": [{
            "name": "id",
            "type_name": "LONG",
            "type_text": "bigint",
            "type_json": "{\"name\":\"id\",\"type\":\"long\",\"nullable\":true,\"metadata\":{}}",
            "position": 0,
            "nullable": true
        }, {
            "name": "area",
            "type_name": "GEOGRAPHY",
            "type_text": "geography(4326)",
            "type_json": "{\"name\":\"area\",\"type\":\"geography(4326)\",\"nullable\":true,\"metadata\":{}}",
            "position": 1,
            "nullable": true
        }, {
            "name": "day",
            "type_name": "DATE",
            "type_text": "date",
            "position": 2,
            "partition_index": 0,
            "nullable": true
        }]
    })
}

#[tokio::test]
#[expect(clippy::panic)]
async fn test_unknown_column_types_do_not_fail_delta_tables_and_table_lists() {
    let server = MockServer::start().await;
    for (name, format) in [("deltatable", "DELTA"), ("parquettable", "PARQUET")] {
        Mock::given(method("GET"))
            .and(path_regex(format!("^/tables/.*{name}$")))
            .respond_with(
                ResponseTemplate::new(200).set_body_json(unknown_type_table_json(name, format)),
            )
            .mount(&server)
            .await;
    }
    Mock::given(method("GET"))
        .and(path("/tables"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "tables": [
                unknown_type_table_json("deltatable", "DELTA"),
                unknown_type_table_json("parquettable", "PARQUET"),
                {
                    "catalog_name": "main",
                    "schema_name": "default",
                    "name": "futuretable",
                    "table_type": "FUTURE_TABLE_TYPE",
                    "data_source_format": "FUTURE_FORMAT",
                    "columns": [{"name": "id", "type_name": "INT", "type_text": "int"}]
                }
            ]
        })))
        .mount(&server)
        .await;

    let provider = mock_provider(&server, "main");
    let database = Namespace::try_from(vec!["default"]).unwrap();

    // The Delta table is resolved with the schema of its transaction log.
    let status = provider.get_table(&database, "deltatable").await.unwrap();
    let TableKind::Table {
        columns,
        format,
        partition_by,
        ..
    } = status.kind
    else {
        panic!("expected table status");
    };
    assert_eq!(format, "delta");
    assert!(columns.is_empty());
    assert_eq!(
        partition_by,
        identity_partition_fields(&["day".to_string()])
    );

    // The columns of other tables are required.
    let error = provider
        .get_table(&database, "parquettable")
        .await
        .unwrap_err();
    assert!(
        matches!(&error, CatalogError::NotSupported(message) if message.contains("GEOGRAPHY")),
        "unexpected error: {error:?}"
    );

    let tables = provider.list_tables(&database).await.unwrap();
    let tables = tables
        .into_iter()
        .map(|status| {
            let TableKind::Table {
                columns,
                format,
                properties,
                ..
            } = status.kind
            else {
                panic!("expected table status");
            };
            let table_type = get_property(&properties.into_iter().collect(), "table_type");
            (status.name, format, table_type, columns.len())
        })
        .collect::<Vec<_>>();
    assert_eq!(
        tables,
        vec![
            (
                "deltatable".to_string(),
                "delta".to_string(),
                Some("MANAGED".to_string()),
                0
            ),
            (
                "parquettable".to_string(),
                "parquet".to_string(),
                Some("MANAGED".to_string()),
                0
            ),
            (
                "futuretable".to_string(),
                "future_format".to_string(),
                Some("FUTURE_TABLE_TYPE".to_string()),
                1
            ),
        ]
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

#[tokio::test]
async fn test_only_managed_table_types_are_managed() {
    for (table_type, expected) in [
        ("MANAGED", false),
        ("MANAGED_SHALLOW_CLONE", false),
        ("EXTERNAL", true),
        ("EXTERNAL_SHALLOW_CLONE", true),
        ("FUTURE_TABLE_TYPE", true),
    ] {
        let server = MockServer::start().await;
        mount_existing_table(&server, table_type, "DELTA").await;
        let provider = mock_provider(&server, "main");
        let database = Namespace::try_from(vec!["default"]).unwrap();
        let status = provider.get_table(&database, "events").await.unwrap();
        assert!(
            matches!(status.kind, TableKind::Table { is_external, .. } if is_external == expected),
            "table type {table_type}"
        );
    }
}

#[tokio::test]
#[expect(clippy::panic)]
async fn test_views_and_other_objects_are_not_accessed_as_tables() {
    for table_type in [
        "VIEW",
        "MATERIALIZED_VIEW",
        "STREAMING_TABLE",
        "METRIC_VIEW",
        "FOREIGN",
    ] {
        let server = MockServer::start().await;
        // Such an object can have no data source format and no storage location.
        let object = serde_json::json!({
            "catalog_name": "main",
            "schema_name": "default",
            "name": "events",
            "table_type": table_type,
            "table_id": DELTA_TABLE_ID,
            "columns": [{"name": "id", "type_name": "LONG", "type_text": "bigint"}]
        });
        Mock::given(method("GET"))
            .and(path_regex("^/tables/"))
            .respond_with(ResponseTemplate::new(200).set_body_json(object.clone()))
            .mount(&server)
            .await;
        Mock::given(method("GET"))
            .and(path("/tables"))
            .respond_with(
                ResponseTemplate::new(200).set_body_json(serde_json::json!({"tables": [object]})),
            )
            .mount(&server)
            .await;

        let provider = mock_provider(&server, "main");
        let database = Namespace::try_from(vec!["default"]).unwrap();

        // The object is returned for the commands that only need its metadata
        // (e.g. checking whether it exists or describing it), and it is listed.
        let status = provider.get_table(&database, "events").await.unwrap();
        let tables = provider.list_tables(&database).await.unwrap();
        assert_eq!(tables.len(), 1);
        assert_eq!(tables[0].name, "events");
        assert_eq!(status.name, "events");
        let TableKind::Table {
            columns,
            properties,
            ..
        } = &status.kind
        else {
            panic!("expected table status");
        };
        assert_eq!(columns.len(), 1);
        assert_eq!(columns[0].name, "id");
        assert_eq!(
            get_property(&properties.iter().cloned().collect(), "table_type").as_deref(),
            Some(table_type)
        );

        // The object is not read or written as a table, and it does not get
        // commits from the catalog.
        let expected = format!(
            "Unity Catalog object main.default.events of type {table_type} cannot be read or written as a table"
        );
        for operation in [LakehouseOperation::Read, LakehouseOperation::Write] {
            let request = ResolveLakehouseTableRequest {
                catalog_table: vec![
                    "main".to_string(),
                    "default".to_string(),
                    "events".to_string(),
                ],
                operation,
                requested_format: None,
                options: vec![],
            };
            let error = provider
                .get_lakehouse_table(&database, "events", request.clone())
                .await
                .map(|_| ())
                .unwrap_err();
            assert!(
                matches!(&error, CatalogError::NotSupported(message) if *message == expected),
                "unexpected error: {error:?}"
            );
            let error = provider
                .resolve_lakehouse_table(&database, "events", &status, request)
                .await
                .map(|_| ())
                .unwrap_err();
            assert!(
                matches!(&error, CatalogError::NotSupported(message) if *message == expected),
                "unexpected error from resolve_lakehouse_table: {error:?}"
            );
        }
        // The commits of the object are not requested when it is looked up for them.
        let mut request = delta_ratified_commit_request(0, None);
        request.context.table_identity.table_id = None;
        let error = provider
            .get_delta_ratified_commits(&database, "events", request)
            .await
            .unwrap_err();
        assert!(
            matches!(&error, CatalogError::NotSupported(message) if *message == expected),
            "unexpected error: {error:?}"
        );

        // No Delta API request is made for the object, other than the requests that
        // learn which API the catalog has.
        assert_eq!(
            received_targets(&server).await,
            vec![
                "GET /tables/main.default.events",
                "GET /tables?catalog_name=main&schema_name=default",
                "GET /tables/main.default.events",
                "GET /tables/main.default.events",
                DELTA_CONFIG_TARGET,
                DELTA_TABLE_TARGET,
                "GET /tables/main.default.events",
            ],
            "table type {table_type}"
        );
    }
}

#[tokio::test]
async fn test_tables_are_accessed_with_catalog_commits() {
    let server = MockServer::start().await;
    mount_legacy_delta_table(&server).await;
    let provider = mock_provider(&server, "main");
    let database = Namespace::try_from(vec!["default"]).unwrap();
    let (_, resolved) = provider
        .get_lakehouse_table(
            &database,
            "events",
            ResolveLakehouseTableRequest {
                catalog_table: vec![
                    "main".to_string(),
                    "default".to_string(),
                    "events".to_string(),
                ],
                operation: LakehouseOperation::Read,
                requested_format: None,
                options: vec![],
            },
        )
        .await
        .unwrap();
    assert_eq!(
        resolved.execution.commit,
        sail_common_datafusion::catalog::CommitAuthority::DeltaRatifiedCommit
    );
    assert_eq!(
        resolved.execution.delta,
        Some(delta_catalog_state(
            DeltaCatalogManaged::Undetermined,
            None,
            true
        ))
    );
}

#[tokio::test]
async fn test_create_table_variant_column_depends_on_delta_api() {
    // (Delta REST API configuration status, type name, type text)
    for (status, type_name, type_json) in [
        (200, "VARIANT", Some(serde_json::json!("variant"))),
        (404, "STRUCT", None),
    ] {
        let server = MockServer::start().await;
        mount_delta_config(&server, ResponseTemplate::new(status)).await;
        Mock::given(method("POST"))
            .and(path("/tables"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "catalog_name": "main",
                "schema_name": "default",
                "name": "events",
                "table_type": "EXTERNAL",
                "data_source_format": "DELTA",
                "storage_location": DELTA_TABLE_URI,
                "columns": []
            })))
            .mount(&server)
            .await;

        let provider = mock_provider(&server, "main");
        let database = Namespace::try_from(vec!["default"]).unwrap();
        let column =
            |name: &str, data_type: DataType| sail_catalog::provider::CreateTableColumnOptions {
                metadata: Default::default(),
                name: name.to_string(),
                data_type,
                nullable: true,
                comment: None,
                default: None,
                generated_always_as: None,
                identity: None,
            };
        let mut options = managed_delta_create_options(vec![], false);
        options.is_external = true;
        options.columns = vec![column("id", DataType::Int64)];
        provider
            .create_table(&database, "events", options.clone())
            .await
            .unwrap();
        // The Delta REST API is only negotiated for the variant type.
        assert_eq!(received_targets(&server).await, vec!["POST /tables"]);

        let variant = crate::data_type::parse_simple_type_from_string("variant").unwrap();
        options.columns.push(column("v", variant));
        provider
            .create_table(&database, "events", options)
            .await
            .unwrap();
        let mut targets = vec![
            "POST /tables",
            "GET /delta/v1/config?catalog=main&protocol-versions=1.0",
        ];
        if status == 404 {
            // The table is loaded to learn that the server does not have the API.
            targets.push("GET /delta/v1/catalogs/main/schemas/default/tables/events");
        }
        targets.push("POST /tables");
        assert_eq!(received_targets(&server).await, targets, "status {status}");
        let bodies = received_json_bodies(&server, "/tables").await;
        let column = &bodies[1]["columns"][1];
        assert_eq!(column["type_name"], type_name, "status {status}");
        let field: serde_json::Value =
            serde_json::from_str(column["type_json"].as_str().unwrap()).unwrap();
        match type_json {
            Some(type_json) => {
                assert_eq!(column["type_text"], "variant");
                assert_eq!(field["type"], type_json);
            }
            None => assert_eq!(field["type"]["type"], "struct", "status {status}"),
        }
    }
}

#[tokio::test]
async fn test_get_table_preserves_variant_extension_for_top_level_and_nested_column_mapping()
-> CatalogResult<()> {
    let server = MockServer::start().await;
    let struct_type_json = serde_json::json!({
        "name": "s",
        "type": {
            "type": "struct",
            "fields": [{
                "name": "nv",
                "type": "variant",
                "nullable": true,
                "metadata": {}
            }]
        },
        "nullable": true,
        "metadata": {}
    })
    .to_string();
    let array_type_json = serde_json::json!({
        "name": "a",
        "type": {
            "type": "array",
            "elementType": "variant",
            "containsNull": true
        },
        "nullable": true,
        "metadata": {}
    })
    .to_string();
    let map_type_json = serde_json::json!({
        "name": "m",
        "type": {
            "type": "map",
            "keyType": "string",
            "valueType": "variant",
            "valueContainsNull": true
        },
        "nullable": true,
        "metadata": {}
    })
    .to_string();
    Mock::given(method("GET"))
        .and(path_regex("^/tables/"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "name": "nested_variants",
            "catalog_name": "main",
            "schema_name": "default",
            "table_type": "MANAGED",
            "data_source_format": "DELTA",
            "storage_location": DELTA_TABLE_URI,
            "table_id": DELTA_TABLE_ID,
            "properties": {
                "delta.columnMapping.mode": "name",
                "delta.feature.catalogManaged": "supported",
                "io.unitycatalog.tableId": DELTA_TABLE_ID
            },
            "columns": [
                {
                    "name": "v",
                    "type_name": "VARIANT",
                    "type_text": "variant",
                    "type_json": "{\"name\":\"v\",\"type\":\"variant\",\"nullable\":true,\"metadata\":{}}",
                    "nullable": true,
                    "position": 0
                },
                {
                    "name": "s",
                    "type_name": "STRUCT",
                    "type_text": "struct<nv:variant>",
                    "type_json": struct_type_json,
                    "nullable": true,
                    "position": 1
                },
                {
                    "name": "a",
                    "type_name": "ARRAY",
                    "type_text": "array<variant>",
                    "type_json": array_type_json,
                    "nullable": true,
                    "position": 2
                },
                {
                    "name": "m",
                    "type_name": "MAP",
                    "type_text": "map<string,variant>",
                    "type_json": map_type_json,
                    "nullable": true,
                    "position": 3
                }
            ]
        })))
        .mount(&server)
        .await;

    let provider = mock_provider(&server, "main");
    let database = Namespace::try_from(vec!["default"])?;
    let status = provider.get_table(&database, "nested_variants").await?;
    let TableKind::Table { columns, .. } = status.kind else {
        return Err(CatalogError::Internal("expected table status".to_string()));
    };
    assert_eq!(columns.len(), 4);

    let v_field = columns[0].field();
    assert!(
        sail_common_datafusion::variant::is_variant_arrow_field(&v_field),
        "top-level variant column missing extension metadata: {v_field:?}"
    );

    let DataType::Struct(s_fields) = columns[1].field().data_type().clone() else {
        return Err(CatalogError::Internal("expected struct column".to_string()));
    };
    assert!(
        sail_common_datafusion::variant::is_variant_arrow_field(s_fields[0].as_ref()),
        "struct<nv: variant> missing extension metadata: {:?}",
        s_fields[0]
    );

    let DataType::List(a_element) = columns[2].field().data_type().clone() else {
        return Err(CatalogError::Internal("expected array column".to_string()));
    };
    assert!(
        sail_common_datafusion::variant::is_variant_arrow_field(a_element.as_ref()),
        "array<variant> element missing extension metadata: {a_element:?}"
    );

    let DataType::Map(m_entries, _) = columns[3].field().data_type().clone() else {
        return Err(CatalogError::Internal("expected map column".to_string()));
    };
    let DataType::Struct(m_fields) = m_entries.data_type() else {
        return Err(CatalogError::Internal(
            "expected map entries struct".to_string(),
        ));
    };
    assert!(
        sail_common_datafusion::variant::is_variant_arrow_field(m_fields[1].as_ref()),
        "map<string, variant> value missing extension metadata: {:?}",
        m_fields[1]
    );
    Ok(())
}
