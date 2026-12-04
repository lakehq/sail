// SPDX-License-Identifier: Apache-2.0

use sail_catalog::error::{CatalogError, CatalogResult};
use sail_catalog::lakehouse::TableStorageCredentialsRequest;
use sail_catalog::provider::{CatalogProvider, Namespace};
use sail_common_datafusion::catalog::{
    S3Endpoint, StorageAccess, StorageCredential, TableStorageCredentials,
};
use wiremock::matchers::{method, path, path_regex, query_param};
use wiremock::{Mock, MockServer, ResponseTemplate};

use super::*;

async fn mount_table_credentials(server: &MockServer, operation: &str, response: ResponseTemplate) {
    Mock::given(method("GET"))
        .and(path(DELTA_CREDENTIALS_PATH))
        .and(query_param("operation", operation))
        .respond_with(response)
        .mount(server)
        .await;
}

async fn table_storage_credentials(
    operation: &str,
    access: StorageAccess,
    response: ResponseTemplate,
) -> CatalogResult<Option<TableStorageCredentials>> {
    let server = MockServer::start().await;
    mount_delta_config_ok(&server).await;
    mount_table_credentials(&server, operation, response).await;
    let provider = mock_provider(&server, "main");
    let database = Namespace::try_from(vec!["default"]).unwrap();
    provider
        .get_table_storage_credentials(&database, "events", storage_credentials_request(access))
        .await
}

#[tokio::test]
async fn test_table_storage_credentials_use_longest_matching_prefix() {
    let response = serde_json::json!({
        "storage-credentials": [
            {
                "prefix": "s3://bucket",
                "operation": "READ",
                "expiration-time-ms": 1,
                "config": {"s3.access-key-id": "bucket-key", "s3.secret-access-key": "x"}
            },
            {
                "prefix": format!("{DELTA_TABLE_URI}/"),
                "operation": "READ",
                "expiration-time-ms": 1_800_000_000_000_i64,
                "config": {
                    "s3.access-key-id": "table-key",
                    "s3.secret-access-key": "table-secret",
                    "s3.session-token": "table-token",
                    "azure.sas-token": null,
                    "gcs.oauth-token": null
                }
            },
            {
                // The prefix is not a parent directory of the table location.
                "prefix": "s3://bucket/tables/8a1b",
                "operation": "READ",
                "expiration-time-ms": 2,
                "config": {"s3.access-key-id": "other-key", "s3.secret-access-key": "x"}
            },
            {
                "prefix": format!("{DELTA_TABLE_URI}/_delta_log"),
                "operation": "READ",
                "expiration-time-ms": 3,
                "config": {"s3.access-key-id": "log-key", "s3.secret-access-key": "x"}
            }
        ]
    });
    let credentials = table_storage_credentials(
        "READ",
        StorageAccess::Read,
        ResponseTemplate::new(200).set_body_json(response),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(
        credentials,
        TableStorageCredentials {
            credential: StorageCredential::S3 {
                access_key_id: "table-key".to_string(),
                secret_access_key: "table-secret".to_string(),
                session_token: Some("table-token".to_string()),
                endpoint: None,
            },
            expires_at_ms: Some(1_800_000_000_000),
            access: sail_common_datafusion::catalog::StorageAccess::Read,
        }
    );
    let debug = format!("{credentials:?}");
    assert!(!debug.contains("table-"), "{debug}");
}

#[tokio::test]
async fn test_table_storage_credentials_for_each_storage_and_access() {
    for (config, expected) in [
        (
            serde_json::json!({"s3.access-key-id": "key", "s3.secret-access-key": "secret"}),
            StorageCredential::S3 {
                access_key_id: "key".to_string(),
                secret_access_key: "secret".to_string(),
                session_token: None,
                endpoint: None,
            },
        ),
        // The region alone does not mark an S3-compatible storage.
        (
            serde_json::json!({
                "s3.access-key-id": "key", "s3.secret-access-key": "secret",
                "s3.session-token": "token", "client.region": "us-east-1"
            }),
            StorageCredential::S3 {
                access_key_id: "key".to_string(),
                secret_access_key: "secret".to_string(),
                session_token: Some("token".to_string()),
                endpoint: None,
            },
        ),
        (
            serde_json::json!({"azure.sas-token": "sv=1&sig=abc"}),
            StorageCredential::AzureSas {
                token: "sv=1&sig=abc".to_string(),
            },
        ),
        (
            serde_json::json!({"gcs.oauth-token": "token"}),
            StorageCredential::GcsOauth {
                token: "token".to_string(),
            },
        ),
    ] {
        let response = serde_json::json!({
            "storage-credentials": [{
                "prefix": DELTA_TABLE_URI,
                "operation": "READ_WRITE",
                "config": config
            }]
        });
        let credentials = table_storage_credentials(
            "READ_WRITE",
            StorageAccess::ReadWrite,
            ResponseTemplate::new(200).set_body_json(response),
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(credentials.credential, expected);
        assert_eq!(credentials.expires_at_ms, None);
    }
}

#[tokio::test]
async fn test_table_storage_credentials_not_issued() {
    // The server issues no credential that the client can use for the location.
    for response in [
        serde_json::json!({"storage-credentials": []}),
        serde_json::json!({}),
        serde_json::json!({"storage-credentials": [{
            "prefix": DELTA_TABLE_URI, "operation": "READ", "config": {}
        }]}),
        serde_json::json!({"storage-credentials": [{
            "prefix": DELTA_TABLE_URI, "operation": "READ",
            "config": {"s3.access-key-id": "key", "s3.secret-access-key": null}
        }]}),
    ] {
        let credentials = table_storage_credentials(
            "READ",
            StorageAccess::Read,
            ResponseTemplate::new(200).set_body_json(response),
        )
        .await
        .unwrap();
        assert_eq!(credentials, None);
    }
    // The server issues credentials, but none for the location, which is reported
    // with the locations that the credentials are for. A credential for an
    // S3-compatible storage that does not cover the location is not selected either.
    for config in [
        serde_json::json!({"gcs.oauth-token": "secret-token"}),
        serde_json::json!({"s3.endpoint": "https://minio.example.com:9000"}),
    ] {
        let response = serde_json::json!({"storage-credentials": [{
            "prefix": "s3://bucket/other", "operation": "READ", "config": config
        }]});
        let result = table_storage_credentials(
            "READ",
            StorageAccess::Read,
            ResponseTemplate::new(200).set_body_json(response),
        )
        .await;
        assert!(
            matches!(&result, Err(CatalogError::CredentialUnavailable(message))
                if message.contains("s3://bucket/other")
                    && message.contains(DELTA_TABLE_URI)
                    && !message.contains("secret-token")),
            "{result:?}"
        );
    }
    // The credential for the location is for an S3-compatible storage, and its
    // endpoint is not an HTTP URL, or it has a part of the keys only. The request fails,
    // so that the location is not accessed with the credentials of the environment,
    // whose requests go to AWS S3.
    for config in [
        serde_json::json!({
            "s3.access-key-id": "key", "s3.secret-access-key": "secret",
            "s3.endpoint": "minio.example.com:9000"
        }),
        serde_json::json!({"s3.endpoint": "s3://bucket"}),
        serde_json::json!({
            "s3.access-key-id": "key", "s3.secret-access-key": "secret",
            "s3.endpoint": "https://user:secret@minio.example.com:9000"
        }),
        serde_json::json!({
            "s3.access-key-id": "key", "s3.secret-access-key": "secret",
            "s3.endpoint": "https://user@minio.example.com:9000"
        }),
        serde_json::json!({
            "s3.access-key-id": "key", "s3.secret-access-key": "secret",
            "s3.endpoint": "https://minio.example.com:9000?secret=1"
        }),
        serde_json::json!({
            "s3.access-key-id": "key", "s3.secret-access-key": "secret",
            "s3.endpoint": "https://minio.example.com:9000#secret"
        }),
        serde_json::json!({
            "s3.access-key-id": "key", "s3.endpoint": "https://minio.example.com:9000"
        }),
        serde_json::json!({
            "s3.secret-access-key": "secret", "s3.endpoint": "https://minio.example.com:9000"
        }),
        serde_json::json!({
            "s3.session-token": "secret", "s3.endpoint": "https://minio.example.com:9000"
        }),
    ] {
        let response = serde_json::json!({"storage-credentials": [
            {"prefix": "s3://bucket", "operation": "READ", "config": {
                "s3.access-key-id": "key", "s3.secret-access-key": "secret"
            }},
            {"prefix": DELTA_TABLE_URI, "operation": "READ", "config": config},
        ]});
        let error = table_storage_credentials(
            "READ",
            StorageAccess::Read,
            ResponseTemplate::new(200).set_body_json(response),
        )
        .await
        .unwrap_err();
        assert!(matches!(error, CatalogError::NotSupported(_)), "{error:?}");
        let message = error.to_string();
        assert!(message.contains("s3.endpoint"), "{message}");
        assert!(!message.contains("secret"), "{message}");
    }
}

/// A credential for an S3-compatible storage has the endpoint and the region of the
/// storage, with a session, with a key pair, or without keys. Its expiration time is
/// kept for a session only, since it is the time to ask again otherwise.
#[tokio::test]
async fn test_table_storage_credentials_for_s3_compatible_storage() {
    let endpoint = |url: &str, region: Option<&str>| S3Endpoint {
        url: url.to_string(),
        region: region.map(|x| x.to_string()),
        path_style_access: None,
    };
    let keys = |session_token: Option<&str>, endpoint| StorageCredential::S3 {
        access_key_id: "key".to_string(),
        secret_access_key: "secret".to_string(),
        session_token: session_token.map(|x| x.to_string()),
        endpoint: Some(endpoint),
    };
    for (config, expected, expires_at_ms) in [
        (
            serde_json::json!({
                "s3.access-key-id": "key", "s3.secret-access-key": "secret",
                "s3.session-token": "token",
                "s3.endpoint": "https://minio.example.com:9000", "client.region": "eu-west-1"
            }),
            keys(
                Some("token"),
                endpoint("https://minio.example.com:9000", Some("eu-west-1")),
            ),
            Some(1_800_000_000_000),
        ),
        (
            serde_json::json!({
                "s3.access-key-id": "key", "s3.secret-access-key": "secret",
                "s3.endpoint": "http://10.0.0.1:9000", "client.region": "us-east-1"
            }),
            keys(None, endpoint("http://10.0.0.1:9000", Some("us-east-1"))),
            None,
        ),
        (
            serde_json::json!({
                "s3.endpoint": "https://minio.example.com:9000", "client.region": "us-east-1",
                "s3.access-key-id": null, "azure.sas-token": null
            }),
            StorageCredential::S3Environment {
                endpoint: endpoint("https://minio.example.com:9000", Some("us-east-1")),
            },
            None,
        ),
        (
            serde_json::json!({"s3.endpoint": "https://minio.example.com:9000"}),
            StorageCredential::S3Environment {
                endpoint: endpoint("https://minio.example.com:9000", None),
            },
            None,
        ),
    ] {
        // A credential for AWS S3 that covers the location less is not selected.
        let response = serde_json::json!({"storage-credentials": [
            {"prefix": "s3://bucket", "operation": "READ", "config": {
                "s3.access-key-id": "key", "s3.secret-access-key": "secret"
            }},
            {
                "prefix": DELTA_TABLE_URI, "operation": "READ",
                "expiration-time-ms": 1_800_000_000_000_i64, "config": config
            },
        ]});
        let credentials = table_storage_credentials(
            "READ",
            StorageAccess::Read,
            ResponseTemplate::new(200).set_body_json(response),
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(credentials.credential, expected);
        assert_eq!(credentials.expires_at_ms, expires_at_ms);
        let debug = format!("{credentials:?}");
        assert!(
            !debug.contains("secret") && !debug.contains("token"),
            "{debug}"
        );
    }
}

/// An answer that the server issues no credentials has the reason of the server, which
/// can be that the server has no credentials for the storage, or that it refuses the
/// client or the table.
#[tokio::test]
async fn test_table_storage_credentials_not_issued_have_the_answer_of_the_server() {
    for (status, body, expected) in [
        (
            400,
            serde_json::json!({"error": {
                "message": "The UC Delta API requires clients to identify the calling \
                            application in the User-Agent header.",
                "type": "BadRequestException", "code": 400
            }}),
            "requires clients to identify the calling application",
        ),
        (
            400,
            serde_json::json!({"error": {
                "message": "S3 bucket configuration not found.",
                "type": "InvalidParameterValueException", "code": 400
            }}),
            "S3 bucket configuration not found.",
        ),
        (
            404,
            serde_json::json!({"error": {
                "message": "Table not found", "type": "NoSuchTableException", "code": 404
            }}),
            "Table not found",
        ),
        (
            501,
            serde_json::json!({"error": {
                "message": "Storage credential for GCP is not supported yet.",
                "type": "NotImplementedException", "code": 501
            }}),
            "not supported yet",
        ),
        // The answer of a server in the form of the legacy API.
        (
            400,
            serde_json::json!({
                "error_code": "EXTERNAL_ACCESS_NOT_ALLOWED_FOR_TABLE",
                "message": "External access is not allowed for the table kind."
            }),
            "External access is not allowed for the table kind.",
        ),
    ] {
        for (operation, access) in [
            ("READ", StorageAccess::Read),
            ("READ_WRITE", StorageAccess::ReadWrite),
        ] {
            let result = table_storage_credentials(
                operation,
                access,
                ResponseTemplate::new(status).set_body_json(&body),
            )
            .await;
            assert!(
                matches!(&result, Err(CatalogError::CredentialUnavailable(message))
                    if message.contains("main.default.events")
                        && message.contains(&format!("HTTP {status}"))
                        && message.contains(expected)),
                "status {status} {operation}: {result:?}"
            );
        }
    }
}

#[tokio::test]
async fn test_table_storage_credentials_errors() {
    let error = |status: u16| {
        ResponseTemplate::new(status).set_body_json(serde_json::json!({
            "error": {"message": "no EXTERNAL USE SCHEMA", "type": "X", "code": status}
        }))
    };
    let result =
        table_storage_credentials("READ_WRITE", StorageAccess::ReadWrite, error(403)).await;
    assert!(
        matches!(&result, Err(CatalogError::Forbidden(message))
            if message.contains("main.default.events")
                && message.contains("no EXTERNAL USE SCHEMA")),
        "{result:?}"
    );
    let result = table_storage_credentials("READ", StorageAccess::Read, error(401)).await;
    assert!(
        matches!(result, Err(CatalogError::Unauthorized(_))),
        "{result:?}"
    );
    // A token that the server does not accept is answered outside the Delta REST API,
    // with a number as the error code.
    let result = table_storage_credentials(
        "READ",
        StorageAccess::Read,
        ResponseTemplate::new(403).set_body_json(
            serde_json::json!({"error_code": 403, "message": "Invalid access token."}),
        ),
    )
    .await;
    assert!(
        matches!(&result, Err(CatalogError::Forbidden(message))
            if message.contains("Invalid access token.")),
        "{result:?}"
    );
    // A gateway that gives up answers with an error code and no message.
    let result = table_storage_credentials(
        "READ",
        StorageAccess::Read,
        ResponseTemplate::new(504)
            .set_body_json(serde_json::json!({"error_code": "DEADLINE_EXCEEDED", "details": []})),
    )
    .await;
    assert!(
        matches!(&result, Err(CatalogError::External(message))
            if message.contains("DEADLINE_EXCEEDED")),
        "{result:?}"
    );
    let result = table_storage_credentials("READ", StorageAccess::Read, error(500)).await;
    assert!(
        matches!(result, Err(CatalogError::External(_))),
        "{result:?}"
    );

    // A response that is not understood is not reported, since it can contain credentials.
    let response = serde_json::json!({
        "storage-credentials": [{
            "prefix": DELTA_TABLE_URI,
            "operation": "READ",
            "expiration-time-ms": "soon",
            "config": {"s3.access-key-id": "leaked-key", "s3.secret-access-key": 5}
        }]
    });
    let result = table_storage_credentials(
        "READ",
        StorageAccess::Read,
        ResponseTemplate::new(200).set_body_json(response),
    )
    .await;
    // A successful status with an invalid body is not a refusal of the server.
    let message = format!("{result:?}");
    assert!(result.is_err(), "{message}");
    assert!(
        !message.contains("leaked-key") && !message.contains("soon"),
        "{message}"
    );
}

#[tokio::test]
async fn test_table_storage_credentials_are_not_requested_from_legacy_servers() {
    let server = MockServer::start().await;
    mount_delta_config(&server, ResponseTemplate::new(404)).await;
    let provider = mock_provider(&server, "main");
    let database = Namespace::try_from(vec!["default"]).unwrap();
    let credentials = provider
        .get_table_storage_credentials(
            &database,
            "events",
            storage_credentials_request(StorageAccess::Read),
        )
        .await
        .unwrap();
    assert_eq!(credentials, None);
    let targets = received_targets(&server).await;
    assert!(
        !targets.iter().any(|target| target.contains("credentials")),
        "{targets:?}"
    );
}

#[tokio::test]
async fn test_table_storage_credentials_fail_when_the_delta_api_configuration_is_unknown() {
    for status in [401, 403, 429, 503] {
        let server = MockServer::start().await;
        mount_delta_config(&server, ResponseTemplate::new(status)).await;
        let provider = mock_provider(&server, "main");
        let database = Namespace::try_from(vec!["default"]).unwrap();
        let request = || storage_credentials_request(StorageAccess::Read);
        // The failure is not an answer that the catalog does not issue credentials,
        // and a refusal is reported as a refusal.
        let result = provider
            .get_table_storage_credentials(&database, "events", request())
            .await;
        assert!(
            matches!(
                (status, &result),
                (401, Err(CatalogError::Unauthorized(message)))
                    | (403, Err(CatalogError::Forbidden(message)))
                    | (429 | 503, Err(CatalogError::External(message)))
                    if message.contains("main") && message.contains(&status.to_string())
            ),
            "status {status}: {result:?}"
        );
        let targets = received_targets(&server).await;
        assert!(
            !targets.iter().any(|target| target.contains("credentials")),
            "status {status}: {targets:?}"
        );

        // The credentials are issued once the server answers.
        server.reset().await;
        mount_delta_config_ok(&server).await;
        let response = serde_json::json!({
            "storage-credentials": [{
                "prefix": DELTA_TABLE_URI,
                "operation": "READ",
                "config": {"gcs.oauth-token": "token"}
            }]
        });
        mount_table_credentials(
            &server,
            "READ",
            ResponseTemplate::new(200).set_body_json(response),
        )
        .await;
        let credentials = provider
            .get_table_storage_credentials(&database, "events", request())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            credentials.credential,
            StorageCredential::GcsOauth {
                token: "token".to_string()
            },
            "status {status}"
        );
    }
}

#[tokio::test]
async fn test_staging_table_storage_credentials() {
    let server = MockServer::start().await;
    mount_delta_config_ok(&server).await;
    mount_delta_staging_table(&server, delta_staging_table_json()).await;
    mount_legacy_delta_table(&server).await;
    Mock::given(method("GET"))
        // The table ID is percent-encoded in the request path.
        .and(path_regex("^/delta/v1/staging-tables/[^/]+/credentials$"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "storage-credentials": [{
                "prefix": DELTA_TABLE_URI,
                "operation": "READ_WRITE",
                "expiration-time-ms": 5,
                "config": {"gcs.oauth-token": "staging-token"}
            }]
        })))
        .mount(&server)
        .await;
    mount_table_credentials(
        &server,
        "READ",
        ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "storage-credentials": [{
                "prefix": DELTA_TABLE_URI,
                "operation": "READ",
                "expiration-time-ms": 6,
                "config": {"gcs.oauth-token": "table-token"}
            }]
        })),
    )
    .await;
    Mock::given(method("POST"))
        .and(path(DELTA_TABLES_PATH))
        .respond_with(
            ResponseTemplate::new(200).set_body_json(delta_load_table_json(
                DELTA_TABLE_ID,
                None,
                Some(0),
            )),
        )
        .mount(&server)
        .await;

    let provider = mock_provider(&server, "main");
    let database = Namespace::try_from(vec!["default"]).unwrap();
    let token = async |provider: &UnityCatalogProvider, staging_table_id: Option<String>| {
        let mut request = storage_credentials_request(StorageAccess::Read);
        request.staging_table_id = staging_table_id;
        let credentials = provider
            .get_table_storage_credentials(&database, "events", request)
            .await
            .unwrap()
            .unwrap();
        match credentials.credential {
            StorageCredential::GcsOauth { token } => token,
            other => format!("{other:?}"),
        }
    };

    // Without a staging table ID, table credentials are requested.
    assert_eq!(token(&provider, None).await, "table-token");
    let plan = provider
        .plan_lakehouse_create(
            &database,
            "events",
            lakehouse_create_request(managed_delta_create_options(vec![], false)),
        )
        .await
        .unwrap();
    assert_eq!(plan.table.status.location.as_deref(), Some(DELTA_TABLE_URI));
    let staging_table_id = plan
        .staged
        .as_ref()
        .and_then(|s| s.staging_table_id.clone());
    assert_eq!(staging_table_id.as_deref(), Some(DELTA_TABLE_ID));
    // With the staging table ID from the plan, staging table credentials are requested.
    assert_eq!(
        token(&provider, staging_table_id.clone()).await,
        "staging-token"
    );
    let staging_target = format!("GET /delta/v1/staging-tables/{DELTA_TABLE_ID}/credentials");
    assert!(received_targets(&server).await.contains(&staging_target));
    provider
        .create_staged_delta_table(
            &database,
            "events",
            plan.table.status.location.clone(),
            None,
            vec![],
            staging_table_id.as_deref(),
            &delta_create_commit(),
        )
        .await
        .unwrap();
    // Subsequent requests without staging_table_id use table credentials (no leaked state).
    assert_eq!(token(&provider, None).await, "table-token");
}

#[tokio::test]
async fn test_table_storage_credentials_follow_the_operation() {
    let entry = |operation: Option<&str>, key: &str| {
        let mut entry = serde_json::json!({
            "prefix": DELTA_TABLE_URI,
            "expiration-time-ms": 1,
            "config": {"gcs.oauth-token": key}
        });
        if let Some(operation) = operation {
            entry["operation"] = operation.into();
        }
        entry
    };
    let token = async |operation: &str, access, entries: Vec<serde_json::Value>| {
        let response = serde_json::json!({ "storage-credentials": entries });
        let credentials = table_storage_credentials(
            operation,
            access,
            ResponseTemplate::new(200).set_body_json(response),
        )
        .await
        .unwrap();
        credentials.map(|x| match x.credential {
            StorageCredential::GcsOauth { token } => token,
            other => format!("{other:?}"),
        })
    };
    let both = || {
        vec![
            entry(Some("READ_WRITE"), "write-key"),
            entry(Some("READ"), "read-key"),
            entry(Some("READ_WRITE"), "write-key"),
        ]
    };
    // The credential issued for exactly the access is preferred.
    assert_eq!(
        token("READ", StorageAccess::Read, both()).await.as_deref(),
        Some("read-key")
    );
    assert_eq!(
        token("READ_WRITE", StorageAccess::ReadWrite, both())
            .await
            .as_deref(),
        Some("write-key")
    );
    // A credential for reading and writing can be used for reading, but not the reverse.
    assert_eq!(
        token(
            "READ",
            StorageAccess::Read,
            vec![entry(Some("READ_WRITE"), "w")]
        )
        .await
        .as_deref(),
        Some("w")
    );
    for operation in [Some("READ"), Some("WRITE")] {
        assert_eq!(
            token(
                "READ_WRITE",
                StorageAccess::ReadWrite,
                vec![entry(operation, "x")]
            )
            .await,
            None
        );
    }
    // A credential without an operation is used for the requested access.
    assert_eq!(
        token(
            "READ_WRITE",
            StorageAccess::ReadWrite,
            vec![entry(None, "any")]
        )
        .await
        .as_deref(),
        Some("any")
    );
    // A longer prefix is preferred over the operation.
    let mut table = entry(Some("READ_WRITE"), "table-key");
    table["prefix"] = format!("{DELTA_TABLE_URI}/").into();
    let mut bucket = entry(Some("READ"), "bucket-key");
    bucket["prefix"] = "s3://bucket".into();
    assert_eq!(
        token("READ", StorageAccess::Read, vec![bucket, table])
            .await
            .as_deref(),
        Some("table-key")
    );
}

/// The credentials that the server returns with the staging table are carried on
/// `StagedTableCreate.initial_credentials`, avoiding an extra HTTP request, while
/// subsequent refreshes pass `staging_table_id`.
#[tokio::test]
async fn test_staging_table_response_credentials_are_used_first() {
    let server = MockServer::start().await;
    mount_delta_config_ok(&server).await;
    let mut staging = delta_staging_table_json();
    staging["storage-credentials"] = serde_json::json!([{
        "prefix": DELTA_TABLE_URI,
        "operation": "READ_WRITE",
        "expiration-time-ms": 4,
        "config": {"gcs.oauth-token": "response-token"}
    }]);
    mount_delta_staging_table(&server, staging).await;
    mount_legacy_delta_table(&server).await;
    Mock::given(method("GET"))
        .and(path_regex("^/delta/v1/staging-tables/[^/]+/credentials$"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "storage-credentials": [{
                "prefix": DELTA_TABLE_URI,
                "operation": "READ_WRITE",
                "expiration-time-ms": 5,
                "config": {"gcs.oauth-token": "staging-token"}
            }]
        })))
        .mount(&server)
        .await;
    let provider = mock_provider(&server, "main");
    let database = Namespace::try_from(vec!["default"]).unwrap();
    let plan = provider
        .plan_lakehouse_create(
            &database,
            "events",
            lakehouse_create_request(managed_delta_create_options(vec![], false)),
        )
        .await
        .unwrap();
    let staged = plan.staged.unwrap();
    assert_eq!(staged.staging_table_id.as_deref(), Some(DELTA_TABLE_ID));
    assert_eq!(
        staged.initial_credentials,
        Some(TableStorageCredentials {
            credential: StorageCredential::GcsOauth {
                token: "response-token".to_string(),
            },
            expires_at_ms: Some(4),
            access: StorageAccess::ReadWrite,
        })
    );
    // Refreshing with `staging_table_id` calls the staging-table credentials endpoint.
    let staging_target = format!("GET /delta/v1/staging-tables/{DELTA_TABLE_ID}/credentials");
    for (access, requests) in [(StorageAccess::ReadWrite, 1), (StorageAccess::Read, 2)] {
        let mut request = storage_credentials_request(access);
        request.staging_table_id = staged.staging_table_id.clone();
        let credentials = provider
            .get_table_storage_credentials(&database, "events", request)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            credentials.credential,
            StorageCredential::GcsOauth {
                token: "staging-token".to_string()
            }
        );
        let targets = received_targets(&server).await;
        assert_eq!(
            targets.iter().filter(|x| **x == staging_target).count(),
            requests,
            "{targets:?}"
        );
    }
}

#[tokio::test]
async fn test_staging_table_storage_credentials_are_stateless_after_failed_create() {
    let server = MockServer::start().await;
    mount_delta_config_ok(&server).await;
    mount_delta_staging_table(&server, delta_staging_table_json()).await;
    mount_legacy_delta_table(&server).await;
    Mock::given(method("GET"))
        .and(path_regex("^/delta/v1/staging-tables/[^/]+/credentials$"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "storage-credentials": [{
                "prefix": DELTA_TABLE_URI,
                "operation": "READ_WRITE",
                "expiration-time-ms": 5,
                "config": {"gcs.oauth-token": "staging-token"}
            }]
        })))
        .mount(&server)
        .await;
    mount_table_credentials(
        &server,
        "READ_WRITE",
        ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "storage-credentials": [{
                "prefix": DELTA_TABLE_URI,
                "operation": "READ_WRITE",
                "expiration-time-ms": 6,
                "config": {"gcs.oauth-token": "table-token"}
            }]
        })),
    )
    .await;
    Mock::given(method("POST"))
        .and(path(DELTA_TABLES_PATH))
        .respond_with(ResponseTemplate::new(400).set_body_json(serde_json::json!({
            "error": {"message": "invalid commit", "type": "BadRequestException", "code": 400}
        })))
        .mount(&server)
        .await;

    let provider = mock_provider(&server, "main");
    let database = Namespace::try_from(vec!["default"]).unwrap();
    let token = async |provider: &UnityCatalogProvider, staging_table_id: Option<String>| {
        let mut request = storage_credentials_request(StorageAccess::ReadWrite);
        request.staging_table_id = staging_table_id;
        let credentials = provider
            .get_table_storage_credentials(&database, "events", request)
            .await
            .unwrap()
            .unwrap();
        match credentials.credential {
            StorageCredential::GcsOauth { token } => token,
            other => format!("{other:?}"),
        }
    };
    let plan = provider
        .plan_lakehouse_create(
            &database,
            "events",
            lakehouse_create_request(managed_delta_create_options(vec![], false)),
        )
        .await
        .unwrap();
    let staging_table_id = plan
        .staged
        .as_ref()
        .and_then(|s| s.staging_table_id.clone());
    assert_eq!(
        token(&provider, staging_table_id.clone()).await,
        "staging-token"
    );
    let result = provider
        .create_staged_delta_table(
            &database,
            "events",
            plan.table.status.location.clone(),
            None,
            vec![],
            staging_table_id.as_deref(),
            &delta_create_commit(),
        )
        .await;
    assert!(result.is_err(), "{result:?}");
    // Because staging IDs are not stored on the provider, normal requests use table credentials.
    assert_eq!(token(&provider, None).await, "table-token");
}

/// The error that a server returns for a request whose `User-Agent` header it does
/// not accept.
fn refused_user_agent_response() -> ResponseTemplate {
    ResponseTemplate::new(400).set_body_json(serde_json::json!({"error": {
        "message": "The UC Delta API requires clients to identify the calling application \
                    in the User-Agent header. The provided User-Agent 'Sail/0.7.3' is \
                    insufficient.",
        "type": "BadRequestException",
        "code": 400
    }}))
}

/// Another error with the same status and the same error type.
fn other_bad_request_response() -> ResponseTemplate {
    ResponseTemplate::new(400).set_body_json(serde_json::json!({"error": {
        "message": "The request is missing the required field 'name'.",
        "type": "BadRequestException",
        "code": 400
    }}))
}

/// Sends each request that Databricks refuses by the `User-Agent` header to a server
/// that answers all of them with the response, and returns the errors by the request.
async fn write_request_errors(response: ResponseTemplate) -> Vec<(&'static str, CatalogError)> {
    let server = MockServer::start().await;
    mount_delta_config_ok(&server).await;
    mount_legacy_delta_table(&server).await;
    mount_table_credentials(&server, "READ_WRITE", response.clone()).await;
    Mock::given(method("GET"))
        .and(path_regex("^/delta/v1/staging-tables/[^/]+/credentials$"))
        .respond_with(response.clone())
        .mount(&server)
        .await;
    for path_of_request in [DELTA_STAGING_PATH, DELTA_TABLES_PATH, DELTA_TABLE_PATH] {
        Mock::given(method("POST"))
            .and(path(path_of_request))
            .respond_with(response.clone())
            .mount(&server)
            .await;
    }
    let database = Namespace::try_from(vec!["default"]).unwrap();
    let mut errors = vec![];

    let provider = mock_provider(&server, "main");
    let request = storage_credentials_request(StorageAccess::ReadWrite);
    let error = provider
        .get_table_storage_credentials(&database, "events", request)
        .await
        .unwrap_err();
    errors.push(("table credentials", error));

    let options = managed_delta_create_options(vec![], false);
    let error = provider
        .plan_lakehouse_create(&database, "new_events", lakehouse_create_request(options))
        .await
        .unwrap_err();
    errors.push(("create staging table", error));

    let error = provider
        .create_table(&database, "events", staged_delta_create_options())
        .await
        .unwrap_err();
    errors.push(("create table", error));

    let commit = delta_commit_request(legacy_delta_commit(5));
    let error = provider
        .commit_delta_table(&database, "events", commit)
        .await
        .unwrap_err();
    errors.push(("commit", error));

    let mut request = storage_credentials_request(StorageAccess::ReadWrite);
    request.staging_table_id = Some(DELTA_TABLE_ID.to_string());
    let error = provider
        .get_table_storage_credentials(&database, "events", request)
        .await
        .unwrap_err();
    errors.push(("staging table credentials", error));

    let targets = received_targets(&server).await;
    for target in [
        format!("GET {DELTA_CREDENTIALS_PATH}?operation=READ_WRITE"),
        format!("POST {DELTA_STAGING_PATH}"),
        format!("POST {DELTA_TABLES_PATH}"),
        format!("POST {DELTA_TABLE_PATH}"),
        format!("GET /delta/v1/staging-tables/{DELTA_TABLE_ID}/credentials"),
    ] {
        assert!(targets.contains(&target), "{target}: {targets:?}");
    }
    errors
}

/// The error of a request that the server refuses by the `User-Agent` header says which
/// option to set and where it is documented, and has the answer of the server.
#[tokio::test]
async fn test_refused_user_agent_error_names_the_option_and_the_documentation() {
    let errors = write_request_errors(refused_user_agent_response()).await;
    assert_eq!(errors.len(), 5);
    for (request, error) in errors {
        let message = error.to_string();
        for expected in [
            "Unity Catalog rejected the `User-Agent` header that Sail sent.",
            "Set the `user_agent` option of the catalog to a value that the server accepts",
            "https://docs.lakesail.com/sail/latest/guide/catalog/unity.html#user-agent",
            "The provided User-Agent 'Sail/0.7.3' is insufficient.",
        ] {
            assert!(message.contains(expected), "{request}: {message}");
        }
        assert!(
            match request {
                "table credentials" | "staging table credentials" =>
                    matches!(error, CatalogError::CredentialUnavailable(_)),
                _ => matches!(error, CatalogError::InvalidArgument(_)),
            },
            "{request}: {error:?}"
        );
    }
}

/// Another request that the server answers with the same status has no such hint.
#[tokio::test]
async fn test_other_bad_request_error_does_not_name_the_user_agent() {
    let errors = write_request_errors(other_bad_request_response()).await;
    assert_eq!(errors.len(), 5);
    for (request, error) in errors {
        let message = error.to_string();
        assert!(
            message.contains("The request is missing the required field 'name'."),
            "{request}: {message}"
        );
        assert!(
            !message.to_ascii_lowercase().contains("user-agent") && !message.contains("user_agent"),
            "{request}: {message}"
        );
    }
}

/// Equivalent cloud storage schemes (`s3a`/`s3n` vs `s3`, `abfss` vs `abfs`) match
/// vended credential prefixes cleanly.
#[tokio::test]
async fn test_table_storage_credentials_normalizes_s3a_and_abfss_schemes() {
    for (table_location, credential_prefix, config, expected) in [
        (
            "s3a://bucket/tables/8a1b9c3e/",
            "s3://bucket/tables",
            serde_json::json!({
                "s3.access-key-id": "ak",
                "s3.secret-access-key": "sk",
                "s3.session-token": "st"
            }),
            StorageCredential::S3 {
                access_key_id: "ak".to_string(),
                secret_access_key: "sk".to_string(),
                session_token: Some("st".to_string()),
                endpoint: None,
            },
        ),
        (
            "abfss://container@account.dfs.core.windows.net/tables/events",
            "abfs://container@account.dfs.core.windows.net/tables",
            serde_json::json!({"azure.sas-token": "sv=2024&sig=abc"}),
            StorageCredential::AzureSas {
                token: "sv=2024&sig=abc".to_string(),
            },
        ),
        (
            "S3A://MyBucket/tables/8a1b9c3e/",
            "s3://MyBucket/tables",
            serde_json::json!({
                "s3.access-key-id": "ak",
                "s3.secret-access-key": "sk"
            }),
            StorageCredential::S3 {
                access_key_id: "ak".to_string(),
                secret_access_key: "sk".to_string(),
                session_token: None,
                endpoint: None,
            },
        ),
        (
            "gcs://mygcsbucket/tables/events",
            "gs://mygcsbucket/tables",
            serde_json::json!({"gcs.oauth-token": "ya29.gcs-tok"}),
            StorageCredential::GcsOauth {
                token: "ya29.gcs-tok".to_string(),
            },
        ),
    ] {
        let server = MockServer::start().await;
        mount_delta_config_ok(&server).await;
        mount_table_credentials(
            &server,
            "READ",
            ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "storage-credentials": [{
                    "prefix": credential_prefix,
                    "operation": "READ",
                    "expiration-time-ms": 10,
                    "config": config
                }]
            })),
        )
        .await;
        let provider = mock_provider(&server, "main");
        let database = Namespace::try_from(vec!["default"]).unwrap();
        let creds = provider
            .get_table_storage_credentials(
                &database,
                "events",
                TableStorageCredentialsRequest {
                    location: table_location.to_string(),
                    access: StorageAccess::Read,
                    staging_table_id: None,
                    s3_defaults: None,
                },
            )
            .await
            .unwrap()
            .unwrap();
        assert_eq!(creds.credential, expected);
    }
}

/// S3, GCS, and Azure authorities preserve exact case so a credential issued for one
/// bucket/account casing is NOT mis-bound onto a table with different casing.
#[tokio::test]
async fn test_table_storage_credentials_preserves_cloud_authority_case() {
    for (prefix, location, config) in [
        (
            "s3://testbucket/wh/t_uc_cross_case",
            "s3://TestBucket/wh/t_uc_cross_case",
            serde_json::json!({
                "s3.access-key-id": "KEY_WRONG_UC_LOWER",
                "s3.secret-access-key": "secret-lower"
            }),
        ),
        (
            "gs://mygcsbucket/wh/t_uc_cross_case",
            "gcs://MyGcsBucket/wh/t_uc_cross_case",
            serde_json::json!({"gcs.oauth-token": "ya29.gcs-wrong"}),
        ),
        (
            "abfs://container@myaccount.dfs.core.windows.net/wh/t_uc_cross_case",
            "abfss://container@MyAccount.dfs.core.windows.net/wh/t_uc_cross_case",
            serde_json::json!({"azure.sas-token": "sv=2024&sig=wrong"}),
        ),
    ] {
        let server = MockServer::start().await;
        mount_delta_config_ok(&server).await;
        mount_table_credentials(
            &server,
            "READ",
            ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "storage-credentials": [{
                    "prefix": prefix,
                    "operation": "READ",
                    "expiration-time-ms": 10,
                    "config": config
                }]
            })),
        )
        .await;
        let provider = mock_provider(&server, "main");
        let database = Namespace::try_from(vec!["default"]).unwrap();
        let err = provider
            .get_table_storage_credentials(
                &database,
                "events",
                TableStorageCredentialsRequest {
                    location: location.to_string(),
                    access: StorageAccess::Read,
                    staging_table_id: None,
                    s3_defaults: None,
                },
            )
            .await
            .unwrap_err();
        assert!(
            matches!(
                &err,
                CatalogError::CredentialUnavailable(msg)
                    if msg.contains(prefix) && msg.contains(location)
            ),
            "expected CredentialUnavailable for mismatched authority case ({prefix} vs {location}), got: {err:?}"
        );
    }
}
