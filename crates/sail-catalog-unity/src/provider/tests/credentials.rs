// SPDX-License-Identifier: Apache-2.0

use sail_catalog::lakehouse::{TableStorageCredentialsRequest, TableStorageCredentialsUpdate};
use sail_common_datafusion::catalog::{
    LakehouseFormat, S3Endpoint, StorageAccess, StorageCredential, TableStorageCredentials,
};
use serde_json::json;
use wiremock::matchers::body_json;

use super::*;

#[tokio::test]
async fn table_ids_are_bound_for_external_and_non_delta_tables() {
    let ns = Namespace::try_from(vec!["default"]).unwrap();
    for (kind, format) in [
        ("EXTERNAL", "DELTA"),
        ("EXTERNAL", "PARQUET"),
        ("MANAGED", "ICEBERG"),
    ] {
        let server = MockServer::start().await;
        mount_existing_table(&server, kind, format).await;
        let mut provider = mock_provider(&server, "main");
        let request = lakehouse_table_request(LakehouseOperation::Read);
        let (_, resolved) = provider
            .get_lakehouse_table(&ns, "events", request.clone())
            .await
            .unwrap();
        assert!(matches!(
            resolved.initial_credentials,
            TableStorageCredentialsUpdate::NotLoaded
        ));
        provider.options.vended_credentials = true;
        for latched in [false, true] {
            if latched {
                mount_delta_config_ok(&server).await;
                provider
                    .resolve_delta_commit_api("main", None)
                    .await
                    .unwrap();
                assert!(provider.is_delta_v1_latched("main"));
            }
            let (_, resolved) = provider
                .get_lakehouse_table(&ns, "events", request.clone())
                .await
                .unwrap();
            assert!(matches!(resolved.initial_credentials,
                TableStorageCredentialsUpdate::ResolvedById {table_id: Some(id), ..} if id == DELTA_TABLE_ID));
        }
    }
}

#[tokio::test]
async fn temporary_credentials_use_the_table_id_and_requested_access() {
    let ns = Namespace::try_from(vec!["default"]).unwrap();
    for (location, access, response, credential) in [
        (
            DELTA_TABLE_URI,
            StorageAccess::ReadWrite,
            json!({
                "aws_temp_credentials": {"access_key_id":"id","secret_access_key":"secret","session_token":"session"},
                "external_location_settings":{"s3_compatible":{"endpoint":"https://store.example","region":"east","path_style_access":true}}
            }),
            StorageCredential::S3 {
                access_key_id: "id".into(),
                secret_access_key: "secret".into(),
                session_token: Some("session".into()),
                endpoint: Some(S3Endpoint {
                    url: Some("https://store.example".into()),
                    region: Some("east".into()),
                    path_style_access: Some(true),
                }),
            },
        ),
        (
            "abfss://files@account.dfs.core.windows.net/data",
            StorageAccess::Read,
            json!({
                "azure_user_delegation_sas":{"sas_token":"sas"}
            }),
            StorageCredential::AzureSas {
                token: "sas".into(),
            },
        ),
        (
            "gs://bucket/data",
            StorageAccess::Read,
            json!({
                "gcp_oauth_token":{"oauth_token":"oauth"}
            }),
            StorageCredential::GcsOauth {
                token: "oauth".into(),
            },
        ),
    ] {
        let server = MockServer::start().await;
        let mut response = response;
        response["expiration_time"] = json!(4_000_000_000_000i64);
        response["url"] = json!(location);
        let operation = if access == StorageAccess::Read {
            "READ"
        } else {
            "READ_WRITE"
        };
        Mock::given(method("POST"))
            .and(path("/temporary-table-credentials"))
            .and(body_json(
                json!({"table_id": DELTA_TABLE_ID, "operation":operation}),
            ))
            .respond_with(ResponseTemplate::new(200).set_body_json(response))
            .expect(1)
            .mount(&server)
            .await;
        let mut provider = mock_provider(&server, "main");
        provider.options.vended_credentials = true;
        let result = provider
            .get_table_storage_credentials(
                &ns,
                "events",
                TableStorageCredentialsRequest {
                    format: LakehouseFormat::Other("parquet".into()),
                    table_id: Some(DELTA_TABLE_ID.into()),
                    location: location.into(),
                    access,
                    staging_table_id: None,
                },
            )
            .await
            .unwrap();
        assert_eq!(
            result,
            Some(TableStorageCredentials {
                credential,
                expires_at_ms: Some(4_000_000_000_000),
                access
            })
        );
        assert_eq!(
            received_targets(&server).await,
            ["POST /temporary-table-credentials"]
        );
    }
}

#[tokio::test]
async fn temporary_credentials_reject_wrong_locations_and_partial_keys() {
    let ns = Namespace::try_from(vec!["default"]).unwrap();
    for response in [
        json!({"url":"s3://bucket/other", "aws_temp_credentials":{"access_key_id":"id","secret_access_key":"sensitive"}}),
        json!({"aws_temp_credentials":{"secret_access_key":"sensitive"}}),
        json!({"external_location_settings":{"s3_compatible":{"endpoint":"invalid"}}}),
    ] {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/temporary-table-credentials"))
            .respond_with(ResponseTemplate::new(200).set_body_json(response))
            .mount(&server)
            .await;
        let mut provider = mock_provider(&server, "main");
        provider.options.vended_credentials = true;
        let error = provider
            .get_table_storage_credentials(
                &ns,
                "events",
                TableStorageCredentialsRequest {
                    format: LakehouseFormat::Delta,
                    table_id: Some(DELTA_TABLE_ID.into()),
                    location: DELTA_TABLE_URI.into(),
                    access: StorageAccess::Read,
                    staging_table_id: None,
                },
            )
            .await
            .unwrap_err();
        assert!(matches!(
            error,
            CatalogError::NotSupported(_) | CatalogError::CredentialUnavailable(_)
        ));
        assert!(!error.to_string().contains("sensitive"));
    }
}

#[tokio::test]
async fn write_precondition_uses_the_registered_table_id() {
    use sail_catalog::provider::{CreateTableMode, CreateTableOptions};

    let server = MockServer::start().await;
    let mut provider = mock_provider(&server, "main");
    provider.options.vended_credentials = true;
    let ns = Namespace::try_from(vec!["default"]).unwrap();
    Mock::given(method("POST"))
        .and(path("/tables"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "name":"events", "table_id":DELTA_TABLE_ID, "table_type":"EXTERNAL",
            "data_source_format":"PARQUET", "storage_location":DELTA_TABLE_URI
        })))
        .expect(2)
        .mount(&server)
        .await;
    for writing in [false, true] {
        let (_, update) = provider
            .create_table_with_credentials(
                &ns,
                "events",
                CreateTableOptions {
                    columns: vec![],
                    comment: None,
                    constraints: vec![],
                    location: Some(DELTA_TABLE_URI.into()),
                    format: "parquet".into(),
                    partition_by: vec![],
                    sort_by: vec![],
                    bucket_by: None,
                    cluster_by: None,
                    mode: CreateTableMode::Create,
                    properties: vec![],
                    is_external: true,
                    is_write_precondition: writing,
                },
            )
            .await
            .unwrap();
        if writing {
            assert!(
                matches!(update, TableStorageCredentialsUpdate::ResolvedById { table_id: Some(id), .. } if id == DELTA_TABLE_ID)
            );
        } else {
            assert!(matches!(update, TableStorageCredentialsUpdate::NotLoaded));
        }
    }
}

#[tokio::test]
async fn resolving_older_metadata_does_not_supersede_a_recreated_table() {
    let server = MockServer::start().await;
    let mut provider = mock_provider(&server, "main");
    provider.options.vended_credentials = true;
    let ns = Namespace::try_from(vec!["default"]).unwrap();
    let request = lakehouse_table_request(LakehouseOperation::Read);
    mount_legacy_table(&server, "EXTERNAL", "PARQUET", Some("old"), json!(null)).await;
    let old = provider.get_table(&ns, "events").await.unwrap();
    server.reset().await;
    mount_legacy_table(&server, "EXTERNAL", "PARQUET", Some("new"), json!(null)).await;
    let (_, current) = provider
        .get_lakehouse_table(&ns, "events", request.clone())
        .await
        .unwrap();
    let stale = provider
        .resolve_lakehouse_table(&ns, "events", &old, request)
        .await
        .unwrap();
    let binding = |update| match update {
        TableStorageCredentialsUpdate::ResolvedById {
            table_id: Some(id),
            resolution,
        } => (id, resolution),
        _ => unreachable!(),
    };
    let (old_id, earlier) = binding(stale.initial_credentials);
    let (new_id, later) = binding(current.initial_credentials);
    assert_eq!((old_id.as_str(), new_id.as_str()), ("old", "new"));
    assert!(earlier < later);
}
