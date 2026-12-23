// SPDX-License-Identifier: Apache-2.0

use sail_catalog::error::CatalogError;
use sail_catalog::lakehouse::DeltaCommitOutcome;
use sail_catalog::provider::{DeltaRatifiedPort, Namespace};
use wiremock::matchers::{method, path};
use wiremock::{Mock, MockServer, ResponseTemplate};

use super::*;

#[tokio::test]
async fn test_delta_commit_with_metadata_change_expects_current_metadata() {
    let server = MockServer::start().await;
    mount_delta_config_ok(&server).await;
    let provider = mock_provider(&server, "main");
    let database = Namespace::try_from(vec!["default"]).unwrap();
    let mut commit = legacy_delta_commit(5);
    commit["delta_log"] = serde_json::json!({
        "metaData": {
            "id": "metadata-id",
            "format": {"provider": "parquet", "options": {}},
            "schemaString": serde_json::json!({
                "type": "struct",
                "fields": [{"name": "id", "type": "long", "nullable": true, "metadata": {}}]
            }).to_string(),
            "partitionColumns": [],
            "configuration": {}
        }
    });
    let error = provider
        .commit_delta_table(&database, "events", delta_commit_request(commit))
        .await
        .unwrap_err();
    assert!(
        matches!(&error, CatalogError::InvalidArgument(message) if message.contains("expects the current table metadata")),
        "{error}"
    );
    assert_eq!(
        received_targets(&server).await,
        vec!["GET /delta/v1/config?catalog=main&protocol-versions=1.0"]
    );
}

#[tokio::test]
async fn test_legacy_commit_accepts_string_row_tracking_high_water_mark() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/delta/preview/commits"))
        .respond_with(ResponseTemplate::new(200))
        .mount(&server)
        .await;
    let provider = mock_provider(&server, "main").with_legacy_delta_api();
    let database = Namespace::try_from(vec!["default"]).unwrap();
    let mut commit = legacy_delta_commit(5);
    commit["delta_log"] = serde_json::json!({
        "baseMetaData": {
            "id": "metadata-id",
            "format": {"provider": "parquet", "options": {}},
            "schemaString": serde_json::json!({
                "type": "struct",
                "fields": [{"name": "id", "type": "long", "nullable": true, "metadata": {}}]
            }).to_string(),
            "partitionColumns": [],
            "configuration": {"delta.enableRowTracking": "true"}
        },
        "baseProtocol": {
            "minReaderVersion": 3,
            "minWriterVersion": 7,
            "readerFeatures": [],
            "writerFeatures": ["domainMetadata", "rowTracking", "clustering"]
        },
        "baseDomainMetadata": [{
            "domain": "delta.rowTracking",
            "configuration": "{\"rowIdHighWaterMark\":\"42\"}",
            "removed": false
        }],
        "domainMetadata": [{
            "domain": "delta.clustering",
            "configuration": "{\"clusteringColumns\":[[\"id\"]]}",
            "removed": false
        }]
    });
    let outcome = provider
        .commit_delta_table(&database, "events", delta_commit_request(commit))
        .await
        .unwrap();
    assert_eq!(outcome, DeltaCommitOutcome::Committed);
    let requests = server.received_requests().await.unwrap();
    assert_eq!(requests.len(), 1);
    let body: serde_json::Value = requests[0].body_json().unwrap();
    assert_eq!(
        body["metadata"]["properties"]["properties"]["delta.rowTracking.rowIdHighWaterMark"],
        "42"
    );
    assert_eq!(
        body["metadata"]["properties"]["properties"]["clusteringColumns"],
        "[[\"id\"]]"
    );
}

#[tokio::test]
async fn test_delta_v1_commit_accepts_string_row_tracking_high_water_mark() {
    let server = MockServer::start().await;
    mount_delta_config_ok(&server).await;
    Mock::given(method("POST"))
        .and(path(DELTA_TABLE_PATH))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({})))
        .mount(&server)
        .await;
    let provider = mock_provider(&server, "main");
    let database = Namespace::try_from(vec!["default"]).unwrap();
    let mut commit = legacy_delta_commit(5);
    commit["delta_log"] = serde_json::json!({
        "domainMetadata": [{
            "domain": "delta.rowTracking",
            "configuration": "{\"rowIdHighWaterMark\":\"42\"}",
            "removed": false
        }]
    });
    let outcome = provider
        .commit_delta_table(&database, "events", delta_commit_request(commit))
        .await
        .unwrap();
    assert_eq!(outcome, DeltaCommitOutcome::Committed);
    let requests = server.received_requests().await.unwrap();
    assert_eq!(requests.len(), 2);
    let body: serde_json::Value = requests[1].body_json().unwrap();
    assert_eq!(
        body["updates"][1]["updates"]["delta.rowTracking"]["rowIdHighWaterMark"],
        42
    );
}

#[tokio::test]
async fn test_legacy_commit_rejects_non_integer_row_tracking_high_water_mark() {
    let server = MockServer::start().await;
    let provider = mock_provider(&server, "main").with_legacy_delta_api();
    let database = Namespace::try_from(vec!["default"]).unwrap();
    let mut commit = legacy_delta_commit(5);
    commit["delta_log"] = serde_json::json!({
        "baseMetaData": {
            "id": "metadata-id",
            "format": {"provider": "parquet", "options": {}},
            "schemaString": serde_json::json!({
                "type": "struct",
                "fields": [{"name": "id", "type": "long", "nullable": true, "metadata": {}}]
            }).to_string(),
            "partitionColumns": [],
            "configuration": {}
        },
        "baseProtocol": {
            "minReaderVersion": 3,
            "minWriterVersion": 7,
            "readerFeatures": [],
            "writerFeatures": ["domainMetadata", "rowTracking"]
        },
        "baseDomainMetadata": [{
            "domain": "delta.rowTracking",
            "configuration": "{\"rowIdHighWaterMark\":\"not-a-number\"}",
            "removed": false
        }],
        "domainMetadata": [{
            "domain": "delta.clustering",
            "configuration": "{\"clusteringColumns\":[[\"id\"]]}",
            "removed": false
        }]
    });
    let error = provider
        .commit_delta_table(&database, "events", delta_commit_request(commit))
        .await
        .unwrap_err();
    assert!(
        matches!(&error, CatalogError::InvalidArgument(message) if message.contains("delta.rowTracking")),
        "{error}"
    );
}
