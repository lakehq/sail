// SPDX-License-Identifier: Apache-2.0

use sail_catalog::error::CatalogError;
use sail_catalog::provider::{CatalogProvider, Namespace};
use wiremock::MockServer;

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
