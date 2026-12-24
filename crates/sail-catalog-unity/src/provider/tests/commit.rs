// SPDX-License-Identifier: Apache-2.0

use std::collections::BTreeMap;

use sail_catalog::error::{CatalogError, CatalogObject};
use sail_catalog::lakehouse::DeltaCommitOutcome;
use sail_catalog::provider::{AlterTableOptions, CatalogProvider, Namespace};
use sail_common_datafusion::catalog::delta::{
    DeltaCatalogMetadataSync, DeltaCommitActions, DeltaDomainMetadataInfo, DeltaMetadataInfo,
    DeltaProtocolInfo,
};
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

async fn mount_external_table(server: &MockServer, version: i64) {
    mount_delta_config_ok(server).await;
    mount_load_table(
        server,
        ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "metadata": {
                "table-uuid": DELTA_TABLE_ID,
                "table-type": "EXTERNAL",
                "last-commit-version": version,
                "etag": "etag-123"
            }
        })),
    )
    .await;
}

#[tokio::test]
async fn test_external_delta_sync_rejects_newer_catalog_snapshot() {
    let server = MockServer::start().await;
    mount_external_table(&server, 5).await;
    let provider = mock_provider(&server, "main");
    let database = Namespace::try_from(vec!["default"]).unwrap();
    let err = provider
        .sync_delta_table_metadata(&database, "events", sample_external_metadata_sync(true))
        .await
        .unwrap_err();
    assert!(matches!(err, CatalogError::Conflict(_)), "{err}");
    let requests = server.received_requests().await.unwrap();
    assert_eq!(requests.len(), 2);
    assert!(requests.iter().all(|r| r.method == "GET"));
}

fn sample_external_metadata_sync(is_external: bool) -> DeltaCatalogMetadataSync {
    let base_schema = serde_json::json!({
        "type": "struct",
        "fields": [
            {"name": "id", "type": "integer", "nullable": false, "metadata": {}}
        ]
    })
    .to_string();
    let new_schema = serde_json::json!({
        "type": "struct",
        "fields": [
            {"name": "id", "type": "long", "nullable": false, "metadata": {"comment": "pk"}},
            {"name": "extra", "type": "string", "nullable": true, "metadata": {}}
        ]
    })
    .to_string();
    DeltaCatalogMetadataSync {
        table_id: Some(DELTA_TABLE_ID.to_string()),
        table_uri: Some("s3://bucket/events".to_string()),
        is_external,
        history: None,
        version: 4,
        timestamp: 1_700_000_004_000,
        delta_log: DeltaCommitActions {
            base_metadata: Some(DeltaMetadataInfo {
                schema_string: base_schema,
                partition_columns: vec![],
                configuration: BTreeMap::from([("old.key".to_string(), "old".to_string())]),
                description: Some("before".to_string()),
            }),
            metadata: Some(DeltaMetadataInfo {
                schema_string: new_schema,
                partition_columns: vec![],
                configuration: BTreeMap::from([("new.key".to_string(), "new".to_string())]),
                description: Some("after".to_string()),
            }),
            base_protocol: Some(DeltaProtocolInfo {
                min_reader_version: 1,
                min_writer_version: 2,
                reader_features: None,
                writer_features: None,
            }),
            protocol: Some(DeltaProtocolInfo {
                min_reader_version: 3,
                min_writer_version: 7,
                reader_features: Some(vec!["typeWidening".to_string()]),
                writer_features: Some(vec![
                    "typeWidening".to_string(),
                    "domainMetadata".to_string(),
                    "clustering".to_string(),
                ]),
            }),
            domain_metadata: vec![DeltaDomainMetadataInfo {
                domain: "delta.clustering".to_string(),
                configuration: r#"{"clusteringColumns":[["id"]]}"#.to_string(),
                removed: false,
            }],
            base_domain_metadata: vec![],
        },
    }
}

#[tokio::test]
async fn test_external_delta_sync_v1_sends_metadata_protocol_domain_and_snapshot_version() {
    let server = MockServer::start().await;
    mount_external_table(&server, 3).await;
    Mock::given(method("POST"))
        .and(path(DELTA_TABLE_PATH))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({})))
        .mount(&server)
        .await;
    let provider = mock_provider(&server, "main");
    let database = Namespace::try_from(vec!["default"]).unwrap();
    let handled = provider
        .sync_delta_table_metadata(&database, "events", sample_external_metadata_sync(true))
        .await
        .unwrap();
    assert!(handled);

    let requests = server.received_requests().await.unwrap();
    assert_eq!(requests.len(), 3);
    let body: serde_json::Value = requests[2].body_json().unwrap();
    assert_eq!(
        body["requirements"],
        serde_json::json!([{
            "type": "assert-table-uuid",
            "uuid": DELTA_TABLE_ID
        }, {"type": "assert-etag", "etag": "etag-123"}])
    );
    let actions: Vec<&str> = body["updates"]
        .as_array()
        .unwrap()
        .iter()
        .map(|u| u["action"].as_str().unwrap())
        .collect();
    assert_eq!(
        actions,
        vec![
            "set-columns",
            "set-table-comment",
            "set-properties",
            "remove-properties",
            "set-protocol",
            "set-domain-metadata",
            "update-metadata-snapshot-version",
        ]
    );
    let snap = body["updates"].as_array().unwrap().last().unwrap();
    assert_eq!(snap["last-commit-version"], 4);
    assert_eq!(snap["last-commit-timestamp-ms"], 1_700_000_004_000_i64);
}

#[tokio::test]
async fn test_external_delta_sync_preserves_catalog_properties_and_removes_unset_keys() {
    let server = MockServer::start().await;
    mount_delta_config_ok(&server).await;
    mount_load_table(
        &server,
        ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "metadata": {
                "table-uuid": DELTA_TABLE_ID,
                "table-type": "EXTERNAL",
                "last-commit-version": 1,
                "properties": {
                    "governance.retention": "business",
                    "option.unset": "y",
                    "spark.sql.unset": "z",
                    "io.unitycatalog.tableId": DELTA_TABLE_ID,
                    "delta.minReaderVersion": "1",
                    "delta.lastUpdateVersion": "1",
                    "delta.feature.someFeature": "supported",
                    "option.storage": "location",
                    "spark.sql.sources.provider": "delta",
                    "transient_lastDdlTime": "1",
                    "provider": "delta",
                }
            }
        })),
    )
    .await;
    Mock::given(method("POST"))
        .and(path(DELTA_TABLE_PATH))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({})))
        .expect(1)
        .mount(&server)
        .await;
    let provider = mock_provider(&server, "main");
    let database = Namespace::try_from(vec!["default"]).unwrap();
    let mut sync = sample_external_metadata_sync(true);
    let base = sync.delta_log.base_metadata.as_mut().unwrap();
    base.configuration.insert("option.unset".into(), "y".into());
    base.configuration
        .insert("spark.sql.unset".into(), "z".into());
    provider
        .sync_delta_table_metadata(&database, "events", sync)
        .await
        .unwrap();
    let requests = server.received_requests().await.unwrap();
    let body: serde_json::Value = requests.last().unwrap().body_json().unwrap();
    let removals = body["updates"]
        .as_array()
        .unwrap()
        .iter()
        .find(|update| update["action"] == "remove-properties")
        .unwrap();
    assert_eq!(
        removals["removals"],
        serde_json::json!(["option.unset", "spark.sql.unset"])
    );
}

#[tokio::test]
async fn test_external_delta_sync_non_external_skips_v1_updates() {
    let server = MockServer::start().await;
    let provider = mock_provider(&server, "main");
    let database = Namespace::try_from(vec!["default"]).unwrap();
    // Classic non-catalog-managed MANAGED Delta tables skip /delta/v1 metadata-only sync
    // cleanly without issuing any HTTP requests (even if table_id is absent).
    let mut missing_id = sample_external_metadata_sync(false);
    missing_id.table_id = None;
    for sync in [sample_external_metadata_sync(false), missing_id] {
        let handled = provider
            .sync_delta_table_metadata(&database, "events", sync)
            .await
            .unwrap();
        assert!(handled);
    }
    assert!(received_targets(&server).await.is_empty());
    assert!(!provider.is_external_delta_sync_unsupported("main"));
}

#[tokio::test]
async fn test_external_delta_sync_noop_metadata_skips_update_request() {
    let server = MockServer::start().await;
    mount_external_table(&server, 1).await;
    let provider = mock_provider(&server, "main");
    let database = Namespace::try_from(vec!["default"]).unwrap();
    let unchanged = DeltaMetadataInfo {
        schema_string: serde_json::json!({
            "type": "struct",
            "fields": [{"name": "id", "type": "integer", "nullable": false, "metadata": {}}]
        })
        .to_string(),
        partition_columns: vec![],
        configuration: BTreeMap::new(),
        description: None,
    };
    let sync = DeltaCatalogMetadataSync {
        table_id: Some(DELTA_TABLE_ID.to_string()),
        table_uri: Some("s3://bucket/events".to_string()),
        is_external: true,
        history: None,
        version: 2,
        timestamp: 1_700_000_002_000,
        delta_log: DeltaCommitActions {
            base_metadata: Some(unchanged.clone()),
            metadata: Some(unchanged),
            ..Default::default()
        },
    };
    assert!(
        provider
            .sync_delta_table_metadata(&database, "events", sync)
            .await
            .unwrap()
    );
    assert_eq!(
        received_targets(&server).await,
        vec![
            "GET /delta/v1/config?catalog=main&protocol-versions=1.0",
            &format!("GET {DELTA_TABLE_PATH}")
        ]
    );
}

#[tokio::test]
async fn test_external_delta_sync_preview_skips_http_updates() {
    let server = MockServer::start().await;
    let provider = mock_provider(&server, "main").with_legacy_delta_api();
    let database = Namespace::try_from(vec!["default"]).unwrap();
    assert!(
        provider
            .sync_delta_table_metadata(&database, "events", sample_external_metadata_sync(true))
            .await
            .unwrap()
    );
    assert!(received_targets(&server).await.is_empty());
}

#[tokio::test]
async fn test_external_delta_sync_missing_table_id_handling() {
    let database = Namespace::try_from(vec!["default"]).unwrap();

    // Preview / legacy catalog returns Ok(true) without requiring table_id.
    {
        let server = MockServer::start().await;
        let provider = mock_provider(&server, "main").with_legacy_delta_api();
        for missing_id in [None, Some(String::new())] {
            let mut sync = sample_external_metadata_sync(true);
            sync.table_id = missing_id;
            assert!(
                provider
                    .sync_delta_table_metadata(&database, "events", sync)
                    .await
                    .unwrap()
            );
        }
        assert!(received_targets(&server).await.is_empty());
    }

    // Latched managed-only catalog returns Ok(true) without requiring table_id or sending HTTP.
    {
        let server = MockServer::start().await;
        mount_external_table(&server, 3).await;
        Mock::given(method("POST"))
            .and(path(DELTA_TABLE_PATH))
            .respond_with(ResponseTemplate::new(400).set_body_json(serde_json::json!({
                "error": {
                    "code": 400,
                    "type": "InvalidParameterValueException",
                    "message": "At least one of 'add-commit' or 'set-latest-backfilled-version' is required."
                }
            })))
            .expect(1)
            .mount(&server)
            .await;
        let provider = mock_provider(&server, "main");
        assert!(
            provider
                .sync_delta_table_metadata(&database, "events", sample_external_metadata_sync(true))
                .await
                .unwrap()
        );
        let mut missing = sample_external_metadata_sync(true);
        missing.table_id = None;
        assert!(
            provider
                .sync_delta_table_metadata(&database, "events", missing)
                .await
                .unwrap()
        );
        server.verify().await;
    }

    // Unlatched managed-only /delta/v1 rejecting external GET falls back even without table_id.
    {
        let server = MockServer::start().await;
        mount_delta_config_ok(&server).await;
        mount_load_table(
            &server,
            ResponseTemplate::new(400).set_body_json(serde_json::json!({
                "error": {
                    "code": 400,
                    "type": "UnsupportedTableFormatException",
                    "message": "Table is EXTERNAL DELTA; this endpoint (/delta/v1) supports only Managed Delta tables."
                }
            })),
        )
        .await;
        let provider = mock_provider(&server, "main");
        let mut missing = sample_external_metadata_sync(true);
        missing.table_id = None;
        assert!(
            provider
                .sync_delta_table_metadata(&database, "events", missing)
                .await
                .unwrap()
        );
        assert!(provider.is_external_delta_sync_unsupported("main"));
    }

    // Unlatched managed-only /delta/v1 allowing external GET resolves UUID from loadTable
    // (when location matches), discovers unsupported POST, latches, and falls back.
    {
        let server = MockServer::start().await;
        mount_delta_config_ok(&server).await;
        mount_load_table(
            &server,
            ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "metadata": {
                    "table-uuid": DELTA_TABLE_ID,
                    "table-type": "EXTERNAL",
                    "location": "s3://bucket/events",
                    "last-commit-version": 3,
                    "etag": "etag-123"
                }
            })),
        )
        .await;
        Mock::given(method("POST"))
            .and(path(DELTA_TABLE_PATH))
            .respond_with(ResponseTemplate::new(400).set_body_json(serde_json::json!({
                "error": {
                    "code": 400,
                    "type": "InvalidParameterValueException",
                    "message": "At least one of 'add-commit' or 'set-latest-backfilled-version' is required."
                }
            })))
            .expect(1)
            .mount(&server)
            .await;
        let provider = mock_provider(&server, "main");
        let mut missing = sample_external_metadata_sync(true);
        missing.table_id = None;
        assert!(
            provider
                .sync_delta_table_metadata(&database, "events", missing)
                .await
                .unwrap()
        );
        assert!(provider.is_external_delta_sync_unsupported("main"));
        server.verify().await;
    }

    // Active /delta/v1 server resolves UUID from loadTable when location matches,
    // rejects table replacement (different location/type/UUID), and rejects unverifiable missing IDs.
    {
        let server = MockServer::start().await;
        mount_delta_config_ok(&server).await;
        mount_load_table(
            &server,
            ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "metadata": {
                    "table-uuid": DELTA_TABLE_ID,
                    "table-type": "EXTERNAL",
                    "location": "s3://bucket/events/",
                    "last-commit-version": 3,
                    "etag": "etag-123"
                }
            })),
        )
        .await;
        Mock::given(method("POST"))
            .and(path(DELTA_TABLE_PATH))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({})))
            .expect(1)
            .mount(&server)
            .await;
        let provider = mock_provider(&server, "main");
        let mut missing = sample_external_metadata_sync(true);
        missing.table_id = None;
        assert!(
            provider
                .sync_delta_table_metadata(&database, "events", missing)
                .await
                .unwrap()
        );
        server.verify().await;

        // Different location indicates table replacement -> Conflict, no POST.
        let mut replaced = sample_external_metadata_sync(true);
        replaced.table_id = None;
        replaced.table_uri = Some("s3://bucket/other_table".to_string());
        let err = provider
            .sync_delta_table_metadata(&database, "events", replaced)
            .await
            .unwrap_err();
        assert!(
            matches!(&err, CatalogError::Conflict(msg) if msg.contains("different location")),
            "{err}"
        );

        // Present table_id mismatching loadTable UUID -> Conflict, no POST.
        let mut wrong_id = sample_external_metadata_sync(true);
        wrong_id.table_id = Some("00000000-0000-0000-0000-000000000099".to_string());
        let err = provider
            .sync_delta_table_metadata(&database, "events", wrong_id)
            .await
            .unwrap_err();
        assert!(
            matches!(&err, CatalogError::Conflict(msg) if msg.contains("was replaced")),
            "{err}"
        );
    }

    // Active /delta/v1 server whose loadTable omits location cannot verify identity without table_id.
    {
        let server = MockServer::start().await;
        mount_external_table(&server, 3).await;
        let provider = mock_provider(&server, "main");
        for missing_id in [None, Some(String::new())] {
            let mut sync = sample_external_metadata_sync(true);
            sync.table_id = missing_id;
            let err = provider
                .sync_delta_table_metadata(&database, "events", sync)
                .await
                .unwrap_err();
            assert!(
                matches!(&err, CatalogError::InvalidArgument(msg) if msg.contains("has no table ID")),
                "{err}"
            );
        }
        // No-op metadata diff without base_metadata does not need table_id or loadTable/POST.
        let noop = DeltaCatalogMetadataSync {
            table_id: None,
            table_uri: None,
            is_external: true,
            history: None,
            version: 2,
            timestamp: 1_700_000_002_000,
            delta_log: DeltaCommitActions::default(),
        };
        assert!(
            provider
                .sync_delta_table_metadata(&database, "events", noop)
                .await
                .unwrap()
        );
        assert_eq!(
            received_targets(&server).await,
            vec![
                "GET /delta/v1/config?catalog=main&protocol-versions=1.0",
                &format!("GET {DELTA_TABLE_PATH}"),
                &format!("GET {DELTA_TABLE_PATH}"),
            ]
        );
    }
}

#[tokio::test]
async fn test_non_catalog_managed_table_sync_skips_v1_without_latching_external_sync() {
    let server = MockServer::start().await;
    mount_external_table(&server, 3).await;
    Mock::given(method("POST"))
        .and(path(DELTA_TABLE_PATH))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({})))
        .expect(1)
        .mount(&server)
        .await;

    let provider = mock_provider(&server, "main");
    let database = Namespace::try_from(vec!["default"]).unwrap();
    // Classic non-catalog-managed MANAGED table (is_external = false) skips /delta/v1 POST
    // cleanly (0 POSTs) and does NOT latch external table sync off for the catalog.
    assert!(
        provider
            .sync_delta_table_metadata(&database, "events", sample_external_metadata_sync(false))
            .await
            .unwrap()
    );
    assert!(
        provider
            .sync_delta_table_metadata(&database, "events", sample_external_metadata_sync(false))
            .await
            .unwrap()
    );
    assert!(received_targets(&server).await.is_empty());
    assert!(!provider.is_external_delta_sync_unsupported("main"));

    // Subsequent external table sync on the same catalog still posts to /delta/v1.
    assert!(
        provider
            .sync_delta_table_metadata(&database, "events", sample_external_metadata_sync(true))
            .await
            .unwrap()
    );
    server.verify().await;
}

#[tokio::test]
async fn test_external_delta_sync_managed_only_v1_falls_back_and_caches_per_catalog() {
    let cases = [
        (
            400,
            serde_json::json!({
                "error": {
                    "code": 400,
                    "type": "UnsupportedTableFormatException",
                    "message": "Table is EXTERNAL DELTA; this endpoint (/delta/v1) supports only Managed Delta tables."
                }
            }),
        ),
        (
            400,
            serde_json::json!({
                "error": {
                    "code": 400,
                    "type": "InvalidParameterValueException",
                    "message": "At least one of 'add-commit' or 'set-latest-backfilled-version' is required for table main.default.events."
                }
            }),
        ),
        (
            400,
            serde_json::json!({
                "error": {
                    "code": 400,
                    "type": "BadRequestException",
                    "message": "Invalid request body: Could not resolve type id 'update-metadata-snapshot-version' as a subtype of DeltaTableUpdate"
                }
            }),
        ),
        (
            403,
            serde_json::json!({
                "error": {
                    "code": 403,
                    "type": "PermissionDeniedException",
                    "message": "A table's Delta metadata can only be changed from a cluster or warehouse"
                }
            }),
        ),
        (
            501,
            serde_json::json!({
                "error": {
                    "code": 501,
                    "type": "NotImplementedException",
                    "message": "External table updates are not implemented"
                }
            }),
        ),
    ];

    for (status, body) in cases {
        let server = MockServer::start().await;
        mount_external_table(&server, 3).await;
        Mock::given(method("POST"))
            .and(path(DELTA_TABLE_PATH))
            .respond_with(ResponseTemplate::new(status).set_body_json(body))
            .expect(1)
            .mount(&server)
            .await;

        let provider = mock_provider(&server, "main");
        let database = Namespace::try_from(vec!["default"]).unwrap();
        // First call probes, observes managed-only / unsupported external response, returns Ok(true).
        assert!(
            provider
                .sync_delta_table_metadata(&database, "events", sample_external_metadata_sync(true))
                .await
                .unwrap()
        );
        // Second call uses the latched per-catalog flag and does not send another doomed POST.
        assert!(
            provider
                .sync_delta_table_metadata(&database, "events", sample_external_metadata_sync(true))
                .await
                .unwrap()
        );
        server.verify().await;
    }
}

#[tokio::test]
async fn test_external_delta_sync_surfaces_genuine_catalog_errors() {
    let database = Namespace::try_from(vec!["default"]).unwrap();

    // 403 normal permission denied must surface Forbidden (not silently treated as unsupported).
    {
        let server = MockServer::start().await;
        mount_external_table(&server, 3).await;
        Mock::given(method("POST"))
            .and(path(DELTA_TABLE_PATH))
            .respond_with(ResponseTemplate::new(403).set_body_json(serde_json::json!({
                "error": {
                    "code": 403,
                    "type": "PermissionDeniedException",
                    "message": "User lacks MODIFY permission on table main.default.events"
                }
            })))
            .mount(&server)
            .await;
        let provider = mock_provider(&server, "main");
        let err = provider
            .sync_delta_table_metadata(&database, "events", sample_external_metadata_sync(true))
            .await
            .unwrap_err();
        assert!(
            matches!(
                &err,
                CatalogError::Forbidden(msg)
                    if msg.contains("Syncing Delta table")
                        && msg.contains("Unity Catalog failed")
                        && !msg.contains("Delta log commit succeeded")
            ),
            "{err}"
        );
    }

    // 403 per-table permission denial mentioning UPDATE_DELTA_METADATA must surface Forbidden
    // and must NOT latch external Delta sync off for the catalog.
    {
        let server = MockServer::start().await;
        mount_external_table(&server, 3).await;
        Mock::given(method("POST"))
            .and(path(DELTA_TABLE_PATH))
            .respond_with(ResponseTemplate::new(403).set_body_json(serde_json::json!({
                "error": {
                    "code": 403,
                    "type": "PermissionDeniedException",
                    "message": "Principal alice lacks UPDATE_DELTA_METADATA permission on table main.default.events"
                }
            })))
            .up_to_n_times(1)
            .expect(1)
            .mount(&server)
            .await;
        Mock::given(method("POST"))
            .and(path(DELTA_TABLE_PATH))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({})))
            .expect(1)
            .mount(&server)
            .await;
        let provider = mock_provider(&server, "main");
        let err = provider
            .sync_delta_table_metadata(&database, "events", sample_external_metadata_sync(true))
            .await
            .unwrap_err();
        assert!(
            matches!(&err, CatalogError::Forbidden(msg) if msg.contains("UPDATE_DELTA_METADATA")),
            "{err}"
        );
        // Subsequent call must still hit /delta/v1 rather than being silently latched off.
        assert!(
            provider
                .sync_delta_table_metadata(&database, "events", sample_external_metadata_sync(true))
                .await
                .unwrap()
        );
        server.verify().await;
    }

    // 404 NoSuchTableException must surface NotFound(Table).
    {
        let server = MockServer::start().await;
        mount_external_table(&server, 3).await;
        Mock::given(method("POST"))
            .and(path(DELTA_TABLE_PATH))
            .respond_with(ResponseTemplate::new(404).set_body_json(serde_json::json!({
                "error": {
                    "code": 404,
                    "type": "NoSuchTableException",
                    "message": "Table main.default.events not found"
                }
            })))
            .mount(&server)
            .await;
        let provider = mock_provider(&server, "main");
        let err = provider
            .sync_delta_table_metadata(&database, "events", sample_external_metadata_sync(true))
            .await
            .unwrap_err();
        assert!(
            matches!(err, CatalogError::NotFound(CatalogObject::Table, _)),
            "{err}"
        );
    }

    // 409 UpdateRequirementConflictException must surface Conflict.
    {
        let server = MockServer::start().await;
        mount_external_table(&server, 3).await;
        Mock::given(method("POST"))
            .and(path(DELTA_TABLE_PATH))
            .respond_with(ResponseTemplate::new(409).set_body_json(serde_json::json!({
                "error": {
                    "code": 409,
                    "type": "UpdateRequirementConflictException",
                    "message": "assert-table-uuid failed"
                }
            })))
            .mount(&server)
            .await;
        let provider = mock_provider(&server, "main");
        let err = provider
            .sync_delta_table_metadata(&database, "events", sample_external_metadata_sync(true))
            .await
            .unwrap_err();
        assert!(matches!(err, CatalogError::Conflict(_)), "{err}");
    }

    // 400 schema validation error (not managed-only) must surface InvalidArgument and not latch.
    {
        let server = MockServer::start().await;
        mount_external_table(&server, 3).await;
        Mock::given(method("POST"))
            .and(path(DELTA_TABLE_PATH))
            .respond_with(ResponseTemplate::new(400).set_body_json(serde_json::json!({
                "error": {
                    "code": 400,
                    "type": "InvalidParameterValueException",
                    "message": "Only a single top-level column rename is supported per request"
                }
            })))
            .expect(2)
            .mount(&server)
            .await;
        let provider = mock_provider(&server, "main");
        for _ in 0..2 {
            let err = provider
                .sync_delta_table_metadata(&database, "events", sample_external_metadata_sync(true))
                .await
                .unwrap_err();
            assert!(
                matches!(&err, CatalogError::InvalidArgument(msg) if msg.contains("single top-level column rename")),
                "{err}"
            );
        }
        server.verify().await;
    }
}

#[tokio::test]
async fn test_validate_and_alter_table_rejects_set_location_and_non_delta() {
    let provider = UnityCatalogProvider::new("unity".to_string(), empty_options("main")).unwrap();
    let database = Namespace::try_from(vec!["default"]).unwrap();

    let set_location = AlterTableOptions::SetLocation {
        location: "s3://bucket/new".to_string(),
    };
    let err = provider
        .validate_alter_table(Some("delta"), &set_location)
        .unwrap_err();
    assert!(
        matches!(&err, CatalogError::NotSupported(msg) if msg.contains("SET LOCATION")),
        "{err}"
    );
    let err = provider
        .alter_table(&database, "t", set_location)
        .await
        .unwrap_err();
    assert!(
        matches!(&err, CatalogError::NotSupported(msg) if msg.contains("SET LOCATION")),
        "{err}"
    );

    let set_props = AlterTableOptions::SetTableProperties {
        properties: vec![("k".to_string(), "v".to_string())],
    };
    // Validation allows Delta tables to proceed; direct alter_table (used by non-Delta tables) rejects.
    provider
        .validate_alter_table(Some("delta"), &set_props)
        .unwrap();
    let err = provider
        .alter_table(&database, "t", set_props)
        .await
        .unwrap_err();
    assert!(
        matches!(&err, CatalogError::NotSupported(msg) if msg.contains("non-Delta")),
        "{err}"
    );
}

#[tokio::test]
async fn test_external_delta_sync_noop_ignores_row_tracking_hwm_and_detects_domain_changes() {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use sail_common_datafusion::catalog::delta::DeltaMetadataHistory;

    struct CountingHistory {
        published: DeltaCommitActions,
        latest_commit: Option<(i64, i64)>,
        definition_calls: AtomicUsize,
        latest_commit_calls: AtomicUsize,
    }

    #[async_trait::async_trait]
    impl DeltaMetadataHistory for CountingHistory {
        async fn definition(
            &self,
            _version: i64,
        ) -> datafusion_common::Result<Option<DeltaCommitActions>> {
            self.definition_calls.fetch_add(1, Ordering::SeqCst);
            Ok(Some(self.published.clone()))
        }

        async fn latest_metadata_commit(
            &self,
            _start: i64,
            _end: i64,
        ) -> datafusion_common::Result<Option<(i64, i64)>> {
            self.latest_commit_calls.fetch_add(1, Ordering::SeqCst);
            Ok(self.latest_commit)
        }
    }

    let base_metadata = DeltaMetadataInfo {
        schema_string: serde_json::json!({
            "type": "struct",
            "fields": [{"name": "id", "type": "integer", "nullable": false, "metadata": {}}]
        })
        .to_string(),
        partition_columns: vec![],
        configuration: BTreeMap::from([(
            "delta.enableRowTracking".to_string(),
            "true".to_string(),
        )]),
        description: None,
    };
    let base_protocol = DeltaProtocolInfo {
        min_reader_version: 3,
        min_writer_version: 7,
        reader_features: Some(vec![]),
        writer_features: Some(vec![
            "domainMetadata".to_string(),
            "rowTracking".to_string(),
        ]),
    };
    let database = Namespace::try_from(vec!["default"]).unwrap();

    // 1. Only rowIdHighWaterMark advanced between published v1 and current v100:
    //    no-op sync must short-circuit without calling latest_metadata_commit or sending POST.
    {
        let server = MockServer::start().await;
        mount_external_table(&server, 1).await;
        let provider = mock_provider(&server, "main");
        let published = DeltaCommitActions {
            base_metadata: Some(base_metadata.clone()),
            base_protocol: Some(base_protocol.clone()),
            base_domain_metadata: vec![DeltaDomainMetadataInfo {
                domain: "delta.rowTracking".to_string(),
                configuration: r#"{"rowIdHighWaterMark":1}"#.to_string(),
                removed: false,
            }],
            ..Default::default()
        };
        let current = DeltaCommitActions {
            base_metadata: Some(base_metadata.clone()),
            base_protocol: Some(base_protocol.clone()),
            base_domain_metadata: vec![DeltaDomainMetadataInfo {
                domain: "delta.rowTracking".to_string(),
                configuration: r#"{"rowIdHighWaterMark":"500"}"#.to_string(),
                removed: false,
            }],
            ..Default::default()
        };
        let history = Arc::new(CountingHistory {
            published,
            latest_commit: Some((50, 1_700_000_050_000)),
            definition_calls: AtomicUsize::new(0),
            latest_commit_calls: AtomicUsize::new(0),
        });
        let sync = DeltaCatalogMetadataSync {
            table_id: Some(DELTA_TABLE_ID.to_string()),
            table_uri: Some("s3://bucket/events".to_string()),
            is_external: true,
            version: 100,
            timestamp: 1_700_000_100_000,
            delta_log: current,
            history: Some(history.clone()),
        };
        assert!(
            provider
                .sync_delta_table_metadata(&database, "events", sync)
                .await
                .unwrap()
        );
        assert_eq!(history.definition_calls.load(Ordering::SeqCst), 1);
        assert_eq!(history.latest_commit_calls.load(Ordering::SeqCst), 0);
        let requests = server.received_requests().await.unwrap();
        assert!(requests.iter().all(|r| r.method == "GET"));
    }

    // 2. Row-tracking domain removed between published v1 and current v10:
    //    must NOT short-circuit; calls latest_metadata_commit and publishes domain removal.
    {
        let server = MockServer::start().await;
        mount_delta_config_ok(&server).await;
        mount_load_table(
            &server,
            ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "metadata": {
                    "table-uuid": DELTA_TABLE_ID,
                    "table-type": "EXTERNAL",
                    "last-commit-version": 1,
                    "etag": "etag-123",
                    "properties": {
                        "delta.rowTracking.rowIdHighWaterMark": "1"
                    }
                }
            })),
        )
        .await;
        Mock::given(method("POST"))
            .and(path(DELTA_TABLE_PATH))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({})))
            .expect(1)
            .mount(&server)
            .await;
        let provider = mock_provider(&server, "main");
        let published = DeltaCommitActions {
            base_metadata: Some(base_metadata.clone()),
            base_protocol: Some(base_protocol.clone()),
            base_domain_metadata: vec![DeltaDomainMetadataInfo {
                domain: "delta.rowTracking".to_string(),
                configuration: r#"{"rowIdHighWaterMark":1}"#.to_string(),
                removed: false,
            }],
            ..Default::default()
        };
        let current = DeltaCommitActions {
            base_metadata: Some(base_metadata.clone()),
            base_protocol: Some(base_protocol.clone()),
            base_domain_metadata: vec![],
            ..Default::default()
        };
        let history = Arc::new(CountingHistory {
            published,
            latest_commit: Some((7, 1_700_000_007_000)),
            definition_calls: AtomicUsize::new(0),
            latest_commit_calls: AtomicUsize::new(0),
        });
        let sync = DeltaCatalogMetadataSync {
            table_id: Some(DELTA_TABLE_ID.to_string()),
            table_uri: Some("s3://bucket/events".to_string()),
            is_external: true,
            version: 10,
            timestamp: 1_700_000_010_000,
            delta_log: current,
            history: Some(history.clone()),
        };
        assert!(
            provider
                .sync_delta_table_metadata(&database, "events", sync)
                .await
                .unwrap()
        );
        assert_eq!(history.definition_calls.load(Ordering::SeqCst), 1);
        assert_eq!(history.latest_commit_calls.load(Ordering::SeqCst), 1);
        server.verify().await;
    }

    // 3. Row-tracking domain newly present (absent at published v1, present at current v10):
    //    must NOT short-circuit; calls latest_metadata_commit.
    {
        let server = MockServer::start().await;
        mount_external_table(&server, 1).await;
        let provider = mock_provider(&server, "main");
        let published = DeltaCommitActions {
            base_metadata: Some(base_metadata.clone()),
            base_protocol: Some(base_protocol.clone()),
            base_domain_metadata: vec![],
            ..Default::default()
        };
        let current = DeltaCommitActions {
            base_metadata: Some(base_metadata),
            base_protocol: Some(base_protocol),
            base_domain_metadata: vec![DeltaDomainMetadataInfo {
                domain: "delta.rowTracking".to_string(),
                configuration: r#"{"rowIdHighWaterMark":1}"#.to_string(),
                removed: false,
            }],
            ..Default::default()
        };
        let history = Arc::new(CountingHistory {
            published,
            latest_commit: None,
            definition_calls: AtomicUsize::new(0),
            latest_commit_calls: AtomicUsize::new(0),
        });
        let sync = DeltaCatalogMetadataSync {
            table_id: Some(DELTA_TABLE_ID.to_string()),
            table_uri: Some("s3://bucket/events".to_string()),
            is_external: true,
            version: 10,
            timestamp: 1_700_000_010_000,
            delta_log: current,
            history: Some(history.clone()),
        };
        assert!(
            provider
                .sync_delta_table_metadata(&database, "events", sync)
                .await
                .unwrap()
        );
        assert_eq!(history.definition_calls.load(Ordering::SeqCst), 1);
        assert_eq!(history.latest_commit_calls.load(Ordering::SeqCst), 1);
    }

    // 4. Cleaned-up published version (`definition` returns None) with many subsequent
    //    data-only commits bounds `latest_metadata_commit` to the recovery window instead
    //    of scanning from `last_commit_version + 1`.
    {
        use std::sync::Mutex;

        struct RecordingRangeHistory {
            ranges: Mutex<Vec<(i64, i64)>>,
        }

        #[async_trait::async_trait]
        impl DeltaMetadataHistory for RecordingRangeHistory {
            async fn definition(
                &self,
                _version: i64,
            ) -> datafusion_common::Result<Option<DeltaCommitActions>> {
                Ok(None)
            }

            async fn latest_metadata_commit(
                &self,
                start: i64,
                end: i64,
            ) -> datafusion_common::Result<Option<(i64, i64)>> {
                self.ranges.lock().unwrap().push((start, end));
                Ok(None)
            }
        }

        let server = MockServer::start().await;
        mount_external_table(&server, 0).await;
        let provider = mock_provider(&server, "main");
        let history = Arc::new(RecordingRangeHistory {
            ranges: Mutex::new(vec![]),
        });
        let sync = DeltaCatalogMetadataSync {
            table_id: Some(DELTA_TABLE_ID.to_string()),
            table_uri: Some("s3://bucket/events".to_string()),
            is_external: true,
            version: 10_000,
            timestamp: 1_700_010_000_000,
            delta_log: DeltaCommitActions {
                base_metadata: Some(DeltaMetadataInfo {
                    schema_string: serde_json::json!({
                        "type": "struct",
                        "fields": [{"name": "id", "type": "integer", "nullable": false, "metadata": {}}]
                    })
                    .to_string(),
                    partition_columns: vec![],
                    configuration: BTreeMap::new(),
                    description: None,
                }),
                ..Default::default()
            },
            history: Some(history.clone()),
        };
        assert!(
            provider
                .sync_delta_table_metadata(&database, "events", sync)
                .await
                .unwrap()
        );
        assert_eq!(*history.ranges.lock().unwrap(), vec![(9_937, 10_000)]);
    }

    // 5. Retained published v0 differs from current v100, and the missed DDL at v1 predates
    //    the 64-version recovery window (v37..=v100 has only data commits): must return Conflict
    //    requiring catalog refresh instead of silently reporting Ok(true).
    {
        let server = MockServer::start().await;
        mount_external_table(&server, 0).await;
        let provider = mock_provider(&server, "main");
        let published = DeltaCommitActions {
            base_metadata: Some(DeltaMetadataInfo {
                schema_string: serde_json::json!({
                    "type": "struct",
                    "fields": [{"name": "id", "type": "integer", "nullable": false, "metadata": {}}]
                })
                .to_string(),
                partition_columns: vec![],
                configuration: BTreeMap::new(),
                description: None,
            }),
            ..Default::default()
        };
        let current = DeltaCommitActions {
            base_metadata: Some(DeltaMetadataInfo {
                schema_string: serde_json::json!({
                    "type": "struct",
                    "fields": [{"name": "id", "type": "integer", "nullable": false, "metadata": {}}]
                })
                .to_string(),
                partition_columns: vec![],
                configuration: BTreeMap::from([("missed.ddl".to_string(), "yes".to_string())]),
                description: None,
            }),
            ..Default::default()
        };
        let history = Arc::new(CountingHistory {
            published,
            latest_commit: None,
            definition_calls: AtomicUsize::new(0),
            latest_commit_calls: AtomicUsize::new(0),
        });
        let sync = DeltaCatalogMetadataSync {
            table_id: Some(DELTA_TABLE_ID.to_string()),
            table_uri: Some("s3://bucket/events".to_string()),
            is_external: true,
            version: 100,
            timestamp: 1_700_000_100_000,
            delta_log: current,
            history: Some(history.clone()),
        };
        let err = provider
            .sync_delta_table_metadata(&database, "events", sync)
            .await
            .unwrap_err();
        assert!(
            matches!(&err, CatalogError::Conflict(msg) if msg.contains("out of sync") && msg.contains("Refresh the catalog")),
            "{err}"
        );
        assert_eq!(history.definition_calls.load(Ordering::SeqCst), 1);
        assert_eq!(history.latest_commit_calls.load(Ordering::SeqCst), 1);
    }
}

#[tokio::test]
async fn test_external_delta_sync_removes_intermediate_set_then_unset_property_and_keeps_catalog_only()
 {
    use std::sync::Arc;

    use sail_common_datafusion::catalog::delta::DeltaMetadataHistory;

    struct IntermediateHistory {
        definitions: BTreeMap<i64, DeltaCommitActions>,
        metadata_commits: Vec<(i64, i64)>,
    }

    #[async_trait::async_trait]
    impl DeltaMetadataHistory for IntermediateHistory {
        async fn definition(
            &self,
            version: i64,
        ) -> datafusion_common::Result<Option<DeltaCommitActions>> {
            Ok(self.definitions.get(&version).cloned())
        }

        async fn latest_metadata_commit(
            &self,
            start: i64,
            end: i64,
        ) -> datafusion_common::Result<Option<(i64, i64)>> {
            Ok(self
                .metadata_commits
                .iter()
                .rev()
                .copied()
                .find(|(v, _)| *v >= start && *v <= end))
        }
    }

    let schema = serde_json::json!({
        "type": "struct",
        "fields": [{"name": "id", "type": "integer", "nullable": false, "metadata": {}}]
    })
    .to_string();
    let meta = |pairs: &[(&str, &str)]| DeltaMetadataInfo {
        schema_string: schema.clone(),
        partition_columns: vec![],
        configuration: pairs
            .iter()
            .map(|(k, v)| ((*k).to_string(), (*v).to_string()))
            .collect(),
        description: None,
    };

    // v0 (published in Unity): {}, Unity also has catalog-only `p=v` and `governance.retention=business`.
    // v1 (failed sync): SET p=v
    // v2 (failed sync): UNSET p
    // v3 (this commit): SET unrelated=1
    let history = Arc::new(IntermediateHistory {
        definitions: BTreeMap::from([
            (
                0,
                DeltaCommitActions {
                    base_metadata: Some(meta(&[])),
                    ..Default::default()
                },
            ),
            (
                1,
                DeltaCommitActions {
                    base_metadata: Some(meta(&[("p", "v")])),
                    ..Default::default()
                },
            ),
            (
                2,
                DeltaCommitActions {
                    base_metadata: Some(meta(&[])),
                    ..Default::default()
                },
            ),
        ]),
        metadata_commits: vec![(1, 1_700_000_001_000), (2, 1_700_000_002_000)],
    });

    let server = MockServer::start().await;
    mount_delta_config_ok(&server).await;
    mount_load_table(
        &server,
        ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "metadata": {
                "table-uuid": DELTA_TABLE_ID,
                "table-type": "EXTERNAL",
                "last-commit-version": 0,
                "etag": "etag-123",
                "properties": {
                    "p": "v",
                    "governance.retention": "business"
                }
            }
        })),
    )
    .await;
    Mock::given(method("POST"))
        .and(path(DELTA_TABLE_PATH))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({})))
        .expect(1)
        .mount(&server)
        .await;

    let provider = mock_provider(&server, "main");
    let database = Namespace::try_from(vec!["default"]).unwrap();
    let sync = DeltaCatalogMetadataSync {
        table_id: Some(DELTA_TABLE_ID.to_string()),
        table_uri: Some("s3://bucket/events".to_string()),
        is_external: true,
        version: 3,
        timestamp: 1_700_000_003_000,
        delta_log: DeltaCommitActions {
            base_metadata: Some(meta(&[])),
            metadata: Some(meta(&[("unrelated", "1")])),
            ..Default::default()
        },
        history: Some(history),
    };
    assert!(
        provider
            .sync_delta_table_metadata(&database, "events", sync)
            .await
            .unwrap()
    );
    server.verify().await;

    let requests = server.received_requests().await.unwrap();
    let body: serde_json::Value = requests.last().unwrap().body_json().unwrap();
    let updates = body["updates"].as_array().unwrap();
    let set_props = updates
        .iter()
        .find(|u| u["action"] == "set-properties")
        .unwrap();
    assert_eq!(set_props["updates"], serde_json::json!({"unrelated": "1"}));
    let remove_props = updates
        .iter()
        .find(|u| u["action"] == "remove-properties")
        .unwrap();
    assert_eq!(remove_props["removals"], serde_json::json!(["p"]));
}
