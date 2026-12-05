// SPDX-License-Identifier: Apache-2.0

use std::time::Duration;

use sail_catalog::error::{CatalogError, CatalogObject, CatalogResult};
use sail_catalog::lakehouse::{
    DeltaCommitOutcome, DeltaRatifiedCommit, DeltaRatifiedCommitResponse,
};
use sail_catalog::provider::{CatalogProvider, Namespace};
use sail_common_datafusion::catalog::delta::{
    DeltaCatalogCommit, DeltaCommitActions, DeltaDomainMetadataInfo, DeltaMetadataInfo,
    DeltaProtocolInfo,
};
use wiremock::matchers::{method, path};
use wiremock::{Mock, MockServer, ResponseTemplate};

use super::*;
use crate::provider::commit::{
    delta_metadata_updates, delta_update_table_request, is_delta_derived_property,
};
use crate::provider::delta_api::delta_schema_to_wire_type;

#[tokio::test]
async fn test_delta_ratified_commits_use_delta_api() {
    let server = MockServer::start().await;
    mount_delta_config_ok(&server).await;
    // The server returns the commits in descending version order.
    Mock::given(method("GET"))
        .and(path(DELTA_TABLE_PATH))
        .respond_with(
            ResponseTemplate::new(200).set_body_json(delta_load_table_json(
                DELTA_TABLE_ID,
                Some(vec![5, 4, 3, 2]),
                Some(5),
            )),
        )
        .mount(&server)
        .await;

    let provider = mock_provider(&server, "main");
    let database = Namespace::try_from(vec!["default"]).unwrap();
    let response = provider
        .get_delta_ratified_commits(&database, "events", delta_ratified_commit_request(3, None))
        .await
        .unwrap();
    assert_eq!(response.latest_table_version, 5);
    assert_eq!(
        response
            .commits
            .iter()
            .map(|commit| commit.version)
            .collect::<Vec<_>>(),
        vec![3, 4, 5]
    );
    assert_eq!(
        response.commits[0],
        DeltaRatifiedCommit {
            version: 3,
            timestamp: 1700000000003,
            file_name: "00000000000000000003.uuid.json".to_string(),
            file_size: 103,
            file_modification_timestamp: 1700000001003,
        }
    );

    let response = provider
        .get_delta_ratified_commits(
            &database,
            "events",
            delta_ratified_commit_request(3, Some(4)),
        )
        .await
        .unwrap();
    assert_eq!(response.latest_table_version, 5);
    assert_eq!(
        response
            .commits
            .iter()
            .map(|commit| commit.version)
            .collect::<Vec<_>>(),
        vec![3, 4]
    );

    // The API is negotiated only once and the legacy endpoints are not used: the table
    // is the one of the context, whose ID is compared with the loaded table.
    let targets = vec![DELTA_CONFIG_TARGET, DELTA_TABLE_TARGET, DELTA_TABLE_TARGET];
    assert_eq!(received_targets(&server).await, targets);

    // A context without the ID or the location of the table is the one of a table that
    // the statement itself registered. The table is looked up for them.
    mount_legacy_delta_table(&server).await;
    let mut targets = targets;
    for (table_id, table_uri) in [
        (None, Some(DELTA_TABLE_URI)),
        (Some(DELTA_TABLE_ID), None),
        (None, None),
    ] {
        let mut request = delta_ratified_commit_request(4, None);
        request.context.table_identity = CatalogTableIdentity {
            table_id: table_id.map(str::to_string),
            table_uri: table_uri.map(str::to_string),
        };
        let response = provider
            .get_delta_ratified_commits(&database, "events", request)
            .await
            .unwrap();
        assert_eq!(response, ratified_commits(5, &[4, 5]));
        targets.extend([LEGACY_TABLE_TARGET, DELTA_TABLE_TARGET]);
        assert_eq!(
            received_targets(&server).await,
            targets,
            "{table_id:?} {table_uri:?}"
        );
    }
}

/// The commits of a table whose context has no table ID are requested with the ID and
/// the location of the table that the catalog returns.
#[tokio::test]
async fn test_delta_ratified_commits_look_up_a_table_without_identity() {
    let request = || {
        let mut request = delta_ratified_commit_request(1, None);
        request.context.table_identity.table_id = None;
        // The location of the catalog is used with its ID.
        request.context.table_identity.table_uri = Some("s3://bucket/other".to_string());
        request
    };
    let database = Namespace::try_from(vec!["default"]).unwrap();

    // A server without the Delta REST API.
    let server = MockServer::start().await;
    mount_delta_config(&server, ResponseTemplate::new(404)).await;
    mount_legacy_delta_table(&server).await;
    Mock::given(method("GET"))
        .and(path("/delta/preview/commits"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "commits": [{
                "version": 2,
                "timestamp": 1700000000002i64,
                "file_name": "00000000000000000002.uuid.json",
                "file_size": 102,
                "file_modification_timestamp": 1700000001002i64
            }],
            "latest_table_version": 2
        })))
        .mount(&server)
        .await;
    let provider = mock_provider(&server, "main");
    let response = provider
        .get_delta_ratified_commits(&database, "events", request())
        .await
        .unwrap();
    assert_eq!(response, ratified_commits(2, &[2]));
    assert_eq!(
        received_targets(&server).await,
        vec![
            DELTA_CONFIG_TARGET,
            DELTA_TABLE_TARGET,
            LEGACY_TABLE_TARGET,
            "GET /delta/preview/commits",
        ]
    );
    let requests = server.received_requests().await.unwrap();
    let body: serde_json::Value = serde_json::from_slice(&requests[3].body).unwrap();
    assert_eq!(
        body,
        serde_json::json!({
            "table_id": DELTA_TABLE_ID,
            "table_uri": DELTA_TABLE_URI,
            "start_version": 1
        })
    );

    // A server with the Delta REST API, whose table is compared with the ID.
    for (table_uuid, matched) in [
        (DELTA_TABLE_ID, true),
        ("00000000-0000-0000-0000-000000000000", false),
    ] {
        let server = MockServer::start().await;
        mount_delta_config_ok(&server).await;
        mount_legacy_delta_table(&server).await;
        let table = delta_load_table_json(table_uuid, Some(vec![2, 1, 0]), Some(2));
        mount_load_table(&server, ResponseTemplate::new(200).set_body_json(table)).await;
        let provider = mock_provider(&server, "main");
        let result = provider
            .get_delta_ratified_commits(&database, "events", request())
            .await;
        if matched {
            assert_eq!(result.unwrap(), ratified_commits(2, &[1, 2]));
        } else {
            let error = result.unwrap_err();
            assert!(
                matches!(&error, CatalogError::InvalidArgument(message) if message.contains("table id mismatch")),
                "{error:?}"
            );
        }
        assert_eq!(
            received_targets(&server).await,
            vec![DELTA_CONFIG_TARGET, LEGACY_TABLE_TARGET, DELTA_TABLE_TARGET]
        );
    }

    // The table of the catalog has no table ID either, so no commits are requested.
    let server = MockServer::start().await;
    mount_delta_config_ok(&server).await;
    mount_legacy_table(&server, "MANAGED", "DELTA", None, serde_json::json!({})).await;
    let provider = mock_provider(&server, "main");
    let error = provider
        .get_delta_ratified_commits(&database, "events", request())
        .await
        .unwrap_err();
    assert!(
        matches!(&error, CatalogError::InvalidArgument(message)
            if message.contains("`events` has no table ID or no location")),
        "{error:?}"
    );
    assert_eq!(
        received_targets(&server).await,
        vec![DELTA_CONFIG_TARGET, LEGACY_TABLE_TARGET]
    );
}

/// Requests the ratified commits of the table that the catalog resolved, from a server
/// with the Delta REST API that answers the request for the table with the response.
async fn ratified_commits_of(
    response: ResponseTemplate,
) -> CatalogResult<DeltaRatifiedCommitResponse> {
    let server = MockServer::start().await;
    mount_delta_config_ok(&server).await;
    mount_load_table(&server, response).await;
    let database = Namespace::try_from(vec!["default"]).unwrap();
    mock_provider(&server, "main")
        .get_delta_ratified_commits(&database, "events", delta_ratified_commit_request(1, None))
        .await
}

#[tokio::test]
async fn test_delta_ratified_commits_without_latest_table_version() {
    let table = delta_load_table_json(DELTA_TABLE_ID, None, None);
    let response = ratified_commits_of(ResponseTemplate::new(200).set_body_json(table))
        .await
        .unwrap();
    assert_eq!(response.latest_table_version, -1);
    assert!(response.commits.is_empty());
}

#[tokio::test]
async fn test_delta_ratified_commits_table_id_mismatch() {
    let table = delta_load_table_json(
        "00000000-0000-0000-0000-000000000000",
        Some(vec![1]),
        Some(1),
    );
    let error = ratified_commits_of(ResponseTemplate::new(200).set_body_json(table))
        .await
        .unwrap_err();
    assert!(
        matches!(&error, CatalogError::InvalidArgument(message) if message.contains("table id mismatch")),
        "{error:?}"
    );
}

#[tokio::test]
async fn test_delta_ratified_commits_table_not_found() {
    let error = ratified_commits_of(ResponseTemplate::new(404))
        .await
        .unwrap_err();
    assert!(
        matches!(error, CatalogError::NotFound(CatalogObject::Table, _)),
        "{error:?}"
    );
}

#[tokio::test]
async fn test_delta_commits_fall_back_to_legacy_api() {
    for status in [404, 501, 400] {
        let server = MockServer::start().await;
        mount_delta_config(&server, ResponseTemplate::new(status)).await;
        Mock::given(method("GET"))
            .and(path("/delta/preview/commits"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "commits": [{
                    "version": 2,
                    "timestamp": 1700000000002i64,
                    "file_name": "00000000000000000002.uuid.json",
                    "file_size": 102,
                    "file_modification_timestamp": 1700000001002i64
                }],
                "latest_table_version": 2
            })))
            .mount(&server)
            .await;
        // The legacy endpoint returns a plain text body on success.
        Mock::given(method("POST"))
            .and(path("/delta/preview/commits"))
            .respond_with(ResponseTemplate::new(200).set_body_string("200 OK"))
            .mount(&server)
            .await;

        let provider = mock_provider(&server, "main");
        let database = Namespace::try_from(vec!["default"]).unwrap();
        let response = provider
            .get_delta_ratified_commits(&database, "events", delta_ratified_commit_request(1, None))
            .await
            .unwrap();
        assert_eq!(response.latest_table_version, 2);
        assert_eq!(response.commits.len(), 1);
        assert_eq!(response.commits[0].version, 2);

        // A commit that changes the table metadata sends the legacy metadata only,
        // which is derived from the metadata action of the commit.
        let mut commit = legacy_delta_commit(3);
        let mut request = commit.clone();
        request["delta_log"] = serde_json::json!({
            "metaData": delta_log_metadata(&["id"], &["id"], Some("events"), &[]),
            "baseMetaData": delta_log_metadata(&["id"], &[], None, &[]),
            "protocol": delta_log_protocol(&["catalogManaged"]),
        });
        commit["metadata"] = serde_json::json!({
            "description": "events",
            "schema": {"columns": [
                {
                    "name": "id",
                    "nullable": true,
                    "position": 0,
                    "type_text": "long",
                    "type_json": r#"{"name":"id","type":"long","nullable":true,"metadata":{}}"#,
                    "type_name": "LONG",
                    "partition_index": 0
                },
                {
                    "name": "tags",
                    "nullable": true,
                    "position": 1,
                    "type_text": "array<string>",
                    "type_json": r#"{"name":"tags","type":{"type":"array","elementType":"string","containsNull":true},"nullable":true,"metadata":{"comment":"tags"}}"#,
                    "type_name": "ARRAY",
                    "comment": "tags"
                }
            ]},
            "properties": {"properties": {"io.unitycatalog.tableId": DELTA_TABLE_ID}}
        });
        let outcome = provider
            .commit_delta_table(&database, "events", delta_commit_request(request))
            .await
            .unwrap();
        assert!(matches!(outcome, DeltaCommitOutcome::Committed));

        assert_eq!(
            received_targets(&server).await,
            vec![
                // The server has neither endpoint of the Delta REST API, which is
                // asked once.
                "GET /delta/v1/config?catalog=main&protocol-versions=1.0",
                "GET /delta/v1/catalogs/main/schemas/default/tables/events",
                // The table is the one of the context, so it is not looked up.
                "GET /delta/preview/commits",
                "POST /delta/preview/commits",
            ],
            "status {status}"
        );
        // The legacy commits are requested with the ID and the location of the context.
        let requests = server.received_requests().await.unwrap();
        let body: serde_json::Value = serde_json::from_slice(&requests[2].body).unwrap();
        assert_eq!(
            body,
            serde_json::json!({
                "table_id": DELTA_TABLE_ID,
                "table_uri": DELTA_TABLE_URI,
                "start_version": 1
            }),
            "status {status}"
        );
        assert_eq!(
            received_json_bodies(&server, "/delta/preview/commits").await,
            vec![commit]
        );
    }
}

#[tokio::test]
async fn test_delta_commit_uses_delta_api() {
    let mut commit = legacy_delta_commit(6);
    commit["latest_backfilled_version"] = serde_json::json!(5);
    let requirements = serde_json::json!([
        {"type": "assert-table-uuid", "uuid": DELTA_TABLE_ID}
    ]);
    assert_eq!(
        delta_api_commit_bodies(vec![legacy_delta_commit(5), commit]).await,
        vec![
            serde_json::json!({
                "requirements": requirements,
                "updates": [
                    {"action": "add-commit", "commit": delta_commit_json(5)}
                ]
            }),
            serde_json::json!({
                "requirements": requirements,
                "updates": [
                    {"action": "add-commit", "commit": delta_commit_json(6)},
                    {"action": "set-latest-backfilled-version", "latest-published-version": 5}
                ]
            }),
        ]
    );
}

/// Returns a metadata action in the form of the Delta log.
fn delta_log_metadata(
    columns: &[&str],
    partition_columns: &[&str],
    description: Option<&str>,
    configuration: &[(&str, &str)],
) -> serde_json::Value {
    let mut fields = columns
        .iter()
        .map(|column| {
            serde_json::json!({
                "name": column,
                "type": "long",
                "nullable": true,
                "metadata": {}
            })
        })
        .collect::<Vec<_>>();
    fields.push(serde_json::json!({
        "name": "tags",
        "type": {"type": "array", "elementType": "string", "containsNull": true},
        "nullable": true,
        "metadata": {"comment": "tags"}
    }));
    let schema = serde_json::json!({"type": "struct", "fields": fields});
    let mut metadata = serde_json::json!({
        "id": "metadata-id",
        "name": null,
        "description": description,
        "format": {"provider": "parquet", "options": {}},
        "schemaString": schema.to_string(),
        "partitionColumns": partition_columns,
        "createdTime": 1700000000000i64,
        "configuration": {"io.unitycatalog.tableId": DELTA_TABLE_ID}
    });
    for (key, value) in configuration {
        metadata["configuration"][*key] = serde_json::json!(value);
    }
    metadata
}

fn delta_log_protocol(features: &[&str]) -> serde_json::Value {
    serde_json::json!({
        "minReaderVersion": 3,
        "minWriterVersion": 7,
        "readerFeatures": features,
        "writerFeatures": features,
    })
}

/// Returns the columns of [`delta_log_metadata`] in the form of the Delta REST API.
fn delta_columns_json(columns: &[&str]) -> serde_json::Value {
    let mut fields = columns
        .iter()
        .map(|column| {
            serde_json::json!({
                "name": column,
                "type": "long",
                "nullable": true,
                "metadata": {}
            })
        })
        .collect::<Vec<_>>();
    fields.push(serde_json::json!({
        "name": "tags",
        "type": {"type": "array", "element-type": "string", "contains-null": true},
        "nullable": true,
        "metadata": {"comment": "tags"}
    }));
    serde_json::json!({"type": "struct", "fields": fields})
}

/// A column written from a DataFrame has its Spark field metadata under a single key
/// in the schema of the Delta log, and the catalog has the entries of that metadata.
#[test]
fn test_delta_schema_to_wire_type_field_metadata() {
    let schema = serde_json::json!({
        "type": "struct",
        "fields": [
            {
                "name": "extra",
                "type": "string",
                "nullable": true,
                "metadata": {"SPARK::metadata::json": {}}
            },
            {
                "name": "items",
                "type": {
                    "type": "array",
                    "elementType": {
                        "type": "struct",
                        "fields": [{
                            "name": "x",
                            "type": "integer",
                            "nullable": true,
                            "metadata": {
                                "SPARK::metadata::json": "{\"comment\":\"x\",\"k\":1}",
                                "delta.columnMapping.id": 2
                            }
                        }]
                    },
                    "containsNull": true
                },
                "nullable": true,
                "metadata": {"delta.columnMapping.id": 1, "comment": "items"}
            },
            {"name": "plain", "type": "long", "nullable": false}
        ]
    });
    assert_eq!(
        delta_schema_to_wire_type(&schema).unwrap(),
        serde_json::json!({
            "type": "struct",
            "fields": [
                {"name": "extra", "type": "string", "nullable": true, "metadata": {}},
                {
                    "name": "items",
                    "type": {
                        "type": "array",
                        "element-type": {
                            "type": "struct",
                            "fields": [{
                                "name": "x",
                                "type": "integer",
                                "nullable": true,
                                "metadata": {
                                    "comment": "x",
                                    "k": 1,
                                    "delta.columnMapping.id": 2
                                }
                            }]
                        },
                        "contains-null": true
                    },
                    "nullable": true,
                    "metadata": {"delta.columnMapping.id": 1, "comment": "items"}
                },
                {"name": "plain", "type": "long", "nullable": false, "metadata": {}}
            ]
        })
    );
}

/// The Spark field metadata that cannot be sent as entries of the field metadata is an
/// error, as it is for the legacy API, so the keys that only Sail uses are never sent.
#[test]
fn test_delta_schema_to_wire_type_invalid_spark_field_metadata() {
    for (metadata, expected) in [
        (
            serde_json::json!({"SPARK::metadata::json": "{"}),
            "contains invalid JSON",
        ),
        (
            serde_json::json!({"SPARK::metadata::json": "[]"}),
            "must contain a JSON object",
        ),
        (
            serde_json::json!({"SPARK::metadata::json": 1}),
            "must contain a JSON object",
        ),
    ] {
        let field = serde_json::json!({
            "name": "c",
            "type": "long",
            "nullable": true,
            "metadata": metadata,
        });
        let nested = serde_json::json!({
            "type": "struct",
            "fields": [{
                "name": "items",
                "type": {
                    "type": "array",
                    "elementType": {"type": "struct", "fields": [field]},
                    "containsNull": true
                },
                "nullable": true,
                "metadata": {}
            }]
        });
        let result = delta_schema_to_wire_type(&nested);
        assert!(
            matches!(&result, Err(error) if error.contains(expected)),
            "{result:?}"
        );
        let metadata = |schema: &serde_json::Value| DeltaMetadataInfo {
            schema_string: schema.to_string(),
            partition_columns: vec![],
            configuration: Default::default(),
            description: None,
        };
        let result = delta_metadata_updates(
            &metadata(&serde_json::json!({"type": "struct", "fields": []})),
            &metadata(&nested),
            &mut vec![],
        );
        assert!(
            matches!(&result, Err(CatalogError::InvalidArgument(error))
                if error.starts_with("Invalid Delta commit payload: ")
                    && error.contains(expected)),
            "{result:?}"
        );
    }
    let invalid = DeltaMetadataInfo {
        schema_string: "{".to_string(),
        partition_columns: vec![],
        configuration: Default::default(),
        description: None,
    };
    let result = delta_metadata_updates(&invalid, &invalid, &mut vec![]);
    assert!(
        matches!(&result, Err(CatalogError::InvalidArgument(error))
            if error.starts_with("Invalid Delta commit payload: invalid schema: ")),
        "{result:?}"
    );
}

/// Each type of a column in the Delta log has its form in the Delta REST API, where the
/// properties of array types and map types are named differently at any depth.
#[test]
fn test_delta_schema_to_wire_type_for_each_delta_type() {
    let field = |name: &str, data_type: serde_json::Value| serde_json::json!({"name": name, "type": data_type, "nullable": true, "metadata": {}});
    let struct_of =
        |fields: Vec<serde_json::Value>| serde_json::json!({"type": "struct", "fields": fields});
    for primitive in [
        "boolean",
        "byte",
        "short",
        "integer",
        "long",
        "float",
        "double",
        "string",
        "binary",
        "date",
        "timestamp",
        "timestamp_ntz",
        "decimal(10,2)",
        "decimal(38,0)",
        "variant",
    ] {
        let schema = struct_of(vec![field("c", serde_json::json!(primitive))]);
        assert_eq!(
            delta_schema_to_wire_type(&schema).unwrap(),
            schema,
            "{primitive}"
        );
    }

    let schema = struct_of(vec![
        field(
            "m",
            serde_json::json!({
                "type": "map",
                "keyType": "string",
                "valueType": {
                    "type": "array",
                    "elementType": {
                        "type": "struct",
                        "fields": [{"name": "x", "type": "timestamp_ntz", "nullable": false}]
                    },
                    "containsNull": false
                },
                "valueContainsNull": true
            }),
        ),
        field(
            "a",
            serde_json::json!({
                "type": "array",
                "elementType": {
                    "type": "map",
                    "keyType": {
                        "type": "array",
                        "elementType": "integer",
                        "containsNull": false
                    },
                    "valueType": "decimal(5,1)",
                    "valueContainsNull": false
                },
                "containsNull": true
            }),
        ),
        field(
            "s",
            struct_of(vec![field(
                "v",
                serde_json::json!({
                    "type": "array",
                    "elementType": "variant",
                    "containsNull": true
                }),
            )]),
        ),
    ]);
    assert_eq!(
        delta_schema_to_wire_type(&schema).unwrap(),
        struct_of(vec![
            field(
                "m",
                serde_json::json!({
                    "type": "map",
                    "key-type": "string",
                    "value-type": {
                        "type": "array",
                        "element-type": {
                            "type": "struct",
                            "fields": [{
                                "name": "x",
                                "type": "timestamp_ntz",
                                "nullable": false,
                                "metadata": {}
                            }]
                        },
                        "contains-null": false
                    },
                    "value-contains-null": true
                }),
            ),
            field(
                "a",
                serde_json::json!({
                    "type": "array",
                    "element-type": {
                        "type": "map",
                        "key-type": {
                            "type": "array",
                            "element-type": "integer",
                            "contains-null": false
                        },
                        "value-type": "decimal(5,1)",
                        "value-contains-null": false
                    },
                    "contains-null": true
                }),
            ),
            field(
                "s",
                struct_of(vec![field(
                    "v",
                    serde_json::json!({
                        "type": "array",
                        "element-type": "variant",
                        "contains-null": true
                    }),
                )]),
            ),
        ])
    );
}

/// Commits to a server with the Delta REST API and returns the bodies of the update
/// table requests.
async fn delta_api_commit_bodies(commits: Vec<serde_json::Value>) -> Vec<serde_json::Value> {
    let server = MockServer::start().await;
    mount_delta_config_ok(&server).await;
    Mock::given(method("POST"))
        .and(path(DELTA_TABLE_PATH))
        .respond_with(
            ResponseTemplate::new(200).set_body_json(delta_load_table_json(
                DELTA_TABLE_ID,
                Some(vec![5]),
                Some(5),
            )),
        )
        .mount(&server)
        .await;
    let provider = mock_provider(&server, "main");
    let database = Namespace::try_from(vec!["default"]).unwrap();
    let count = commits.len();
    for commit in commits {
        let outcome = provider
            .commit_delta_table(&database, "events", delta_commit_request(commit))
            .await
            .unwrap();
        assert!(matches!(outcome, DeltaCommitOutcome::Committed));
    }
    let mut targets = vec!["GET /delta/v1/config?catalog=main&protocol-versions=1.0".to_string()];
    targets.extend(std::iter::repeat_n(
        format!("POST {DELTA_TABLE_PATH}"),
        count,
    ));
    assert_eq!(received_targets(&server).await, targets);
    received_json_bodies(&server, DELTA_TABLE_PATH).await
}

#[tokio::test]
async fn test_delta_commit_with_schema_change_uses_delta_api() {
    let base = delta_log_metadata(&["id"], &[], None, &[]);
    // ALTER TABLE ADD COLUMNS.
    let mut add_column = legacy_delta_commit(5);
    add_column["delta_log"] = serde_json::json!({
        "metaData": delta_log_metadata(&["id", "value"], &[], None, &[]),
        "baseMetaData": base,
    });
    // A write that evolves the schema.
    let mut append = legacy_delta_commit(6);
    append["latest_backfilled_version"] = serde_json::json!(5);
    append["delta_log"] = serde_json::json!({
        "metaData": delta_log_metadata(&["id", "value", "extra"], &[], None, &[]),
        "baseMetaData": delta_log_metadata(&["id", "value"], &[], None, &[]),
    });
    // A write that replaces the schema, the partition columns, and the protocol.
    let mut replace = legacy_delta_commit(7);
    replace["delta_log"] = serde_json::json!({
        "metaData": delta_log_metadata(&["day"], &["day"], None, &[]),
        "baseMetaData": delta_log_metadata(&["id", "value", "extra"], &[], None, &[]),
        "protocol": delta_log_protocol(&["catalogManaged", "deletionVectors"]),
    });
    // The metadata action of a commit that is the same as the metadata of the table.
    let mut unchanged = legacy_delta_commit(8);
    unchanged["delta_log"] = serde_json::json!({
        "metaData": delta_log_metadata(&["day"], &["day"], None, &[]),
        "baseMetaData": delta_log_metadata(&["day"], &["day"], None, &[]),
        "protocol": delta_log_protocol(&["catalogManaged", "deletionVectors"]),
        "baseProtocol": delta_log_protocol(&["catalogManaged", "deletionVectors"]),
    });

    let requirements = serde_json::json!([
        {"type": "assert-table-uuid", "uuid": DELTA_TABLE_ID}
    ]);
    assert_eq!(
        delta_api_commit_bodies(vec![add_column, append, replace, unchanged]).await,
        vec![
            serde_json::json!({
                "requirements": requirements,
                "updates": [
                    {"action": "add-commit", "commit": delta_commit_json(5)},
                    {"action": "set-columns", "columns": delta_columns_json(&["id", "value"])}
                ]
            }),
            serde_json::json!({
                "requirements": requirements,
                "updates": [
                    {"action": "add-commit", "commit": delta_commit_json(6)},
                    {"action": "set-latest-backfilled-version", "latest-published-version": 5},
                    {
                        "action": "set-columns",
                        "columns": delta_columns_json(&["id", "value", "extra"])
                    }
                ]
            }),
            serde_json::json!({
                "requirements": requirements,
                "updates": [
                    {"action": "add-commit", "commit": delta_commit_json(7)},
                    {"action": "set-columns", "columns": delta_columns_json(&["day"])},
                    {"action": "set-partition-columns", "partition-columns": ["day"]},
                    {
                        "action": "set-protocol",
                        "protocol": {
                            "min-reader-version": 3,
                            "min-writer-version": 7,
                            "reader-features": ["catalogManaged", "deletionVectors"],
                            "writer-features": ["catalogManaged", "deletionVectors"]
                        }
                    }
                ]
            }),
            serde_json::json!({
                "requirements": requirements,
                "updates": [
                    {"action": "add-commit", "commit": delta_commit_json(8)}
                ]
            }),
        ]
    );
}

#[tokio::test]
async fn test_delta_commit_with_property_and_comment_changes_uses_delta_api() {
    let base = delta_log_metadata(
        &["id"],
        &["id"],
        Some("events"),
        &[
            ("owner", "a"),
            ("team", "x"),
            ("stale", "1"),
            ("delta.feature.catalogManaged", "supported"),
            ("delta.rowTracking.rowIdHighWaterMark", "3"),
        ],
    );
    // ALTER TABLE SET TBLPROPERTIES and ALTER TABLE UNSET TBLPROPERTIES. The properties
    // that the catalog derives from the protocol, the domain metadata, and the commits
    // are not sent, since the server refuses them.
    let mut properties = legacy_delta_commit(5);
    properties["delta_log"] = serde_json::json!({
        "metaData": delta_log_metadata(
            &["id"],
            &["id"],
            Some("events"),
            &[
                ("owner", "b"),
                ("team", "x"),
                ("added", "2"),
                ("delta.minWriterVersion", "7"),
                ("delta.lastUpdateVersion", "4"),
                ("clusteringColumns", r#"[["id"]]"#),
            ],
        ),
        "baseMetaData": base,
    });
    let mut comment = legacy_delta_commit(6);
    comment["delta_log"] = serde_json::json!({
        "metaData": delta_log_metadata(&["id"], &["id"], Some("all events"), &[]),
        "baseMetaData": delta_log_metadata(&["id"], &["id"], Some("events"), &[]),
    });
    let mut no_comment = legacy_delta_commit(7);
    no_comment["delta_log"] = serde_json::json!({
        "metaData": delta_log_metadata(&["id"], &["id"], None, &[]),
        "baseMetaData": delta_log_metadata(&["id"], &["id"], Some("all events"), &[]),
    });

    let requirements = serde_json::json!([
        {"type": "assert-table-uuid", "uuid": DELTA_TABLE_ID}
    ]);
    assert_eq!(
        delta_api_commit_bodies(vec![properties, comment, no_comment]).await,
        vec![
            serde_json::json!({
                "requirements": requirements,
                "updates": [
                    {"action": "add-commit", "commit": delta_commit_json(5)},
                    {"action": "set-properties", "updates": {"owner": "b", "added": "2"}},
                    {"action": "remove-properties", "removals": ["stale"]}
                ]
            }),
            serde_json::json!({
                "requirements": requirements,
                "updates": [
                    {"action": "add-commit", "commit": delta_commit_json(6)},
                    {"action": "set-table-comment", "comment": "all events"}
                ]
            }),
            serde_json::json!({
                "requirements": requirements,
                "updates": [
                    {"action": "add-commit", "commit": delta_commit_json(7)},
                    {"action": "set-table-comment", "comment": ""}
                ]
            }),
        ]
    );
}

/// A commit whose metadata has no form in the legacy commit API, such as the metadata
/// of a table with a variant column, succeeds with the Delta REST API.
#[tokio::test]
async fn test_delta_commit_without_legacy_metadata() {
    let variant = |columns: &[&str]| {
        let mut metadata = delta_log_metadata(columns, &[], None, &[]);
        let schema = serde_json::json!({
            "type": "struct",
            "fields": columns
                .iter()
                .map(|column| {
                    serde_json::json!({
                        "name": column,
                        "type": "variant",
                        "nullable": true,
                        "metadata": {}
                    })
                })
                .collect::<Vec<_>>()
        });
        metadata["schemaString"] = serde_json::json!(schema.to_string());
        (metadata, schema)
    };
    let (base, _) = variant(&["a"]);
    let (metadata, columns) = variant(&["a", "b"]);
    let mut commit = legacy_delta_commit(5);
    commit["delta_log"] = serde_json::json!({"metaData": metadata, "baseMetaData": base});

    assert_eq!(
        delta_api_commit_bodies(vec![commit.clone()]).await,
        vec![serde_json::json!({
            "requirements": [{"type": "assert-table-uuid", "uuid": DELTA_TABLE_ID}],
            "updates": [
                {"action": "add-commit", "commit": delta_commit_json(5)},
                {"action": "set-columns", "columns": columns}
            ]
        })]
    );

    let server = MockServer::start().await;
    mount_delta_config(&server, ResponseTemplate::new(404)).await;
    let provider = mock_provider(&server, "main");
    let database = Namespace::try_from(vec!["default"]).unwrap();
    let error = provider
        .commit_delta_table(&database, "events", delta_commit_request(commit))
        .await
        .unwrap_err();
    assert!(
        matches!(&error, CatalogError::NotSupported(message) if message.contains("variant columns")),
        "{error}"
    );
    assert_eq!(
        received_targets(&server).await,
        vec![
            "GET /delta/v1/config?catalog=main&protocol-versions=1.0",
            "GET /delta/v1/catalogs/main/schemas/default/tables/events",
        ]
    );
}

#[tokio::test]
async fn test_delta_commit_with_domain_metadata_uses_delta_api() {
    // An append to a table with row tracking raises the row ID high-water mark.
    let mut append = legacy_delta_commit(5);
    append["delta_log"] = serde_json::json!({
        "domainMetadata": [{
            "domain": "delta.rowTracking",
            "configuration": r#"{"rowIdHighWaterMark":41}"#,
            "removed": false,
        }],
    });
    // A replacement of a clustered table leaves the table without clustering columns.
    let mut replacement = legacy_delta_commit(7);
    replacement["delta_log"] = serde_json::json!({
        "domainMetadata": [
            {
                "domain": "delta.rowTracking",
                "configuration": r#"{"rowIdHighWaterMark":50}"#,
                "removed": false,
            },
            {
                "domain": "delta.clustering",
                "configuration": r#"{"clusteringColumns":[]}"#,
                "removed": false,
            },
        ],
    });
    let mut removal = legacy_delta_commit(6);
    // The removal of a domain that the catalog does not keep is not sent,
    // since the catalog refuses it.
    removal["delta_log"] = serde_json::json!({
        "domainMetadata": [
            {
                "domain": "delta.rowTracking",
                "configuration": r#"{"rowIdHighWaterMark":41}"#,
                "removed": true,
            },
            {"domain": "app.custom", "configuration": "{}", "removed": true},
            {"domain": "delta.clustering", "configuration": "{}", "removed": true},
        ],
    });
    let requirements = serde_json::json!([
        {"type": "assert-table-uuid", "uuid": DELTA_TABLE_ID}
    ]);
    assert_eq!(
        delta_api_commit_bodies(vec![append, removal, replacement]).await,
        vec![
            serde_json::json!({
                "requirements": requirements,
                "updates": [
                    {"action": "add-commit", "commit": delta_commit_json(5)},
                    {
                        "action": "set-domain-metadata",
                        "updates": {"delta.rowTracking": {"rowIdHighWaterMark": 41}}
                    }
                ]
            }),
            serde_json::json!({
                "requirements": requirements,
                "updates": [
                    {"action": "add-commit", "commit": delta_commit_json(6)},
                    {
                        "action": "remove-domain-metadata",
                        "domains": ["delta.rowTracking", "delta.clustering"]
                    }
                ]
            }),
            serde_json::json!({
                "requirements": requirements,
                "updates": [
                    {"action": "add-commit", "commit": delta_commit_json(7)},
                    {
                        "action": "set-domain-metadata",
                        "updates": {
                            "delta.clustering": {"clusteringColumns": []},
                            "delta.rowTracking": {"rowIdHighWaterMark": 50}
                        }
                    }
                ]
            }),
        ]
    );
}

#[tokio::test]
async fn test_delta_commit_with_metadata_change_expects_current_metadata() {
    let server = MockServer::start().await;
    mount_delta_config_ok(&server).await;
    let provider = mock_provider(&server, "main");
    let database = Namespace::try_from(vec!["default"]).unwrap();
    let mut commit = legacy_delta_commit(5);
    commit["delta_log"] = serde_json::json!({
        "metaData": delta_log_metadata(&["id"], &[], None, &[]),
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

/// The updates of the Delta REST API are derived from the actions of a commit and the
/// metadata and the protocol of the snapshot that the commit is based on.
#[test]
fn test_delta_update_table_request_from_commit_actions() {
    let metadata = |columns: &[&str],
                    partition_columns: &[&str],
                    description: Option<&str>,
                    configuration: &[(&str, &str)]| {
        serde_json::from_value::<DeltaMetadataInfo>(delta_log_metadata(
            columns,
            partition_columns,
            description,
            configuration,
        ))
        .unwrap()
    };
    let protocol = |features: &[&str]| {
        serde_json::from_value::<DeltaProtocolInfo>(delta_log_protocol(features)).unwrap()
    };
    let updates = |delta_log: DeltaCommitActions| {
        let commit = serde_json::from_value::<DeltaCatalogCommit>(legacy_delta_commit(5))
            .map(|commit| DeltaCatalogCommit {
                delta_log,
                ..commit
            })
            .unwrap();
        let request = serde_json::to_value(delta_update_table_request(commit).unwrap()).unwrap();
        assert_eq!(
            request["requirements"],
            serde_json::json!([{"type": "assert-table-uuid", "uuid": DELTA_TABLE_ID}])
        );
        let mut updates = request["updates"].as_array().unwrap().clone();
        assert_eq!(
            updates.remove(0),
            serde_json::json!({"action": "add-commit", "commit": delta_commit_json(5)})
        );
        updates
    };
    let base = metadata(
        &["id"],
        &[],
        Some("events"),
        &[("owner", "a"), ("stale", "1")],
    );
    let base_protocol = protocol(&["catalogManaged"]);

    // The actions of the base snapshot written again change nothing.
    assert_eq!(
        updates(DeltaCommitActions {
            metadata: Some(base.clone()),
            base_metadata: Some(base.clone()),
            protocol: Some(base_protocol.clone()),
            base_protocol: Some(base_protocol.clone()),
            domain_metadata: vec![],
        }),
        Vec::<serde_json::Value>::new()
    );
    // A REPLACE that changes the schema, the partition columns, the comment, the
    // properties, and the protocol.
    assert_eq!(
        updates(DeltaCommitActions {
            metadata: Some(metadata(
                &["day"],
                &["day"],
                None,
                &[
                    ("owner", "b"),
                    ("added", "2"),
                    ("delta.feature.rowTracking", "supported")
                ],
            )),
            base_metadata: Some(base.clone()),
            protocol: Some(protocol(&["catalogManaged", "rowTracking"])),
            base_protocol: Some(base_protocol.clone()),
            domain_metadata: vec![DeltaDomainMetadataInfo {
                domain: "delta.rowTracking".to_string(),
                configuration: r#"{"rowIdHighWaterMark":7}"#.to_string(),
                removed: false,
            }],
        }),
        vec![
            serde_json::json!({"action": "set-columns", "columns": delta_columns_json(&["day"])}),
            serde_json::json!({"action": "set-partition-columns", "partition-columns": ["day"]}),
            serde_json::json!({"action": "set-table-comment", "comment": ""}),
            serde_json::json!({"action": "set-properties", "updates": {"owner": "b", "added": "2"}}),
            serde_json::json!({"action": "remove-properties", "removals": ["stale"]}),
            serde_json::json!({
                "action": "set-protocol",
                "protocol": {
                    "min-reader-version": 3,
                    "min-writer-version": 7,
                    "reader-features": ["catalogManaged", "rowTracking"],
                    "writer-features": ["catalogManaged", "rowTracking"]
                }
            }),
            serde_json::json!({
                "action": "set-domain-metadata",
                "updates": {"delta.rowTracking": {"rowIdHighWaterMark": 7}}
            }),
        ]
    );
    // A protocol without the protocol of the base snapshot is a change.
    assert_eq!(
        updates(DeltaCommitActions {
            protocol: Some(base_protocol),
            ..Default::default()
        })
        .len(),
        1
    );
}

#[tokio::test]
async fn test_delta_ratified_commits_invalid_response_reports_reason() {
    let table = serde_json::json!({"commits": []});
    let error = ratified_commits_of(ResponseTemplate::new(200).set_body_json(table))
        .await
        .unwrap_err();
    assert!(
        matches!(&error, CatalogError::External(message) if message.contains("missing field `metadata`")),
        "{error:?}"
    );
}

#[tokio::test]
async fn test_delta_commit_errors_from_delta_api() {
    let server = MockServer::start().await;
    mount_delta_config_ok(&server).await;
    let error = |status: u16, r#type: &str| {
        ResponseTemplate::new(status).set_body_json(serde_json::json!({
            "error": {"message": format!("{type} message", type = r#type), "type": r#type, "code": status}
        }))
    };
    for (version, response) in [
        (5, error(409, "CommitVersionConflictException")),
        (6, error(400, "InvalidParameterValueException")),
        (7, error(429, "ResourceExhaustedException")),
        (8, ResponseTemplate::new(403)),
        (9, error(500, "InternalServerError")),
        (10, error(429, "TooManyRequestsException")),
        (11, error(500, "CommitStateUnknownException")),
        (12, ResponseTemplate::new(503)),
        (14, error(404, "NoSuchTableException")),
        (15, ResponseTemplate::new(408)),
        (16, ResponseTemplate::new(418)),
    ] {
        Mock::given(method("POST"))
            .and(path(DELTA_TABLE_PATH))
            .and(wiremock::matchers::body_partial_json(serde_json::json!({
                "updates": [{"commit": {"version": version}}]
            })))
            .respond_with(response)
            .mount(&server)
            .await;
    }

    let provider = mock_provider(&server, "main");
    let database = Namespace::try_from(vec!["default"]).unwrap();
    let commit = async |version: i64| {
        provider
            .commit_delta_table(
                &database,
                "events",
                delta_commit_request(legacy_delta_commit(version)),
            )
            .await
    };
    let outcome = commit(5).await.unwrap();
    assert!(
        matches!(&outcome, DeltaCommitOutcome::Conflict(message) if message.contains("CommitVersionConflictException message")),
        "{outcome:?}"
    );
    let error = commit(6).await.unwrap_err();
    assert!(
        matches!(error, CatalogError::InvalidArgument(_)),
        "{error:?}"
    );
    assert!(
        error
            .to_string()
            .contains("InvalidParameterValueException message")
    );
    let outcome = commit(7).await.unwrap();
    assert!(
        matches!(&outcome, DeltaCommitOutcome::BackfillRequired(message) if message.contains("ResourceExhaustedException message")),
        "{outcome:?}"
    );
    let error = commit(8).await.unwrap_err();
    assert!(matches!(error, CatalogError::Forbidden(_)), "{error:?}");
    // The commit may be ratified when the server fails or does not answer,
    // or reports a status that is not documented for the request.
    for (version, message) in [
        (9, "InternalServerError message"),
        (11, "CommitStateUnknownException message"),
        (12, "503"),
        (15, "408"),
        (16, "418"),
    ] {
        let outcome = commit(version).await.unwrap();
        assert!(
            matches!(&outcome, DeltaCommitOutcome::Unknown(text) if text.contains(message)),
            "{outcome:?}"
        );
    }
    let outcome = commit(10).await.unwrap();
    assert!(
        matches!(
            &outcome,
            DeltaCommitOutcome::Throttled {
                retry_after: None,
                ..
            }
        ),
        "{outcome:?}"
    );
    // The commit is not ratified when the table does not exist.
    let error = commit(14).await.unwrap_err();
    assert!(
        matches!(error, CatalogError::CommitRejected(_)),
        "{error:?}"
    );
    assert!(error.to_string().contains("NoSuchTableException message"));

    // A request without a response, such as a network error.
    let options = UnityCatalogOptions {
        uri: "http://127.0.0.1:1".to_string(),
        ..empty_options("main")
    };
    let provider = UnityCatalogProvider::new("test".to_string(), options).unwrap();
    set_delta_commit_api(&provider, "main", DeltaCommitApi::V1);
    let outcome = provider
        .commit_delta_table(
            &database,
            "events",
            delta_commit_request(legacy_delta_commit(13)),
        )
        .await
        .unwrap();
    assert!(
        matches!(outcome, DeltaCommitOutcome::Unknown(_)),
        "{outcome:?}"
    );
}

#[test]
fn test_is_delta_derived_property_filters_both_clustering_columns_forms() {
    for derived in [
        "clusteringColumns",
        "clusteringcolumns",
        "delta.clusteringColumns",
        "delta.clusteringcolumns",
        "DELTA.CLUSTERINGCOLUMNS",
        "delta.feature.catalogManaged",
        "delta.minReaderVersion",
        "delta.minWriterVersion",
        "delta.rowTracking.rowIdHighWaterMark",
        "delta.lastUpdateVersion",
        "delta.lastCommitTimestamp",
    ] {
        assert!(
            is_delta_derived_property(derived),
            "expected derived: {derived}"
        );
    }
    for user_prop in [
        "delta.enableDeletionVectors",
        "delta.columnMapping.mode",
        "delta.enableRowTracking",
        "owner",
    ] {
        assert!(
            !is_delta_derived_property(user_prop),
            "expected non-derived: {user_prop}"
        );
    }

    // Verify `delta.clusteringColumns` is stripped from both `set-properties` and
    // `remove-properties` in `delta_update_table_request`.
    let mut commit = legacy_delta_commit(14);
    commit["delta_log"] = serde_json::json!({
        "metaData": delta_log_metadata(
            &["id"],
            &[],
            None,
            &[
                ("owner", "b"),
                ("delta.clusteringColumns", r#"[["id"]]"#),
                ("clusteringColumns", r#"[["id"]]"#),
            ],
        ),
        "baseMetaData": delta_log_metadata(
            &["id"],
            &[],
            None,
            &[
                ("owner", "a"),
                ("delta.clusteringColumns", r#"[["old"]]"#),
            ],
        ),
    });
    let request = delta_update_table_request(delta_commit_request(commit)).unwrap();
    let json = serde_json::to_value(&request).unwrap();
    assert_eq!(
        json["updates"],
        serde_json::json!([
            {"action": "add-commit", "commit": delta_commit_json(14)},
            {"action": "set-properties", "updates": {"owner": "b"}}
        ])
    );
}

#[tokio::test]
async fn test_delta_commit_429_propagates_retry_after_header() {
    let server = MockServer::start().await;
    mount_delta_config_ok(&server).await;

    // 429 JSON error (`ApiError::Response`) with integer `Retry-After`.
    Mock::given(method("POST"))
        .and(path(DELTA_TABLE_PATH))
        .and(wiremock::matchers::body_partial_json(serde_json::json!({
            "updates": [{"commit": {"version": 20}}]
        })))
        .respond_with(
            ResponseTemplate::new(429)
                .insert_header("Retry-After", "7")
                .set_body_json(serde_json::json!({
                    "error": {
                        "message": "rate limited",
                        "type": "TooManyRequestsException",
                        "code": 429
                    }
                })),
        )
        .mount(&server)
        .await;

    // 429 plain-text error (`ApiError::Unknown`) with integer `Retry-After`.
    Mock::given(method("POST"))
        .and(path(DELTA_TABLE_PATH))
        .and(wiremock::matchers::body_partial_json(serde_json::json!({
            "updates": [{"commit": {"version": 21}}]
        })))
        .respond_with(
            ResponseTemplate::new(429)
                .insert_header("Retry-After", "12")
                .set_body_string("slow down"),
        )
        .mount(&server)
        .await;

    // 429 with HTTP-date `Retry-After` is normalized into whole seconds.
    let future = (chrono::Utc::now() + chrono::Duration::seconds(9)).to_rfc2822();
    Mock::given(method("POST"))
        .and(path(DELTA_TABLE_PATH))
        .and(wiremock::matchers::body_partial_json(serde_json::json!({
            "updates": [{"commit": {"version": 22}}]
        })))
        .respond_with(
            ResponseTemplate::new(429)
                .insert_header("Retry-After", future.as_str())
                .set_body_string("slow down"),
        )
        .mount(&server)
        .await;

    // 429 without a `Retry-After` header whose body mentions `retry-after: 600` must not
    // spoof a retry delay.
    Mock::given(method("POST"))
        .and(path(DELTA_TABLE_PATH))
        .and(wiremock::matchers::body_partial_json(serde_json::json!({
            "updates": [{"commit": {"version": 23}}]
        })))
        .respond_with(ResponseTemplate::new(429).set_body_string("slow down retry-after: 600"))
        .mount(&server)
        .await;

    let provider = mock_provider(&server, "main");
    let database = Namespace::try_from(vec!["default"]).unwrap();
    let commit = async |version: i64| {
        provider
            .commit_delta_table(
                &database,
                "events",
                delta_commit_request(legacy_delta_commit(version)),
            )
            .await
            .unwrap()
    };

    let outcome = commit(20).await;
    assert!(
        matches!(
            &outcome,
            DeltaCommitOutcome::Throttled {
                retry_after: Some(delay),
                ..
            } if *delay == Duration::from_secs(7)
        ),
        "{outcome:?}"
    );
    let outcome = commit(21).await;
    assert!(
        matches!(
            &outcome,
            DeltaCommitOutcome::Throttled {
                retry_after: Some(delay),
                ..
            } if *delay == Duration::from_secs(12)
        ),
        "{outcome:?}"
    );
    let outcome = commit(22).await;
    assert!(
        matches!(
            &outcome,
            DeltaCommitOutcome::Throttled {
                retry_after: Some(delay),
                ..
            } if *delay >= Duration::from_secs(5) && *delay <= Duration::from_secs(10)
        ),
        "{outcome:?}"
    );
    let outcome = commit(23).await;
    assert!(
        matches!(
            &outcome,
            DeltaCommitOutcome::Throttled {
                retry_after: None,
                ..
            }
        ),
        "{outcome:?}"
    );
}

#[tokio::test]
async fn test_legacy_delta_get_commits_retries_transient_503() {
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/delta/preview/commits"))
        .respond_with(ResponseTemplate::new(503).set_body_string("temporarily unavailable"))
        .up_to_n_times(1)
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(path("/delta/preview/commits"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "latest_table_version": 2,
            "commits": [{
                "version": 2,
                "timestamp": 1700000000002i64,
                "file_name": "00000000000000000002.uuid.json",
                "file_size": 100,
                "file_modification_timestamp": 1700000000002i64
            }]
        })))
        .mount(&server)
        .await;

    let provider = mock_provider(&server, "main").with_legacy_delta_api();
    let database = Namespace::try_from(vec!["default"]).unwrap();
    let response = provider
        .get_delta_ratified_commits(&database, "events", delta_ratified_commit_request(0, None))
        .await
        .unwrap();
    assert_eq!(response.latest_table_version, 2);
    assert_eq!(response.commits.len(), 1);
    assert_eq!(
        received_targets(&server).await,
        vec![
            "GET /delta/preview/commits".to_string(),
            "GET /delta/preview/commits".to_string(),
        ]
    );
}
