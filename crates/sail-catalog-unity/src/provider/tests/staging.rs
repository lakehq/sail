// SPDX-License-Identifier: Apache-2.0

use arrow::datatypes::{DataType, Field, Fields};
use sail_catalog::error::CatalogError;
use sail_catalog::lakehouse::{LakehouseCreateMaterialization, LakehouseCreatePlan};
use sail_catalog::provider::{
    CatalogProvider, CreateTableColumnOptions, CreateTableMode, CreateTableOptions,
    LakeSourceCreateMetadataMode, Namespace, StageTableOptions, StagedTableCreate,
};
use sail_common_datafusion::catalog::delta::{DELTA_UNITY_TABLE_ID_KEY, DeltaProtocolInfo};
use sail_common_datafusion::catalog::{
    CatalogTableColumnIdentity, CommitAuthority, LakehouseOperation, ReplacementAuthority,
    TableColumnStatus, TableKind, TableStatus, identity_partition_fields,
};
use wiremock::matchers::{method, path, path_regex};
use wiremock::{Mock, MockServer, ResponseTemplate};

use super::*;
use crate::provider::staging::{delta_create_table_request, ensure_replace_keeps_columns};

#[tokio::test]
async fn test_managed_delta_create_uses_delta_api() {
    let server = MockServer::start().await;
    mount_delta_config_ok(&server).await;
    mount_delta_staging_table(&server, delta_staging_table_json()).await;
    mount_legacy_delta_table(&server).await;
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
    let options = managed_delta_create_options(
        vec![
            ("owner", "sail"),
            ("delta.enabledeletionvectors", "true"),
            ("io.unitycatalog.tableId", "user-table-id"),
        ],
        false,
    );
    let plan = provider
        .plan_lakehouse_create(&database, "events", lakehouse_create_request(options))
        .await
        .unwrap();
    assert_eq!(plan.table.status.location.as_deref(), Some(DELTA_TABLE_URI));
    assert_eq!(
        plan.table.execution.table_identity.table_uri.as_deref(),
        Some(DELTA_TABLE_URI)
    );
    assert!(matches!(
        plan.materialization,
        LakehouseCreateMaterialization::BeforeCatalogLakeSource {
            mode: LakeSourceCreateMetadataMode::CatalogCoordinated,
            context: Some(_),
        }
    ));
    let strings = |values: &[&str]| values.iter().map(|value| value.to_string()).collect();
    let required_protocol = DeltaProtocolInfo {
        min_reader_version: 3,
        min_writer_version: 7,
        reader_features: Some(strings(&[
            "catalogManaged",
            "deletionVectors",
            "v2Checkpoint",
        ])),
        writer_features: Some(strings(&[
            "catalogManaged",
            "deletionVectors",
            "inCommitTimestamp",
            "v2Checkpoint",
        ])),
    };
    assert_eq!(
        plan.table.status.display_properties,
        vec![
            ("owner".to_string(), "sail".to_string()),
            (
                "delta.enabledeletionvectors".to_string(),
                "true".to_string()
            ),
            ("delta.checkpointPolicy".to_string(), "v2".to_string()),
            (
                "io.unitycatalog.tableId".to_string(),
                DELTA_TABLE_ID.to_string()
            ),
        ]
    );
    assert_eq!(
        plan.staged,
        Some(Box::new(StagedTableCreate {
            staging_table_id: Some(DELTA_TABLE_ID.to_string()),
            properties: plan.table.status.display_properties.clone(),
            required_protocol: Some(required_protocol),
            created_metadata: None,
            initial_credentials: None,
        }))
    );

    let status = provider
        .create_table(&database, "events", staged_delta_create_options())
        .await
        .unwrap();
    assert_eq!(status.name, "events");

    // No redundant `GET /tables/main.default.events`: `TableStatus` is constructed
    // directly from the `POST /delta/v1/.../tables` response.
    assert_eq!(
        received_targets(&server).await,
        vec![
            "GET /delta/v1/config?catalog=main&protocol-versions=1.0".to_string(),
            format!("POST {DELTA_STAGING_PATH}"),
            format!("POST {DELTA_TABLES_PATH}"),
        ]
    );
    assert_eq!(
        received_json_bodies(&server, DELTA_STAGING_PATH).await,
        vec![serde_json::json!({"name": "events"})]
    );
    assert_eq!(
        received_json_bodies(&server, DELTA_TABLES_PATH).await,
        vec![serde_json::json!({
            "name": "events",
            "location": DELTA_TABLE_URI,
            "table-type": "MANAGED",
            "comment": "events table",
            "columns": {
                "type": "struct",
                "fields": [
                    {
                        "name": "id",
                        "type": "long",
                        "nullable": false,
                        "metadata": {"comment": "key"}
                    },
                    {
                        "name": "tags",
                        "type": {
                            "type": "map",
                            "key-type": "string",
                            "value-type": {
                                "type": "array",
                                "element-type": {
                                    "type": "struct",
                                    "fields": [{
                                        "name": "x",
                                        "type": "decimal(10,2)",
                                        "nullable": true,
                                        "metadata": {}
                                    }]
                                },
                                "contains-null": false
                            },
                            "value-contains-null": true
                        },
                        "nullable": true,
                        "metadata": {}
                    }
                ]
            },
            "partition-columns": ["id"],
            "protocol": {
                "min-reader-version": 3,
                "min-writer-version": 7,
                "reader-features": ["catalogManaged", "deletionVectors"],
                "writer-features": ["catalogManaged", "deletionVectors", "inCommitTimestamp"]
            },
            "properties": {
                "delta.enableDeletionVectors": "true",
                "io.unitycatalog.tableId": DELTA_TABLE_ID
            },
            "last-commit-timestamp-ms": 1700000000123i64
        })]
    );
}

#[test]
fn test_delta_create_table_request_declares_row_tracking_domain() {
    let mut create_commit = delta_create_commit();
    let request =
        delta_create_table_request("events", DELTA_TABLE_URI.to_string(), None, &create_commit)
            .unwrap();
    let body = serde_json::to_value(&request).unwrap();
    assert!(body.get("domain-metadata").is_none());

    create_commit.row_id_high_water_mark = Some(41);
    let request =
        delta_create_table_request("events", DELTA_TABLE_URI.to_string(), None, &create_commit)
            .unwrap();
    let body = serde_json::to_value(&request).unwrap();
    assert_eq!(
        body["domain-metadata"],
        serde_json::json!({"delta.rowTracking": {"rowIdHighWaterMark": 41}})
    );

    // A clustered table has the clustering domain, also without clustering columns.
    create_commit.clustering_columns = Some(vec![]);
    let request =
        delta_create_table_request("events", DELTA_TABLE_URI.to_string(), None, &create_commit)
            .unwrap();
    let body = serde_json::to_value(&request).unwrap();
    assert_eq!(
        body["domain-metadata"],
        serde_json::json!({
            "delta.rowTracking": {"rowIdHighWaterMark": 41},
            "delta.clustering": {"clusteringColumns": []}
        })
    );
}

#[tokio::test]
async fn test_managed_delta_create_uses_legacy_api() {
    let server = MockServer::start().await;
    mount_delta_config(&server, ResponseTemplate::new(404)).await;
    Mock::given(method("POST"))
        .and(path("/staging-tables"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "staging_location": DELTA_TABLE_URI
        })))
        .mount(&server)
        .await;
    Mock::given(method("POST"))
        .and(path("/tables"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "catalog_name": "main",
            "schema_name": "default",
            "name": "events",
            "table_type": "MANAGED",
            "data_source_format": "DELTA",
            "storage_location": DELTA_TABLE_URI,
            "table_id": DELTA_TABLE_ID,
            "columns": []
        })))
        .mount(&server)
        .await;

    let provider = mock_provider(&server, "main");
    let database = Namespace::try_from(vec!["default"]).unwrap();
    let after_catalog = LakehouseCreateMaterialization::AfterCatalogLakeSource {
        mode: LakeSourceCreateMetadataMode::CatalogCoordinated,
    };

    let options = managed_delta_create_options(vec![("owner", "sail")], false);
    let plan = provider
        .plan_lakehouse_create(
            &database,
            "events",
            lakehouse_create_request(options.clone()),
        )
        .await
        .unwrap();
    assert_eq!(plan.materialization, after_catalog);
    assert_eq!(plan.table.status.location, options.location);
    assert_eq!(plan.table.status.display_properties, options.properties);
    provider
        .create_table(&database, "events", options)
        .await
        .unwrap();

    let options = managed_delta_create_options(vec![("owner", "sail")], true);
    let plan = provider
        .plan_lakehouse_create(
            &database,
            "events",
            lakehouse_create_request(options.clone()),
        )
        .await
        .unwrap();
    assert_eq!(plan.materialization, after_catalog);
    assert_eq!(plan.table.status.location.as_deref(), Some(DELTA_TABLE_URI));
    assert_eq!(plan.table.status.display_properties, options.properties);

    assert_eq!(
        received_targets(&server).await,
        vec![
            "GET /delta/v1/config?catalog=main&protocol-versions=1.0",
            "GET /delta/v1/catalogs/main/schemas/default/tables/events",
            "POST /staging-tables",
            "POST /tables",
            "POST /staging-tables",
        ]
    );
    let bodies = received_json_bodies(&server, "/tables").await;
    assert_eq!(bodies[0]["table_type"], "MANAGED");
    assert_eq!(bodies[0]["storage_location"], DELTA_TABLE_URI);
    assert_eq!(
        bodies[0]["properties"],
        serde_json::json!({"owner": "sail"})
    );
}

fn replace_options(
    mode: sail_catalog::provider::CreateTableMode,
    is_write_precondition: bool,
) -> CreateTableOptions {
    CreateTableOptions {
        mode,
        ..managed_delta_create_options(vec![("owner", "sail")], is_write_precondition)
    }
}

#[tokio::test]
async fn test_replace_of_managed_delta_table_is_a_commit_to_the_existing_table() {
    let server = MockServer::start().await;
    mount_existing_table(&server, "MANAGED", "DELTA").await;
    let provider = mock_provider(&server, "main");
    let database = Namespace::try_from(vec!["default"]).unwrap();

    for mode in [CreateTableMode::CreateOrReplace, CreateTableMode::Replace] {
        // Empty REPLACE / CREATE OR REPLACE stages an in-place Delta replacement.
        let replacement = provider
            .stage_table_replacement(
                &database,
                "events",
                StageTableOptions::Definition(replace_options(mode, false)),
            )
            .await
            .unwrap();
        assert!(replacement.existing);
        assert_eq!(
            replacement.require_existing,
            mode.replace_requires_existing()
        );
        assert_eq!(replacement.location, DELTA_TABLE_URI);
        assert!(
            matches!(
                &replacement.authority,
                ReplacementAuthority::DeltaInPlaceReplace {
                    replace_metadata: true,
                    execution,
                } if execution.commit == CommitAuthority::DeltaRatifiedCommit
                    && execution.operation == LakehouseOperation::Write
                    && execution.table_identity.table_id.as_deref() == Some(DELTA_TABLE_ID)
            ),
            "unexpected authority: {:?}",
            replacement.authority
        );
    }

    // The table is neither staged, created, nor dropped. The first call probes `/delta/v1`
    // once and caches `Preview`.
    let targets = received_targets(&server).await;
    let (tables, delta): (Vec<_>, Vec<_>) = targets
        .iter()
        .partition(|target| *target == "GET /tables/main.default.events");
    assert_eq!(tables.len(), 2, "{targets:?}");
    assert_eq!(delta.len(), 2, "{targets:?}");
    assert!(
        delta
            .iter()
            .all(|target| target.starts_with("GET /delta/v1/")),
        "{targets:?}"
    );

    // `ResolvedReplace` reuses the already-resolved table with ZERO extra HTTP requests.
    let (existing, resolved) = provider
        .get_lakehouse_table(
            &database,
            "events",
            lakehouse_table_request(LakehouseOperation::Write),
        )
        .await
        .unwrap();
    let count_before = received_targets(&server).await.len();
    for replace_metadata in [false, true] {
        let replacement = provider
            .stage_table_replacement(
                &database,
                "events",
                StageTableOptions::ResolvedReplace {
                    definition: replace_options(CreateTableMode::CreateOrReplace, true),
                    existing: Box::new(existing.clone()),
                    resolved: Box::new(resolved.clone()),
                    replace_metadata,
                },
            )
            .await
            .unwrap();
        assert!(replacement.existing);
        assert!(
            matches!(
                &replacement.authority,
                ReplacementAuthority::DeltaInPlaceReplace {
                    replace_metadata: actual_replace_metadata,
                    execution,
                } if *actual_replace_metadata == replace_metadata
                    && execution.table_identity.table_id.as_deref() == Some(DELTA_TABLE_ID)
            ),
            "unexpected authority: {:?}",
            replacement.authority
        );
    }
    assert_eq!(received_targets(&server).await.len(), count_before);
}

#[tokio::test]
async fn test_replace_of_external_delta_table_is_a_commit_to_its_location() {
    let server = MockServer::start().await;
    // Mount an external Delta table with an existing `a: STRING` column.
    Mock::given(method("GET"))
        .and(path_regex("^/tables/"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "catalog_name": "main",
            "schema_name": "default",
            "name": "events",
            "table_type": "EXTERNAL",
            "data_source_format": "DELTA",
            "storage_location": DELTA_TABLE_URI,
            "table_id": DELTA_TABLE_ID,
            "columns": [{
                "name": "a",
                "type_name": "STRING",
                "type_text": "string",
                "position": 0,
                "nullable": true
            }]
        })))
        .mount(&server)
        .await;
    let provider = mock_provider(&server, "main");
    let database = Namespace::try_from(vec!["default"]).unwrap();

    let external = |location: &str, is_write_precondition| CreateTableOptions {
        location: Some(location.to_string()),
        is_external: true,
        ..replace_options(CreateTableMode::CreateOrReplace, is_write_precondition)
    };
    let replacement = provider
        .stage_table_replacement(
            &database,
            "events",
            StageTableOptions::Definition(external(&format!("{DELTA_TABLE_URI}/"), false)),
        )
        .await
        .unwrap();
    assert!(
        matches!(
            &replacement.authority,
            ReplacementAuthority::DeltaInPlaceReplace {
                replace_metadata: true,
                execution,
            } if execution.commit == CommitAuthority::Filesystem
        ),
        "unexpected authority: {:?}",
        replacement.authority
    );

    let result = provider
        .stage_table_replacement(
            &database,
            "events",
            StageTableOptions::Definition(external("s3://bucket/tables/other", false)),
        )
        .await;
    assert!(
        matches!(&result, Err(CatalogError::NotSupported(message)) if message.contains("different table location")),
        "{result:?}"
    );

    // Changing columns of an external Delta table is rejected for empty REPLACE,
    // CRTAS (`replace_metadata = true` even without `overwriteSchema`), and V1
    // overwrite with `overwriteSchema = true`, while V1 overwrite without
    // `overwriteSchema` (`replace_metadata = false`) is allowed.
    let (existing, resolved) = provider
        .get_lakehouse_table(
            &database,
            "events",
            lakehouse_table_request(LakehouseOperation::Write),
        )
        .await
        .unwrap();
    let with_column_nullable = |name: &str,
                                data_type: DataType,
                                nullable: bool,
                                is_write_precondition,
                                properties: Vec<(&str, &str)>| {
        let mut options = external(DELTA_TABLE_URI, is_write_precondition);
        options.columns = vec![CreateTableColumnOptions {
            metadata: Default::default(),
            name: name.to_string(),
            data_type,
            nullable,
            comment: None,
            default: None,
            generated_always_as: None,
            identity: None,
        }];
        options.properties.extend(
            properties
                .into_iter()
                .map(|(key, value)| (key.to_string(), value.to_string())),
        );
        options
    };
    let with_column =
        |name: &str, data_type: DataType, is_write_precondition, properties: Vec<(&str, &str)>| {
            with_column_nullable(name, data_type, true, is_write_precondition, properties)
        };
    for (stage_options, rejected) in [
        // Empty REPLACE with changed column -> rejected.
        (
            StageTableOptions::Definition(with_column("id", DataType::Int64, false, vec![])),
            true,
        ),
        // Empty REPLACE tightening nullability -> rejected.
        (
            StageTableOptions::Definition(with_column_nullable(
                "a",
                DataType::Utf8,
                false,
                false,
                vec![],
            )),
            true,
        ),
        // Empty REPLACE with identical column -> allowed.
        (
            StageTableOptions::Definition(with_column("a", DataType::Utf8, false, vec![])),
            false,
        ),
        // CRTAS (`replace_metadata = true`, no `overwriteSchema`) with changed column -> rejected.
        (
            StageTableOptions::ResolvedReplace {
                definition: with_column("id", DataType::Int64, true, vec![]),
                existing: Box::new(existing.clone()),
                resolved: Box::new(resolved.clone()),
                replace_metadata: true,
            },
            true,
        ),
        // CRTAS (`replace_metadata = true`, no `overwriteSchema`) with non-null literal on a
        // nullable column -> allowed because `_delta_log` preserves v0 nullability.
        (
            StageTableOptions::ResolvedReplace {
                definition: with_column_nullable("a", DataType::Utf8, false, true, vec![]),
                existing: Box::new(existing.clone()),
                resolved: Box::new(resolved.clone()),
                replace_metadata: true,
            },
            false,
        ),
        // V1 saveAsTable(overwrite) with `overwriteSchema = true` and changed column -> rejected.
        (
            StageTableOptions::ResolvedReplace {
                definition: with_column(
                    "id",
                    DataType::Int64,
                    true,
                    vec![("option.overwriteSchema", "true")],
                ),
                existing: Box::new(existing.clone()),
                resolved: Box::new(resolved.clone()),
                replace_metadata: false,
            },
            true,
        ),
        // V1 saveAsTable(overwrite) with `overwriteSchema = true` and tightened nullability -> rejected.
        (
            StageTableOptions::ResolvedReplace {
                definition: with_column_nullable(
                    "a",
                    DataType::Utf8,
                    false,
                    true,
                    vec![("option.overwriteSchema", "true")],
                ),
                existing: Box::new(existing.clone()),
                resolved: Box::new(resolved.clone()),
                replace_metadata: false,
            },
            true,
        ),
        // V1 saveAsTable(overwrite) with `mergeSchema = true` and changed column -> rejected.
        (
            StageTableOptions::ResolvedReplace {
                definition: with_column(
                    "id",
                    DataType::Int64,
                    true,
                    vec![("option.mergeSchema", "true")],
                ),
                existing: Box::new(existing.clone()),
                resolved: Box::new(resolved.clone()),
                replace_metadata: false,
            },
            true,
        ),
        // V1 saveAsTable(overwrite) with `mergeSchema = true` and identical column -> allowed.
        (
            StageTableOptions::ResolvedReplace {
                definition: with_column(
                    "a",
                    DataType::Utf8,
                    true,
                    vec![("option.mergeSchema", "true")],
                ),
                existing: Box::new(existing.clone()),
                resolved: Box::new(resolved.clone()),
                replace_metadata: false,
            },
            false,
        ),
        // V1 saveAsTable(overwrite) without `overwriteSchema` -> allowed.
        (
            StageTableOptions::ResolvedReplace {
                definition: with_column("id", DataType::Int64, true, vec![]),
                existing: Box::new(existing.clone()),
                resolved: Box::new(resolved.clone()),
                replace_metadata: false,
            },
            false,
        ),
    ] {
        let result = provider
            .stage_table_replacement(&database, "events", stage_options)
            .await;
        assert_eq!(
            matches!(&result, Err(CatalogError::NotSupported(message)) if message.contains("cannot change the columns")),
            rejected,
            "{result:?}"
        );
        assert_eq!(result.is_ok(), !rejected, "{result:?}");
    }
    assert!(
        received_targets(&server)
            .await
            .iter()
            .all(|target| target == "GET /tables/main.default.events")
    );
}

#[tokio::test]
async fn test_replace_of_other_tables_and_missing_tables() {
    let database = Namespace::try_from(vec!["default"]).unwrap();

    let server = MockServer::start().await;
    mount_existing_table(&server, "EXTERNAL", "PARQUET").await;
    let provider = mock_provider(&server, "main");
    for is_write_precondition in [false, true] {
        let options = replace_options(CreateTableMode::CreateOrReplace, is_write_precondition);
        let result = provider
            .stage_table_replacement(&database, "events", StageTableOptions::Definition(options))
            .await;
        assert!(
            matches!(&result, Err(CatalogError::NotSupported(message)) if message.contains("Delta tables only")),
            "{result:?}"
        );
    }

    // A missing table is `NotFound` for `REPLACE` and `UnsupportedCapability` (falling through
    // to normal create) for `CREATE OR REPLACE`.
    let server = MockServer::start().await;
    mount_delta_config(&server, ResponseTemplate::new(404)).await;
    Mock::given(method("GET"))
        .and(path_regex("^/tables/"))
        .respond_with(ResponseTemplate::new(404))
        .mount(&server)
        .await;
    Mock::given(method("POST"))
        .and(path("/staging-tables"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "staging_location": DELTA_TABLE_URI
        })))
        .mount(&server)
        .await;
    let provider = mock_provider(&server, "main");
    let result = provider
        .stage_table_replacement(
            &database,
            "events",
            StageTableOptions::Definition(replace_options(CreateTableMode::Replace, false)),
        )
        .await;
    assert!(
        matches!(&result, Err(CatalogError::NotFound(_, _))),
        "{result:?}"
    );
    let result = provider
        .stage_table_replacement(
            &database,
            "events",
            StageTableOptions::Definition(replace_options(CreateTableMode::CreateOrReplace, false)),
        )
        .await;
    assert!(
        matches!(&result, Err(CatalogError::UnsupportedCapability(_))),
        "{result:?}"
    );
    let result = provider
        .plan_lakehouse_create(
            &database,
            "events",
            lakehouse_create_request(replace_options(CreateTableMode::Replace, false)),
        )
        .await;
    assert!(
        matches!(&result, Err(CatalogError::NotFound(_, _))),
        "{result:?}"
    );
    let plan = provider
        .plan_lakehouse_create(
            &database,
            "events",
            lakehouse_create_request(replace_options(CreateTableMode::CreateOrReplace, true)),
        )
        .await
        .unwrap();
    assert_eq!(
        plan.materialization,
        LakehouseCreateMaterialization::AfterCatalogLakeSource {
            mode: LakeSourceCreateMetadataMode::CatalogCoordinated,
        }
    );
    assert_eq!(plan.table.status.location.as_deref(), Some(DELTA_TABLE_URI));
}

#[tokio::test]
async fn test_managed_delta_create_with_required_properties() {
    let server = MockServer::start().await;
    mount_delta_config_ok(&server).await;
    let mut response = delta_staging_table_json();
    response["required-properties"]["delta.generatedProperty"] = serde_json::Value::Null;
    mount_delta_staging_table(&server, response).await;

    let provider = mock_provider(&server, "main");
    let database = Namespace::try_from(vec!["default"]).unwrap();
    let plan = |properties| {
        let options = managed_delta_create_options(properties, false);
        provider.plan_lakehouse_create(&database, "events", lakehouse_create_request(options))
    };
    let has_generated_property = |plan: &LakehouseCreatePlan| {
        let properties = &plan.table.status.display_properties;
        properties
            .iter()
            .find(|(key, _)| key == "delta.generatedProperty")
            .map(|(_, value)| value.clone())
    };

    // The value of a required property without a value is generated by the writer of
    // version 0 of the table, so the property is not required from the user and is
    // not set here.
    let created = plan(vec![]).await.unwrap();
    assert_eq!(has_generated_property(&created), None);
    assert!(created.table.status.display_properties.contains(&(
        "delta.enableDeletionVectors".to_string(),
        "true".to_string()
    )));

    // The value that the user sets is kept.
    let created = plan(vec![("delta.generatedProperty", "value")])
        .await
        .unwrap();
    assert_eq!(has_generated_property(&created), Some("value".to_string()));

    // A required property with a value cannot have another value.
    let error = plan(vec![("delta.enableDeletionVectors", "false")])
        .await
        .unwrap_err();
    assert!(
        matches!(error, CatalogError::InvalidArgument(_)),
        "{error:?}"
    );
    assert!(
        error
            .to_string()
            .contains("delta.enableDeletionVectors=true")
    );
}

/// The protocol that the staging table requires is forwarded as it is, without feature
/// lists that the response does not have.
#[tokio::test]
async fn test_managed_delta_create_forwards_the_required_protocol() {
    for (required, expected) in [
        (
            serde_json::json!({"min-reader-version": 1, "min-writer-version": 2}),
            DeltaProtocolInfo {
                min_reader_version: 1,
                min_writer_version: 2,
                reader_features: None,
                writer_features: None,
            },
        ),
        (
            serde_json::json!({
                "min-reader-version": 1,
                "min-writer-version": 7,
                "writer-features": ["catalogManaged"]
            }),
            DeltaProtocolInfo {
                min_reader_version: 1,
                min_writer_version: 7,
                reader_features: None,
                writer_features: Some(vec!["catalogManaged".to_string()]),
            },
        ),
    ] {
        let server = MockServer::start().await;
        mount_delta_config_ok(&server).await;
        let mut response = delta_staging_table_json();
        response["required-protocol"] = required;
        mount_delta_staging_table(&server, response).await;
        let provider = mock_provider(&server, "main");
        let database = Namespace::try_from(vec!["default"]).unwrap();
        let options = managed_delta_create_options(vec![], false);
        let plan = provider
            .plan_lakehouse_create(&database, "events", lakehouse_create_request(options))
            .await
            .unwrap();
        assert_eq!(
            plan.staged.and_then(|staged| staged.required_protocol),
            Some(expected)
        );
    }
}

#[tokio::test]
async fn test_managed_delta_create_staging_table_errors() {
    for (status, response, expected_message) in [
        (
            409,
            ResponseTemplate::new(409).set_body_string("TableAlreadyExists message"),
            None,
        ),
        (
            403,
            ResponseTemplate::new(403)
                .set_body_json(delta_api_error_json("ForbiddenException", 403)),
            Some("ForbiddenException message"),
        ),
    ] {
        let server = MockServer::start().await;
        mount_delta_config_ok(&server).await;
        Mock::given(method("POST"))
            .and(path(DELTA_STAGING_PATH))
            .respond_with(response)
            .mount(&server)
            .await;

        let provider = mock_provider(&server, "main");
        let database = Namespace::try_from(vec!["default"]).unwrap();
        let options = managed_delta_create_options(vec![], false);
        let error = provider
            .plan_lakehouse_create(&database, "events", lakehouse_create_request(options))
            .await
            .unwrap_err();
        if status == 409 {
            // The existing table is planned if the table is created only if it
            // does not exist.
            mount_legacy_delta_table(&server).await;
            let mut options = managed_delta_create_options(vec![], true);
            options.mode = sail_catalog::provider::CreateTableMode::CreateIfNotExists;
            let plan = provider
                .plan_lakehouse_create(&database, "events", lakehouse_create_request(options))
                .await
                .unwrap();
            assert_eq!(plan.table.status.location.as_deref(), Some(DELTA_TABLE_URI));
            assert_eq!(plan.materialization, LakehouseCreateMaterialization::None);
            assert_eq!(plan.staged, None);
            assert!(
                matches!(error, CatalogError::AlreadyExists(_, _)),
                "{error:?}"
            );
        } else {
            assert!(matches!(error, CatalogError::Forbidden(_)), "{error:?}");
            if let Some(expected) = expected_message {
                assert!(error.to_string().contains(expected), "{error}");
            }
        }
    }

    // A malformed 200 or raw non-JSON error body must never leak credential payloads.
    for response in [
        ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "table-id": DELTA_TABLE_ID,
            "location": DELTA_TABLE_URI,
            "storage-credentials": [{
                "prefix": DELTA_TABLE_URI,
                "expiration-time-ms": "invalid-number",
                "config": {"s3.secret-access-key": "leaked-staging-secret"}
            }]
        })),
        ResponseTemplate::new(403).set_body_string("raw-body-leaked-staging-secret"),
    ] {
        let server = MockServer::start().await;
        mount_delta_config_ok(&server).await;
        Mock::given(method("POST"))
            .and(path(DELTA_STAGING_PATH))
            .respond_with(response)
            .mount(&server)
            .await;

        let provider = mock_provider(&server, "main");
        let database = Namespace::try_from(vec!["default"]).unwrap();
        let options = managed_delta_create_options(vec![], false);
        let error = provider
            .plan_lakehouse_create(&database, "events", lakehouse_create_request(options))
            .await
            .unwrap_err();
        let text = format!("{error:?}");
        assert!(
            !text.contains("leaked-staging-secret") && !text.contains("invalid-number"),
            "staging table error must not leak raw body or credentials: {text}"
        );
    }
}

#[tokio::test]
async fn test_managed_delta_create_table_errors_and_recovery() {
    // (create table status, table ID of the loaded table, whether the table is created)
    let cases = [
        (500, Some(DELTA_TABLE_ID.to_ascii_uppercase()), true),
        (500, Some("another-table-id".to_string()), false),
        (500, None, false),
        (400, Some(DELTA_TABLE_ID.to_string()), false),
        (409, Some(DELTA_TABLE_ID.to_string()), false),
    ];
    for (status, loaded_table_id, created) in cases {
        let server = MockServer::start().await;
        mount_legacy_delta_table(&server).await;
        Mock::given(method("POST"))
            .and(path(DELTA_TABLES_PATH))
            .respond_with(ResponseTemplate::new(status).set_body_string("server message"))
            .mount(&server)
            .await;
        let load_table = match &loaded_table_id {
            Some(table_id) => ResponseTemplate::new(200).set_body_json(delta_load_table_json(
                table_id,
                None,
                Some(0),
            )),
            None => ResponseTemplate::new(404),
        };
        mount_load_table(&server, load_table).await;

        let provider = mock_provider(&server, "main");
        let database = Namespace::try_from(vec!["default"]).unwrap();
        let result = provider
            .create_table(&database, "events", staged_delta_create_options())
            .await;
        let case = format!("{status} {loaded_table_id:?}");
        let mut targets = vec![format!("POST {DELTA_TABLES_PATH}")];
        if status == 500 {
            targets.push(format!("GET {DELTA_TABLE_PATH}"));
        }
        match result {
            Ok(status) => {
                assert!(created, "{case}");
                assert_eq!(status.name, "events");
            }
            Err(error) => {
                assert!(!created, "{case}");
                if status == 409 {
                    assert!(
                        matches!(error, CatalogError::AlreadyExists(_, _)),
                        "{case}: {error:?}"
                    );
                } else {
                    assert!(
                        match status {
                            400 => matches!(error, CatalogError::InvalidArgument(_)),
                            _ => matches!(error, CatalogError::External(_)),
                        },
                        "{case}: {error:?}"
                    );
                    assert!(error.to_string().contains("server message"), "{case}");
                }
            }
        }
        assert_eq!(received_targets(&server).await, targets, "{case}");
    }
}

/// Staged `CREATE TABLE IF NOT EXISTS` sends `POST /delta/v1/.../tables` directly without a
/// pre-emptive `GET /tables/{name}`, falling back to `GET /tables/{name}` only on 409 conflict.
#[tokio::test]
async fn test_managed_delta_create_if_not_exists_avoids_preemptive_get_table() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path(DELTA_TABLES_PATH))
        .respond_with(
            ResponseTemplate::new(409)
                .set_body_json(delta_api_error_json("AlreadyExistsException", 409)),
        )
        .mount(&server)
        .await;
    mount_legacy_delta_table(&server).await;

    let provider = mock_provider(&server, "main");
    let database = Namespace::try_from(vec!["default"]).unwrap();
    let mut options = staged_delta_create_options();
    options.mode = CreateTableMode::CreateIfNotExists;
    let status = provider
        .create_table(&database, "events", options)
        .await
        .unwrap();
    assert_eq!(status.name, "events");
    assert_eq!(
        received_targets(&server).await,
        vec![
            format!("POST {DELTA_TABLES_PATH}"),
            "GET /tables/main.default.events".to_string(),
        ]
    );
}

/// Non-catalog-managed managed UC Delta tables (`DeltaCatalogManaged::No` on a V1 server)
/// MUST enforce `ensure_replace_keeps_columns` so UC metadata does not drift from `_delta_log`.
#[tokio::test]
async fn test_stage_table_replacement_checks_columns_on_non_catalog_managed_managed_table() {
    let server = MockServer::start().await;
    mount_delta_config_ok(&server).await;
    Mock::given(method("GET"))
        .and(path_regex("^/tables/"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "catalog_name": "main",
            "schema_name": "default",
            "name": "events",
            "table_type": "MANAGED",
            "data_source_format": "DELTA",
            "storage_location": DELTA_TABLE_URI,
            "table_id": DELTA_TABLE_ID,
            "columns": [{
                "name": "a",
                "type_name": "STRING",
                "type_text": "string",
                "position": 0,
                "nullable": true
            }]
        })))
        .mount(&server)
        .await;
    // V1 load_table without `delta.feature.catalogManaged = supported` => `DeltaCatalogManaged::No`.
    let mut non_cm = delta_load_table_json(DELTA_TABLE_ID, None, Some(0));
    non_cm["metadata"]["properties"] = serde_json::json!({"owner": "team"});
    mount_load_table(&server, ResponseTemplate::new(200).set_body_json(non_cm)).await;

    let provider = mock_provider(&server, "main");
    let database = Namespace::try_from(vec!["default"]).unwrap();
    let mut options = replace_options(CreateTableMode::Replace, false);
    options.columns = vec![CreateTableColumnOptions {
        metadata: Default::default(),
        name: "b".to_string(),
        data_type: DataType::Int64,
        nullable: true,
        comment: None,
        default: None,
        generated_always_as: None,
        identity: None,
    }];
    let err = provider
        .stage_table_replacement(&database, "events", StageTableOptions::Definition(options))
        .await
        .unwrap_err();
    assert!(
        matches!(&err, CatalogError::NotSupported(msg) if msg.contains("cannot change the columns")),
        "{err:?}"
    );
}

/// External Delta table with an unknown UC column type (`GEOGRAPHY`, causing
/// `table_info_to_table_status` to clear `columns` to `[]` while keeping `partition_by`)
/// allows schema-preserving REPLACE with matching partitioning and rejects changed partitioning.
#[tokio::test]
async fn test_stage_table_replacement_handles_unknown_column_type_geography() {
    let server = MockServer::start().await;
    let mut table = unknown_type_table_json("events", "DELTA");
    table["table_type"] = serde_json::json!("EXTERNAL");
    Mock::given(method("GET"))
        .and(path_regex("^/tables/"))
        .respond_with(ResponseTemplate::new(200).set_body_json(table))
        .mount(&server)
        .await;

    let provider = mock_provider(&server, "main");
    let database = Namespace::try_from(vec!["default"]).unwrap();

    let mut matching_partition = replace_options(CreateTableMode::CreateOrReplace, false);
    matching_partition.is_external = true;
    matching_partition.location = Some(DELTA_TABLE_URI.to_string());
    matching_partition.columns = vec![CreateTableColumnOptions {
        metadata: Default::default(),
        name: "id".to_string(),
        data_type: DataType::Int64,
        nullable: true,
        comment: None,
        default: None,
        generated_always_as: None,
        identity: None,
    }];
    matching_partition.partition_by = identity_partition_fields(&["day".to_string()]);
    assert!(
        provider
            .stage_table_replacement(
                &database,
                "events",
                StageTableOptions::Definition(matching_partition.clone()),
            )
            .await
            .is_ok()
    );

    let mut different_partition = matching_partition;
    different_partition.partition_by = vec![];
    let err = provider
        .stage_table_replacement(
            &database,
            "events",
            StageTableOptions::Definition(different_partition),
        )
        .await
        .unwrap_err();
    assert!(
        matches!(&err, CatalogError::NotSupported(msg) if msg.contains("cannot change the columns")),
        "{err:?}"
    );
}

/// `REPLACE` passes only the caller's `property_updates` (plus table comment) and encodes
/// column features, without carrying forward user-specified existing `delta.*` properties
/// (catalog-required properties are retained from the authoritative Delta log during commit),
/// and rejects `LOCATION` on managed UC tables.
#[tokio::test]
async fn test_stage_table_replacement_encodes_features_and_keeps_only_caller_properties() {
    let server = MockServer::start().await;
    mount_delta_config_ok(&server).await;
    mount_legacy_table(
        &server,
        "MANAGED",
        "DELTA",
        Some(DELTA_TABLE_ID),
        serde_json::json!({
            "delta.columnMapping.mode": "name",
            "delta.columnMapping.maxColumnId": "42",
            "delta.enableTypeWidening": "true",
            "delta.appendOnly": "true",
            "delta.enableChangeDataFeed": "true",
            "delta.targetFileSize": "1048576",
            "delta.feature.catalogManaged": "supported",
            "delta.feature.clustering": "supported",
            "delta.clusteringColumns": "[[\"id\"]]",
            "delta.minReaderVersion": "3",
            "delta.minWriterVersion": "7",
            "delta.rowTracking.materializedRowIdColumnName": "_row-id-col-1",
            "delta.rowTracking.materializedRowCommitVersionColumnName": "_row-ver-col-1",
            "delta.rowTracking.rowIdHighWaterMark": "99",
            "delta.lastUpdateVersion": "5",
            "delta.lastCommitTimestamp": "1700000000",
            "legacy_user_prop": "dropped"
        }),
    )
    .await;
    mount_load_table(
        &server,
        ResponseTemplate::new(200).set_body_json(delta_load_table_json(
            DELTA_TABLE_ID,
            None,
            Some(5),
        )),
    )
    .await;

    let provider = mock_provider(&server, "main");
    let database = Namespace::try_from(vec!["default"]).unwrap();
    let mut options = replace_options(CreateTableMode::Replace, false);
    options.comment = Some("replaced table comment".to_string());
    options.properties = vec![
        ("delta.targetFileSize".to_string(), "2097152".to_string()),
        ("new_user_prop".to_string(), "kept".to_string()),
    ];
    options.columns = vec![CreateTableColumnOptions {
        metadata: Default::default(),
        name: "id".to_string(),
        data_type: DataType::Int64,
        nullable: false,
        comment: Some("pk".to_string()),
        default: Some("0".to_string()),
        generated_always_as: Some("1 + 1".to_string()),
        identity: Some(CatalogTableColumnIdentity {
            start: 1,
            step: 2,
            allow_explicit_insert: false,
            high_water_mark: Some(10),
        }),
    }];

    let replacement = provider
        .stage_table_replacement(&database, "events", StageTableOptions::Definition(options))
        .await
        .unwrap();

    // Verify column features and comment were encoded into `TableReplacement.columns`.
    assert_eq!(replacement.columns.len(), 1);
    let (name, _, nullable, metadata) = &replacement.columns[0];
    assert_eq!(name, "id");
    assert!(!nullable);
    assert_eq!(metadata.get("comment").map(String::as_str), Some("pk"));
    assert_eq!(
        metadata.get("CURRENT_DEFAULT").map(String::as_str),
        Some("0")
    );
    assert_eq!(
        metadata
            .get("delta.generationExpression")
            .map(String::as_str),
        Some("1 + 1")
    );
    assert_eq!(
        metadata.get("delta.identity.start").map(String::as_str),
        Some("1")
    );
    assert_eq!(
        metadata.get("delta.identity.step").map(String::as_str),
        Some("2")
    );

    // Only caller-supplied properties and comment appear in `property_updates`;
    // existing user and Delta properties are not carried forward here.
    let props: std::collections::HashMap<_, _> = replacement.property_updates.into_iter().collect();
    assert_eq!(
        props.get("comment").map(String::as_str),
        Some("replaced table comment")
    );
    assert_eq!(
        props.get("delta.targetFileSize").map(String::as_str),
        Some("2097152"),
        "caller property must be preserved"
    );
    assert_eq!(props.get("new_user_prop").map(String::as_str), Some("kept"));
    for not_carried in [
        "legacy_user_prop",
        "delta.appendOnly",
        "delta.enableChangeDataFeed",
        "delta.columnMapping.mode",
        "delta.columnMapping.maxColumnId",
        "delta.enableTypeWidening",
        "delta.feature.catalogManaged",
        "delta.feature.clustering",
        "delta.clusteringColumns",
        "delta.minReaderVersion",
        "delta.minWriterVersion",
        "delta.rowTracking.materializedRowIdColumnName",
        "delta.rowTracking.materializedRowCommitVersionColumnName",
        "delta.rowTracking.rowIdHighWaterMark",
        "delta.lastUpdateVersion",
        "delta.lastCommitTimestamp",
    ] {
        assert!(
            !props.contains_key(not_carried),
            "should not carry forward {not_carried}: {props:?}"
        );
    }

    // Specifying LOCATION on a managed UC table during REPLACE is rejected.
    let mut with_location = replace_options(CreateTableMode::Replace, false);
    with_location.is_external = true;
    with_location.location = Some(DELTA_TABLE_URI.to_string());
    let err = provider
        .stage_table_replacement(
            &database,
            "events",
            StageTableOptions::Definition(with_location),
        )
        .await
        .unwrap_err();
    assert!(
        matches!(&err, CatalogError::NotSupported(msg) if msg.contains("LOCATION on a managed Delta table")),
        "{err:?}"
    );
}

#[tokio::test]
async fn test_managed_delta_create_accepts_case_insensitive_boolean_required_property() {
    let server = MockServer::start().await;
    mount_delta_config_ok(&server).await;
    mount_delta_staging_table(&server, delta_staging_table_json()).await;

    let provider = mock_provider(&server, "main");
    let database = Namespace::try_from(vec!["default"]).unwrap();
    let options =
        managed_delta_create_options(vec![("delta.enableDeletionVectors", "TRUE")], false);
    let plan = provider
        .plan_lakehouse_create(&database, "events", lakehouse_create_request(options))
        .await
        .unwrap();
    assert_eq!(
        plan.staged
            .as_ref()
            .and_then(|s| s.staging_table_id.as_deref()),
        Some(DELTA_TABLE_ID)
    );
}

#[test]
fn test_delta_create_table_request_filters_derived_properties() {
    let mut commit = delta_create_commit();
    commit.metadata.configuration.insert(
        "delta.clusteringColumns".to_string(),
        r#"[["id"]]"#.to_string(),
    );
    commit.metadata.configuration.insert(
        "delta.feature.catalogManaged".to_string(),
        "supported".to_string(),
    );
    let request =
        delta_create_table_request("events", DELTA_TABLE_URI.to_string(), None, &commit).unwrap();
    assert!(!request.properties.contains_key("delta.clusteringColumns"));
    assert!(
        !request
            .properties
            .contains_key("delta.feature.catalogManaged")
    );
    assert_eq!(
        request
            .properties
            .get(DELTA_UNITY_TABLE_ID_KEY)
            .map(String::as_str),
        Some(DELTA_TABLE_ID)
    );
}

#[tokio::test]
async fn test_staging_required_properties_prefer_tblproperties_over_options_and_materialize_option_only()
 {
    let server = MockServer::start().await;
    mount_delta_config_ok(&server).await;
    let mut staging_json = delta_staging_table_json();
    staging_json["required-properties"]["custom.server.req"] = serde_json::json!("required_val");
    mount_delta_staging_table(&server, staging_json).await;

    let provider = mock_provider(&server, "main");
    let database = Namespace::try_from(vec!["default"]).unwrap();

    // Case 1: `option.*` conflicts, `TBLPROPERTIES` matches -> `TBLPROPERTIES` wins and succeeds.
    // Also `custom.server.req` is supplied only via `option.*` -> materialized as a bare property.
    let options = managed_delta_create_options(
        vec![
            ("option.delta.enableDeletionVectors", "false"),
            ("delta.enableDeletionVectors", "true"),
            ("option.custom.server.req", "required_val"),
        ],
        false,
    );
    let plan = provider
        .plan_lakehouse_create(&database, "events", lakehouse_create_request(options))
        .await
        .unwrap();
    let staged_props = &plan.staged.as_ref().unwrap().properties;
    assert!(
        staged_props
            .iter()
            .any(|(k, v)| k == "custom.server.req" && v == "required_val"),
        "expected bare required property in staged props: {staged_props:?}"
    );

    // Case 2: `option.*` matches, `TBLPROPERTIES` conflicts -> `TBLPROPERTIES` wins and fails.
    let options = managed_delta_create_options(
        vec![
            ("option.delta.enableDeletionVectors", "true"),
            ("delta.enableDeletionVectors", "false"),
        ],
        false,
    );
    let err = provider
        .plan_lakehouse_create(&database, "events", lakehouse_create_request(options))
        .await
        .unwrap_err();
    assert!(
        matches!(&err, CatalogError::InvalidArgument(msg) if msg.contains("delta.enableDeletionVectors=true")),
        "unexpected error: {err:?}"
    );
}

#[tokio::test]
async fn test_replace_rejects_mismatching_second_table_id_property() {
    let server = MockServer::start().await;
    mount_existing_table(&server, "MANAGED", "DELTA").await;
    let provider = mock_provider(&server, "main");
    let database = Namespace::try_from(vec!["default"]).unwrap();

    let mut options = replace_options(CreateTableMode::CreateOrReplace, false);
    options.properties = vec![
        (
            DELTA_UNITY_TABLE_ID_KEY.to_string(),
            DELTA_TABLE_ID.to_string(),
        ),
        ("table_id".to_string(), "wrong-table-id".to_string()),
    ];
    let err = provider
        .stage_table_replacement(&database, "events", StageTableOptions::Definition(options))
        .await
        .unwrap_err();
    assert!(
        matches!(&err, CatalogError::InvalidArgument(msg) if msg.contains("table_id")),
        "unexpected error: {err:?}"
    );
}

#[tokio::test]
async fn test_managed_delta_create_recovery_retries_transient_load_table_error() {
    let server = MockServer::start().await;
    mount_legacy_delta_table(&server).await;
    Mock::given(method("POST"))
        .and(path(DELTA_TABLES_PATH))
        .respond_with(ResponseTemplate::new(500).set_body_string("server error"))
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(path(DELTA_TABLE_PATH))
        .respond_with(ResponseTemplate::new(503).set_body_string("temporarily unavailable"))
        .up_to_n_times(1)
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(path(DELTA_TABLE_PATH))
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
    let status = provider
        .create_table(&database, "events", staged_delta_create_options())
        .await
        .unwrap();
    assert_eq!(status.name, "events");
    assert_eq!(
        received_targets(&server).await,
        vec![
            format!("POST {DELTA_TABLES_PATH}"),
            format!("GET {DELTA_TABLE_PATH}"),
            format!("GET {DELTA_TABLE_PATH}"),
        ]
    );
}

#[tokio::test]
async fn test_legacy_plan_lakehouse_create_honors_ignore_if_exists_on_concurrent_already_exists() {
    let server = MockServer::start().await;
    mount_delta_config(&server, ResponseTemplate::new(404)).await;
    Mock::given(method("POST"))
        .and(path("/staging-tables"))
        .respond_with(ResponseTemplate::new(400).set_body_json(serde_json::json!({
            "error_code": "TABLE_ALREADY_EXISTS",
            "details": [{"reason": "TABLE_ALREADY_EXISTS"}],
            "message": "Table main.default.events already exists"
        })))
        .mount(&server)
        .await;
    mount_legacy_delta_table(&server).await;

    let provider = mock_provider(&server, "main");
    let database = Namespace::try_from(vec!["default"]).unwrap();

    let mut ignore_options = managed_delta_create_options(vec![], true);
    ignore_options.mode = CreateTableMode::CreateIfNotExists;
    let plan = provider
        .plan_lakehouse_create(
            &database,
            "events",
            lakehouse_create_request(ignore_options),
        )
        .await
        .unwrap();
    assert_eq!(plan.materialization, LakehouseCreateMaterialization::None);
    assert_eq!(plan.table.status.location.as_deref(), Some(DELTA_TABLE_URI));

    let mut strict_options = managed_delta_create_options(vec![], true);
    strict_options.mode = CreateTableMode::Create;
    let err = provider
        .plan_lakehouse_create(
            &database,
            "events",
            lakehouse_create_request(strict_options),
        )
        .await
        .unwrap_err();
    assert!(
        matches!(
            &err,
            CatalogError::AlreadyExists(CatalogObject::Table, name)
                if name == "main.default.events"
        ),
        "expected AlreadyExists for strict legacy create, got: {err:?}"
    );
}

#[tokio::test]
async fn test_non_delta_replace_rejected_with_not_supported() {
    let database = Namespace::try_from(vec!["default"]).unwrap();
    let expected = "Unity Catalog supports REPLACE for Delta tables only";

    // Covers both existing and non-existent targets (server has no mocks mounted, proving
    // rejection happens before any network call).
    let server = MockServer::start().await;
    let provider = mock_provider(&server, "main");

    for (mode, is_write_precondition, is_external) in [
        // REPLACE TABLE ... USING parquet (DDL and AS SELECT)
        (CreateTableMode::Replace, false, false),
        (CreateTableMode::Replace, true, false),
        (CreateTableMode::Replace, false, true),
        // CREATE OR REPLACE TABLE ... USING parquet (DDL, AS SELECT, existing & non-existent)
        (CreateTableMode::CreateOrReplace, false, false),
        (CreateTableMode::CreateOrReplace, false, true),
        // df.write.format("parquet").mode("overwrite").saveAsTable(...)
        (CreateTableMode::CreateOrReplace, true, false),
        (CreateTableMode::CreateOrReplace, true, true),
    ] {
        let mut options = replace_options(mode, is_write_precondition);
        options.format = "parquet".to_string();
        options.is_external = is_external;
        if is_external {
            options.location = Some("s3://bucket/parquet_table".to_string());
        }

        let err = provider
            .create_table_metadata_requirement(&options)
            .unwrap_err();
        assert!(
            matches!(&err, CatalogError::NotSupported(message) if message == expected),
            "create_table_metadata_requirement({mode:?}, precondition={is_write_precondition}, external={is_external}): {err:?}"
        );

        let err = provider
            .plan_lakehouse_create(
                &database,
                "pq_table",
                lakehouse_create_request(options.clone()),
            )
            .await
            .unwrap_err();
        assert!(
            matches!(&err, CatalogError::NotSupported(message) if message == expected),
            "plan_lakehouse_create({mode:?}, precondition={is_write_precondition}, external={is_external}): {err:?}"
        );

        let err = provider
            .create_table(&database, "pq_table", options)
            .await
            .unwrap_err();
        assert!(
            matches!(&err, CatalogError::NotSupported(message) if message == expected),
            "create_table({mode:?}, precondition={is_write_precondition}, external={is_external}): {err:?}"
        );
    }

    assert!(
        received_targets(&server).await.is_empty(),
        "non-Delta REPLACE must not issue Unity Catalog HTTP requests"
    );
}

#[test]
fn test_ensure_replace_keeps_columns_merge_schema_subset_and_last_wins() {
    let make_col_status = |name: &str, data_type: DataType, is_partition: bool| TableColumnStatus {
        metadata: Default::default(),
        name: name.to_string(),
        data_type,
        nullable: true,
        comment: None,
        default: None,
        generated_always_as: None,
        identity: None,
        is_partition,
        is_bucket: false,
        is_cluster: false,
    };
    let make_col_opt = |name: &str, data_type: DataType, nullable: bool| CreateTableColumnOptions {
        metadata: Default::default(),
        name: name.to_string(),
        data_type,
        nullable,
        comment: None,
        default: None,
        generated_always_as: None,
        identity: None,
    };

    let nested_existing = DataType::Struct(Fields::from(vec![
        Field::new("a", DataType::Int32, true),
        Field::new("b", DataType::Utf8, true),
    ]));
    let status = TableStatus {
        catalog: Some("main".to_string()),
        database: vec!["default".to_string()],
        name: "events".to_string(),
        kind: TableKind::Table {
            columns: vec![
                make_col_status("p", DataType::Utf8, true),
                make_col_status("id", DataType::Int32, false),
                make_col_status("s", nested_existing, false),
            ],
            comment: None,
            constraints: vec![],
            location: Some(DELTA_TABLE_URI.to_string()),
            format: "delta".to_string(),
            partition_by: identity_partition_fields(&["p".to_string()]),
            sort_by: vec![],
            bucket_by: None,
            properties: vec![],
            is_external: true,
        },
    };

    let merge_opts = |cols: Vec<CreateTableColumnOptions>| {
        let mut opts = replace_options(CreateTableMode::CreateOrReplace, true);
        opts.is_external = true;
        opts.columns = cols;
        opts.properties = vec![("option.mergeSchema".to_string(), "true".to_string())];
        opts
    };

    // Reordered columns (including partitioned `(p, id)` written back as `(id, p)`) and
    // reordered nested struct fields succeed under `mergeSchema=true`.
    let nested_reordered = DataType::Struct(Fields::from(vec![
        Field::new("b", DataType::Utf8, false),
        Field::new("a", DataType::Int32, true),
    ]));
    assert!(
        ensure_replace_keeps_columns(
            &status,
            &merge_opts(vec![
                make_col_opt("id", DataType::Int32, false),
                make_col_opt("s", nested_reordered, true),
                make_col_opt("p", DataType::Utf8, true),
            ]),
            false,
        )
        .is_ok()
    );

    // Subset of columns and nested struct fields succeeds under `mergeSchema=true`.
    let nested_subset =
        DataType::Struct(Fields::from(vec![Field::new("a", DataType::Int32, true)]));
    assert!(
        ensure_replace_keeps_columns(
            &status,
            &merge_opts(vec![
                make_col_opt("id", DataType::Int32, true),
                make_col_opt("s", nested_subset, true),
            ]),
            false,
        )
        .is_ok()
    );

    // Added column, added nested struct field, type change, and case-mismatched duplicate
    // are all rejected under `mergeSchema=true`.
    let nested_added = DataType::Struct(Fields::from(vec![
        Field::new("a", DataType::Int32, true),
        Field::new("b", DataType::Utf8, true),
        Field::new("c", DataType::Float64, true),
    ]));
    for (label, cols) in [
        (
            "added column",
            vec![
                make_col_opt("id", DataType::Int32, true),
                make_col_opt("extra", DataType::Utf8, true),
            ],
        ),
        (
            "added nested struct field",
            vec![make_col_opt("s", nested_added, true)],
        ),
        (
            "type change",
            vec![make_col_opt("id", DataType::Int64, true)],
        ),
        (
            "case-mismatched duplicate",
            vec![make_col_opt("ID", DataType::Int32, true)],
        ),
    ] {
        let err = ensure_replace_keeps_columns(&status, &merge_opts(cols), false).unwrap_err();
        assert!(
            matches!(&err, CatalogError::NotSupported(msg) if msg.contains("cannot change the columns")),
            "{label}: unexpected error {err:?}"
        );
    }

    // Last-wins option semantics: `mergeSchema=true` overridden by `mergeschema=false`
    // does not trigger the mergeSchema guard.
    let mut overridden_false = merge_opts(vec![make_col_opt("extra", DataType::Utf8, true)]);
    overridden_false
        .properties
        .push(("option.mergeschema".to_string(), "false".to_string()));
    assert!(ensure_replace_keeps_columns(&status, &overridden_false, false).is_ok());

    // Conversely, `mergeschema=false` overridden by `mergeSchema=true` rejects drift.
    let mut overridden_true = merge_opts(vec![make_col_opt("extra", DataType::Utf8, true)]);
    overridden_true.properties = vec![
        ("option.mergeschema".to_string(), "false".to_string()),
        ("option.mergeSchema".to_string(), "true".to_string()),
    ];
    let err = ensure_replace_keeps_columns(&status, &overridden_true, false).unwrap_err();
    assert!(
        matches!(&err, CatalogError::NotSupported(msg) if msg.contains("cannot change the columns")),
        "expected NotSupported for last-wins true, got {err:?}"
    );

    // Numeric boolean literals (`"1"` / `"0"`) match `parse_bool` with last-wins semantics.
    for (label, properties, rejected) in [
        ("mergeSchema=1", vec![("option.mergeSchema", "1")], true),
        (
            "overwriteSchema=1",
            vec![("option.overwriteSchema", "1")],
            true,
        ),
        (
            "mergeSchema=true then merge_schema=1",
            vec![("option.mergeSchema", "true"), ("option.merge_schema", "1")],
            true,
        ),
        (
            "overwriteSchema=true then overwrite_schema=1",
            vec![
                ("option.overwriteSchema", "true"),
                ("option.overwrite_schema", "1"),
            ],
            true,
        ),
        (
            "mergeSchema=1 then mergeschema=0",
            vec![("option.mergeSchema", "1"), ("option.mergeschema", "0")],
            false,
        ),
        (
            "mergeSchema=1 then mergeschema=false",
            vec![("option.mergeSchema", "1"), ("option.mergeschema", "false")],
            false,
        ),
        (
            "overwriteSchema=1 then overwriteschema=0",
            vec![
                ("option.overwriteSchema", "1"),
                ("option.overwriteschema", "0"),
            ],
            false,
        ),
    ] {
        let mut opts = merge_opts(vec![make_col_opt("extra", DataType::Utf8, true)]);
        opts.properties = properties
            .into_iter()
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect();
        let res = ensure_replace_keeps_columns(&status, &opts, false);
        assert_eq!(
            matches!(&res, Err(CatalogError::NotSupported(msg)) if msg.contains("cannot change the columns")),
            rejected,
            "{label}: unexpected result {res:?}"
        );
        assert_eq!(res.is_ok(), !rejected, "{label}: unexpected result {res:?}");
    }
}
