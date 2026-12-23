// SPDX-License-Identifier: Apache-2.0

use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use sail_catalog::error::CatalogError;
use sail_catalog::lakehouse::RegisterStagedDeltaTableRequest;
use sail_common_datafusion::catalog::delta::{DeltaCatalogManaged, DeltaCreatedVersion};
use wiremock::matchers::method;
use wiremock::{Mock, MockServer, ResponseTemplate};

use super::*;
use crate::delta_gen;
use crate::provider::delta_api::{
    DeltaCommitApi, MAX_LOAD_TABLE_RESENDS, MAX_LOAD_TABLE_TIMEOUT_RESENDS,
};

#[tokio::test]
async fn test_delta_table_load_retries_a_timeout_once() {
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .respond_with(ResponseTemplate::new(200).set_delay(Duration::from_secs(30)))
        .mount(&server)
        .await;
    let provider = mock_provider(&server, "main");
    let client = reqwest::Client::builder()
        .timeout(Duration::from_millis(50))
        .build()
        .unwrap();
    let requests = AtomicUsize::new(0);
    let build_client = || {
        let client = client.clone();
        async move { Ok((client, None)) }
    };
    let load = |url: String| {
        let requests = &requests;
        move |client: reqwest::Client| {
            let url = url.clone();
            async move {
                requests.fetch_add(1, Ordering::SeqCst);
                let error = client.get(url).send().await.unwrap_err();
                Err::<(), _>(delta_gen::ApiError::<()>::Request(error))
            }
        }
    };

    // A request timeout is retried once, so a server that does not answer delays
    // the load by about twice the request timeout at most.
    let error = provider
        .send_with_resends_inner(build_client, load(server.uri()))
        .await
        .unwrap()
        .unwrap_err();
    assert!(
        matches!(&error, delta_gen::ApiError::Request(e) if e.is_timeout()),
        "{error:?}"
    );
    assert_eq!(
        requests.swap(0, Ordering::SeqCst),
        1 + MAX_LOAD_TABLE_TIMEOUT_RESENDS as usize
    );

    // A connection failure is retried as many times as the other transient failures.
    let error = provider
        .send_with_resends_inner(build_client, load("http://127.0.0.1:1".to_string()))
        .await
        .unwrap()
        .unwrap_err();
    assert!(
        matches!(&error, delta_gen::ApiError::Request(e) if e.is_connect()),
        "{error:?}"
    );
    assert_eq!(
        requests.load(Ordering::SeqCst),
        1 + MAX_LOAD_TABLE_RESENDS as usize
    );
}

/// `with_legacy_delta_api()` skips `/delta/v1/config` and `/delta/v1/.../tables` probes
/// completely (protecting OneLake and legacy-only gateways).
#[tokio::test]
async fn test_with_legacy_delta_api_skips_delta_v1_probes() {
    let server = MockServer::start().await;
    // Simulate a gateway that returns 401 for unknown /delta/v1/* paths.
    mount_delta_config(&server, ResponseTemplate::new(401)).await;
    mount_load_table(&server, ResponseTemplate::new(401)).await;
    mount_legacy_delta_table(&server).await;

    let provider = mock_provider(&server, "main").with_legacy_delta_api();
    let state = resolve_delta_catalog_state(&provider).await.unwrap();
    assert_eq!(
        state,
        Some(delta_catalog_state(
            DeltaCatalogManaged::Undetermined,
            None,
            true,
        ))
    );
    assert_eq!(received_targets(&server).await, vec![LEGACY_TABLE_TARGET]);
}

#[tokio::test]
async fn test_delta_maintenance_requires_explicit_grants() {
    use serde_json::json;

    for (grants, reorganization, cleanup) in [
        (None, false, false),
        (Some(json!([])), false, false),
        (
            Some(json!(["METADATA_CLEANUP", "data_cleanup"])),
            false,
            false,
        ),
        (Some(json!(["DATA_REORGANIZATION"])), true, false),
        (Some(json!(["DATA_CLEANUP", "UNKNOWN"])), false, true),
        (
            Some(json!(["DATA_CLEANUP", "DATA_REORGANIZATION"])),
            true,
            true,
        ),
    ] {
        let server = MockServer::start().await;
        mount_delta_config_ok(&server).await;
        mount_legacy_delta_table(&server).await;
        let mut response = json!({
            "metadata": {
                "table-uuid": DELTA_TABLE_ID,
                "table-type": "MANAGED",
                "location": DELTA_TABLE_URI,
                "properties": {"delta.feature.catalogManaged": "supported"}
            },
            "latest-table-version": 0,
            "commits": []
        });
        if let Some(grants) = grants {
            response["allowed-maintenance-operations"] = grants;
        }
        mount_load_table(&server, ResponseTemplate::new(200).set_body_json(response)).await;
        let provider = mock_provider(&server, "main");
        let state = resolve_delta_catalog_state(&provider)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(state.data_reorganization_allowed, reorganization);
        assert_eq!(state.data_cleanup_allowed, cleanup);
    }
}

#[test]
fn test_delta_commit_api_staging_context_codec() {
    assert_eq!(DeltaCommitApi::V1.staging_context(), "v1");
    assert_eq!(DeltaCommitApi::Preview.staging_context(), "preview");
    assert_eq!(
        DeltaCommitApi::from_staging_context("v1").unwrap(),
        DeltaCommitApi::V1
    );
    assert_eq!(
        DeltaCommitApi::from_staging_context("preview").unwrap(),
        DeltaCommitApi::Preview
    );
    for invalid in ["", "V1", "PREVIEW", "v2", "legacy"] {
        let error = DeltaCommitApi::from_staging_context(invalid).unwrap_err();
        assert!(
            matches!(&error, CatalogError::Internal(message) if message.contains("unknown Unity Catalog Delta staging context")),
            "{invalid:?}: {error:?}"
        );
    }
}

#[tokio::test]
async fn test_register_staged_delta_table_fails_closed_without_valid_staging_context() {
    let server = MockServer::start().await;
    let provider = mock_provider(&server, "main");
    let database = Namespace::try_from(vec!["default"]).unwrap();
    let request = |staging_context| RegisterStagedDeltaTableRequest {
        catalog_table: vec!["main".to_string(), "default".to_string(), "t".to_string()],
        location: "file:///tmp/staged".to_string(),
        staging_table_id: "00000000-0000-0000-0000-000000000001".to_string(),
        staging_context,
        create_commit: DeltaCreatedVersion::default(),
        comment: None,
        if_not_exists: false,
    };

    let missing_err = provider
        .register_staged_delta_table(&database, "t", request(None))
        .await
        .unwrap_err();
    assert!(
        matches!(&missing_err, CatalogError::Internal(message) if message.contains("missing Unity Catalog staging context")),
        "{missing_err:?}"
    );

    let unknown_err = provider
        .register_staged_delta_table(&database, "t", request(Some("unknown".to_string())))
        .await
        .unwrap_err();
    assert!(
        matches!(&unknown_err, CatalogError::Internal(message) if message.contains("unknown Unity Catalog Delta staging context")),
        "{unknown_err:?}"
    );
    assert!(received_targets(&server).await.is_empty());
}

#[tokio::test]
async fn test_get_lakehouse_table_parallel_v1_overlap_and_fallback_cases() {
    use std::time::Instant;

    use sail_catalog::lakehouse::ResolveLakehouseTableRequest;
    use sail_common_datafusion::catalog::LakehouseOperation;
    use serde_json::json;
    use wiremock::matchers::{path, path_regex};

    let server = MockServer::start().await;

    // 1. Latch V1 via `/delta/v1/config` on first lookup.
    mount_delta_config_ok(&server).await;

    let legacy_table_path = |name: &str| {
        path_regex(format!(
            r"^/tables/main(?:\.|%2[Ee])default(?:\.|%2[Ee]){name}$"
        ))
    };
    let managed_delta_table_json = |name: &str| {
        json!({
            "name": name,
            "catalog_name": "main",
            "schema_name": "default",
            "table_type": "MANAGED",
            "data_source_format": "DELTA",
            "storage_location": format!("s3://bucket/{name}"),
            "table_id": format!("tid-{name}"),
            "columns": [
                {"name": "id", "type_name": "LONG", "type_text": "bigint", "type_json": "{\"name\":\"id\",\"type\":\"long\",\"nullable\":true,\"metadata\":{}}", "position": 0, "nullable": true}
            ],
            "properties": {
                "delta.feature.catalogManaged": "supported"
            }
        })
    };
    let delta_load_response_json = |name: &str| {
        json!({
            "metadata": {
                "table-uuid": format!("tid-{name}"),
                "location": format!("s3://bucket/{name}"),
                "table-type": "MANAGED",
                "properties": {
                    "delta.feature.catalogManaged": "supported"
                }
            },
            "commits": [],
            "latest-table-version": 0
        })
    };

    // Warmup call to latch V1 for catalog "main".
    Mock::given(method("GET"))
        .and(legacy_table_path("warmup"))
        .respond_with(ResponseTemplate::new(200).set_body_json(managed_delta_table_json("warmup")))
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(path(
            "/delta/v1/catalogs/main/schemas/default/tables/warmup",
        ))
        .respond_with(ResponseTemplate::new(200).set_body_json(delta_load_response_json("warmup")))
        .mount(&server)
        .await;

    let provider = mock_provider(&server, "main");
    let database = Namespace::try_from(vec!["default"]).unwrap();
    let req = |name: &str| ResolveLakehouseTableRequest {
        catalog_table: vec!["main".to_string(), "default".to_string(), name.to_string()],
        operation: LakehouseOperation::Read,
        requested_format: None,
        options: vec![],
    };

    provider
        .get_lakehouse_table(&database, "warmup", req("warmup"))
        .await
        .unwrap();
    assert!(provider.is_delta_v1_latched("main"));

    // Case 1: Managed Delta table overlaps `get_table` (150ms) and `load_table` (150ms),
    // and only calls `load_table` once.
    Mock::given(method("GET"))
        .and(legacy_table_path("manageddelta"))
        .respond_with(
            ResponseTemplate::new(200)
                .set_delay(Duration::from_millis(150))
                .set_body_json(managed_delta_table_json("manageddelta")),
        )
        .expect(1)
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(path(
            "/delta/v1/catalogs/main/schemas/default/tables/manageddelta",
        ))
        .respond_with(
            ResponseTemplate::new(200)
                .set_delay(Duration::from_millis(150))
                .set_body_json(delta_load_response_json("manageddelta")),
        )
        .expect(1)
        .mount(&server)
        .await;

    let t0 = Instant::now();
    let (_status, resolved) = provider
        .get_lakehouse_table(&database, "manageddelta", req("manageddelta"))
        .await
        .unwrap();
    let elapsed = t0.elapsed();
    assert!(
        elapsed < Duration::from_millis(280),
        "expected overlapped requests (<280ms), got {elapsed:?}"
    );
    assert_eq!(
        resolved.execution.delta.as_ref().map(|d| d.catalog_managed),
        Some(DeltaCatalogManaged::Yes)
    );

    // Case 2: Failed `get_table` returns promptly without waiting for a slow `load_table`.
    Mock::given(method("GET"))
        .and(legacy_table_path("missing"))
        .respond_with(ResponseTemplate::new(404).set_body_json(json!({
            "error_code": "TABLE_DOES_NOT_EXIST",
            "message": "table not found"
        })))
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(path(
            "/delta/v1/catalogs/main/schemas/default/tables/missing",
        ))
        .respond_with(ResponseTemplate::new(200).set_delay(Duration::from_secs(5)))
        .mount(&server)
        .await;

    let t0 = Instant::now();
    let err = provider
        .get_lakehouse_table(&database, "missing", req("missing"))
        .await
        .unwrap_err();
    assert!(matches!(err, CatalogError::NotFound(_, _)), "{err:?}");
    assert!(
        t0.elapsed() < Duration::from_secs(1),
        "failed get_table waited for slow load_table: {:?}",
        t0.elapsed()
    );

    // Case 3: Non-Delta table returns promptly without waiting for a slow `load_table`.
    Mock::given(method("GET"))
        .and(legacy_table_path("parquettbl"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "name": "parquettbl",
            "catalog_name": "main",
            "schema_name": "default",
            "table_type": "EXTERNAL",
            "data_source_format": "PARQUET",
            "storage_location": "s3://bucket/parquettbl",
            "columns": [
                {"name": "id", "type_name": "LONG", "type_text": "bigint", "type_json": "{\"name\":\"id\",\"type\":\"long\",\"nullable\":true,\"metadata\":{}}", "position": 0, "nullable": true}
            ]
        })))
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(path(
            "/delta/v1/catalogs/main/schemas/default/tables/parquettbl",
        ))
        .respond_with(ResponseTemplate::new(200).set_delay(Duration::from_secs(5)))
        .mount(&server)
        .await;

    let t0 = Instant::now();
    let (_status, resolved) = provider
        .get_lakehouse_table(&database, "parquettbl", req("parquettbl"))
        .await
        .unwrap();
    assert!(resolved.execution.delta.is_none());
    assert!(
        t0.elapsed() < Duration::from_secs(1),
        "non-Delta table waited for slow load_table: {:?}",
        t0.elapsed()
    );
}

#[tokio::test]
async fn test_rename_delta_table_v1_managed_external_and_idempotent() {
    use serde_json::json;
    use wiremock::matchers::{body_json, path_regex};

    let legacy_table_path = |name: &str| {
        let pat = name.replace('_', "(?:_|%5[Ff])");
        path_regex(format!(
            r"^/tables/main(?:\.|%2[Ee])default(?:\.|%2[Ee]){pat}$"
        ))
    };
    let delta_rename_path = |name: &str| {
        let pat = name.replace('_', "(?:_|%5[Ff])");
        path_regex(format!(
            r"^/delta/v1/catalogs/main/schemas/default/tables/{pat}/rename$"
        ))
    };

    let server = MockServer::start().await;
    mount_delta_config_ok(&server).await;
    Mock::given(method("GET"))
        .and(legacy_table_path("src_managed"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "name": "src_managed",
            "catalog_name": "main",
            "schema_name": "default",
            "table_id": DELTA_TABLE_ID,
            "table_type": "MANAGED",
            "data_source_format": "DELTA",
            "storage_location": DELTA_TABLE_URI,
            "columns": []
        })))
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(legacy_table_path("src_external"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "name": "src_external",
            "catalog_name": "main",
            "schema_name": "default",
            "table_id": "22222222-2222-2222-2222-222222222222",
            "table_type": "EXTERNAL",
            "data_source_format": "DELTA",
            "storage_location": "s3://bucket/ext",
            "columns": []
        })))
        .mount(&server)
        .await;
    Mock::given(method("POST"))
        .and(delta_rename_path("src_managed"))
        .and(body_json(json!({"new-name": "dst_managed"})))
        .respond_with(ResponseTemplate::new(204))
        .expect(1)
        .mount(&server)
        .await;
    Mock::given(method("POST"))
        .and(delta_rename_path("src_external"))
        .and(body_json(json!({"new-name": "dst_external"})))
        .respond_with(ResponseTemplate::new(204))
        .expect(1)
        .mount(&server)
        .await;

    Mock::given(method("GET"))
        .and(path_regex(r"^/schemas/MAIN(?:\.|%2[Ee])DEFAULT$"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "catalog_name":"main","name":"default"
        })))
        .expect(1)
        .mount(&server)
        .await;
    Mock::given(method("POST"))
        .and(delta_rename_path("src_managed"))
        .and(body_json(json!({"new-name": "SRC_MANAGED"})))
        .respond_with(ResponseTemplate::new(204))
        .expect(1)
        .mount(&server)
        .await;

    let provider = mock_provider(&server, "main");
    let ns_short = Namespace::try_from(vec!["default"]).unwrap();
    let ns_full = Namespace::try_from(vec!["MAIN", "DEFAULT"]).unwrap();

    // Managed Delta rename (accepting short -> canonical same schema)
    provider
        .rename_table(&ns_short, "src_managed", &ns_full, "dst_managed")
        .await
        .unwrap();

    // External Delta rename
    provider
        .rename_table(&ns_short, "src_external", &ns_short, "dst_external")
        .await
        .unwrap();

    // A case-only rename must reach the server. Only an exact match is a no-op.
    provider
        .rename_table(&ns_short, "src_managed", &ns_short, "src_managed")
        .await
        .unwrap();
    provider
        .rename_table(&ns_short, "src_managed", &ns_short, "SRC_MANAGED")
        .await
        .unwrap();
}

#[tokio::test]
async fn test_rename_delta_table_rejects_cross_schema_legacy_non_delta_and_maps_errors() {
    use sail_catalog::error::CatalogObject;
    use serde_json::json;
    use wiremock::matchers::path_regex;

    let legacy_table_path = |name: &str| {
        let pat = name.replace('_', "(?:_|%5[Ff])");
        path_regex(format!(
            r"^/tables/main(?:\.|%2[Ee])default(?:\.|%2[Ee]){pat}$"
        ))
    };
    let delta_rename_path = |name: &str| {
        let pat = name.replace('_', "(?:_|%5[Ff])");
        path_regex(format!(
            r"^/delta/v1/catalogs/main/schemas/default/tables/{pat}/rename$"
        ))
    };

    let server = MockServer::start().await;
    let ns1 = Namespace::try_from(vec!["default"]).unwrap();
    let ns2 = Namespace::try_from(vec!["other"]).unwrap();
    let other_cat = Namespace::try_from(vec!["other_cat", "default"]).unwrap();

    // Cross-schema and cross-catalog rejected without any HTTP calls
    let provider = mock_provider(&server, "main");
    let err = provider
        .rename_table(&ns1, "src", &ns2, "dst")
        .await
        .unwrap_err();
    assert!(matches!(err, CatalogError::NotSupported(_)), "{err:?}");
    let err = provider
        .rename_table(&ns1, "src", &other_cat, "dst")
        .await
        .unwrap_err();
    assert!(matches!(err, CatalogError::NotSupported(_)), "{err:?}");
    assert!(received_targets(&server).await.is_empty());

    // Legacy Preview API returns NotSupported without probing /delta/v1
    let legacy_provider = mock_provider(&server, "main").with_legacy_delta_api();
    let err = legacy_provider
        .rename_table(&ns1, "src", &ns1, "dst")
        .await
        .unwrap_err();
    assert!(matches!(err, CatalogError::NotSupported(_)), "{err:?}");
    assert!(received_targets(&server).await.is_empty());

    // V1 server: reject non-Delta table, map 409 AlreadyExists, 404 NoSuchTable, 501 NotImplemented
    mount_delta_config_ok(&server).await;
    Mock::given(method("GET"))
        .and(legacy_table_path("parquet_tbl"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "name": "parquet_tbl",
            "catalog_name": "main",
            "schema_name": "default",
            "table_id": "33333333-3333-3333-3333-333333333333",
            "table_type": "EXTERNAL",
            "data_source_format": "PARQUET",
            "storage_location": "s3://bucket/parquet_tbl",
            "columns": []
        })))
        .mount(&server)
        .await;
    let err = provider
        .rename_table(&ns1, "parquet_tbl", &ns1, "dst")
        .await
        .unwrap_err();
    assert!(matches!(err, CatalogError::NotSupported(_)), "{err:?}");

    for (src_name, status, body, check_kind) in [
        (
            "t_conflict",
            409,
            json!({"error": {"type": "AlreadyExistsException", "code": 409, "message": "exists"}}),
            "already_exists",
        ),
        (
            "t_missing_race",
            404,
            json!({"error": {"type": "NoSuchTableException", "code": 404, "message": "gone"}}),
            "not_found",
        ),
        (
            "t_unimplemented",
            501,
            json!({"message": "not implemented"}),
            "not_supported",
        ),
    ] {
        Mock::given(method("GET"))
            .and(legacy_table_path(src_name))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "name": src_name,
                "catalog_name": "main",
                "schema_name": "default",
                "table_id": DELTA_TABLE_ID,
                "table_type": "MANAGED",
                "data_source_format": "DELTA",
                "storage_location": DELTA_TABLE_URI,
                "columns": []
            })))
            .mount(&server)
            .await;
        Mock::given(method("POST"))
            .and(delta_rename_path(src_name))
            .respond_with(ResponseTemplate::new(status).set_body_json(body))
            .mount(&server)
            .await;
        if check_kind == "not_supported" {
            Mock::given(method("PATCH"))
                .and(legacy_table_path(src_name))
                .respond_with(ResponseTemplate::new(405).set_body_string("method not allowed"))
                .mount(&server)
                .await;
        }
        let err = provider
            .rename_table(&ns1, src_name, &ns1, "dst")
            .await
            .unwrap_err();
        match check_kind {
            "already_exists" => assert!(
                matches!(err, CatalogError::AlreadyExists(CatalogObject::Table, _)),
                "{err:?}"
            ),
            "not_found" => assert!(
                matches!(err, CatalogError::NotFound(CatalogObject::Table, _)),
                "{err:?}"
            ),
            "not_supported" => assert!(matches!(err, CatalogError::NotSupported(_)), "{err:?}"),
            _ => unreachable!(),
        }
    }
}

#[tokio::test]
async fn test_rename_delta_table_indeterminate_503_readback_confirms_by_table_id() {
    use serde_json::json;
    use wiremock::matchers::{path, path_regex};

    let legacy_table_path = |name: &str| {
        path_regex(format!(
            r"^/tables/main(?:\.|%2[Ee])default(?:\.|%2[Ee]){name}$"
        ))
    };

    // Case 1: 503 after server actually renamed -> readback sees old=404, new=same table_id -> Ok(())
    let server = MockServer::start().await;
    mount_delta_config_ok(&server).await;
    Mock::given(method("GET"))
        .and(legacy_table_path("src"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "name": "src",
            "catalog_name": "main",
            "schema_name": "default",
            "table_id": DELTA_TABLE_ID,
            "table_type": "MANAGED",
            "data_source_format": "DELTA",
            "storage_location": DELTA_TABLE_URI,
            "columns": []
        })))
        .up_to_n_times(1)
        .with_priority(1)
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(legacy_table_path("src"))
        .respond_with(ResponseTemplate::new(404).set_body_json(json!({
            "error_code": "TABLE_DOES_NOT_EXIST",
            "message": "not found"
        })))
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(legacy_table_path("dst"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "name": "dst",
            "catalog_name": "main",
            "schema_name": "default",
            "table_id": DELTA_TABLE_ID,
            "table_type": "MANAGED",
            "data_source_format": "DELTA",
            "storage_location": DELTA_TABLE_URI,
            "columns": []
        })))
        .mount(&server)
        .await;
    Mock::given(method("POST"))
        .and(path(
            "/delta/v1/catalogs/main/schemas/default/tables/src/rename",
        ))
        .respond_with(ResponseTemplate::new(503).set_body_string("lost reply"))
        .mount(&server)
        .await;

    let provider = mock_provider(&server, "main");
    let ns = Namespace::try_from(vec!["default"]).unwrap();
    provider.rename_table(&ns, "src", &ns, "dst").await.unwrap();

    // Case 2: 503 when destination has a DIFFERENT table_id -> CommitStateUnknown (must not false-confirm)
    let server2 = MockServer::start().await;
    mount_delta_config_ok(&server2).await;
    Mock::given(method("GET"))
        .and(legacy_table_path("src"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "name": "src",
            "catalog_name": "main",
            "schema_name": "default",
            "table_id": DELTA_TABLE_ID,
            "table_type": "MANAGED",
            "data_source_format": "DELTA",
            "storage_location": DELTA_TABLE_URI,
            "columns": []
        })))
        .up_to_n_times(1)
        .with_priority(1)
        .mount(&server2)
        .await;
    Mock::given(method("GET"))
        .and(legacy_table_path("src"))
        .respond_with(ResponseTemplate::new(404).set_body_json(json!({
            "error_code": "TABLE_DOES_NOT_EXIST",
            "message": "not found"
        })))
        .mount(&server2)
        .await;
    Mock::given(method("GET"))
        .and(legacy_table_path("dst"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "name": "dst",
            "catalog_name": "main",
            "schema_name": "default",
            "table_id": "99999999-9999-9999-9999-999999999999",
            "table_type": "MANAGED",
            "data_source_format": "DELTA",
            "storage_location": "s3://bucket/other",
            "columns": []
        })))
        .mount(&server2)
        .await;
    Mock::given(method("POST"))
        .and(path(
            "/delta/v1/catalogs/main/schemas/default/tables/src/rename",
        ))
        .respond_with(ResponseTemplate::new(503).set_body_string("lost reply"))
        .mount(&server2)
        .await;

    let provider2 = mock_provider(&server2, "main");
    let err = provider2
        .rename_table(&ns, "src", &ns, "dst")
        .await
        .unwrap_err();
    assert!(
        matches!(err, CatalogError::CommitStateUnknown(_)),
        "{err:?}"
    );

    // Case 3: 503 after rename committed AND another client recreated `src` with a different
    // nonempty table_id -> destination has expected UUID, source has a different UUID -> Ok(()).
    let server3 = MockServer::start().await;
    mount_delta_config_ok(&server3).await;
    Mock::given(method("GET"))
        .and(legacy_table_path("src"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "name": "src",
            "catalog_name": "main",
            "schema_name": "default",
            "table_id": DELTA_TABLE_ID,
            "table_type": "MANAGED",
            "data_source_format": "DELTA",
            "storage_location": DELTA_TABLE_URI,
            "columns": []
        })))
        .up_to_n_times(1)
        .with_priority(1)
        .mount(&server3)
        .await;
    Mock::given(method("GET"))
        .and(legacy_table_path("src"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "name": "src",
            "catalog_name": "main",
            "schema_name": "default",
            "table_id": "88888888-8888-8888-8888-888888888888",
            "table_type": "MANAGED",
            "data_source_format": "DELTA",
            "storage_location": "s3://bucket/recreated_src",
            "columns": []
        })))
        .mount(&server3)
        .await;
    Mock::given(method("GET"))
        .and(legacy_table_path("dst"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "name": "dst",
            "catalog_name": "main",
            "schema_name": "default",
            "table_id": DELTA_TABLE_ID,
            "table_type": "MANAGED",
            "data_source_format": "DELTA",
            "storage_location": DELTA_TABLE_URI,
            "columns": []
        })))
        .mount(&server3)
        .await;
    Mock::given(method("POST"))
        .and(path(
            "/delta/v1/catalogs/main/schemas/default/tables/src/rename",
        ))
        .respond_with(ResponseTemplate::new(503).set_body_string("lost reply"))
        .mount(&server3)
        .await;

    let provider3 = mock_provider(&server3, "main");
    provider3
        .rename_table(&ns, "src", &ns, "dst")
        .await
        .unwrap();

    // Case 4: 503 when source readback has an empty/missing table_id -> CommitStateUnknown.
    let server4 = MockServer::start().await;
    mount_delta_config_ok(&server4).await;
    Mock::given(method("GET"))
        .and(legacy_table_path("src"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "name": "src",
            "catalog_name": "main",
            "schema_name": "default",
            "table_id": DELTA_TABLE_ID,
            "table_type": "MANAGED",
            "data_source_format": "DELTA",
            "storage_location": DELTA_TABLE_URI,
            "columns": []
        })))
        .up_to_n_times(1)
        .with_priority(1)
        .mount(&server4)
        .await;
    Mock::given(method("GET"))
        .and(legacy_table_path("src"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "name": "src",
            "catalog_name": "main",
            "schema_name": "default",
            "table_id": "",
            "table_type": "MANAGED",
            "data_source_format": "DELTA",
            "storage_location": "s3://bucket/unknown_src",
            "columns": []
        })))
        .mount(&server4)
        .await;
    Mock::given(method("GET"))
        .and(legacy_table_path("dst"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "name": "dst",
            "catalog_name": "main",
            "schema_name": "default",
            "table_id": DELTA_TABLE_ID,
            "table_type": "MANAGED",
            "data_source_format": "DELTA",
            "storage_location": DELTA_TABLE_URI,
            "columns": []
        })))
        .mount(&server4)
        .await;
    Mock::given(method("POST"))
        .and(path(
            "/delta/v1/catalogs/main/schemas/default/tables/src/rename",
        ))
        .respond_with(ResponseTemplate::new(503).set_body_string("lost reply"))
        .mount(&server4)
        .await;

    let provider4 = mock_provider(&server4, "main");
    let err = provider4
        .rename_table(&ns, "src", &ns, "dst")
        .await
        .unwrap_err();
    assert!(
        matches!(err, CatalogError::CommitStateUnknown(_)),
        "{err:?}"
    );
}

#[tokio::test]
async fn test_rename_delta_table_falls_back_to_patch_when_delta_v1_rename_unavailable() {
    use sail_catalog::error::CatalogObject;
    use serde_json::json;
    use wiremock::matchers::{body_json, path_regex};

    let legacy_table_path = |name: &str| {
        let pat = name.replace('_', "(?:_|%5[Ff])");
        path_regex(format!(
            r"^/tables/main(?:\.|%2[Ee])default(?:\.|%2[Ee]){pat}$"
        ))
    };
    let delta_rename_path = |name: &str| {
        let pat = name.replace('_', "(?:_|%5[Ff])");
        path_regex(format!(
            r"^/delta/v1/catalogs/main/schemas/default/tables/{pat}/rename$"
        ))
    };
    let delta_table_json = |name: &str, table_id: &str| {
        json!({
            "name": name,
            "catalog_name": "main",
            "schema_name": "default",
            "table_id": table_id,
            "table_type": "MANAGED",
            "data_source_format": "DELTA",
            "storage_location": DELTA_TABLE_URI,
            "columns": []
        })
    };

    // 1. V1 server returning 404 ENDPOINT_NOT_FOUND on /delta/v1/.../rename falls back to PATCH /tables/{full_name}
    let server = MockServer::start().await;
    mount_delta_config_ok(&server).await;
    Mock::given(method("GET"))
        .and(legacy_table_path("src_patch"))
        .respond_with(
            ResponseTemplate::new(200).set_body_json(delta_table_json("src_patch", DELTA_TABLE_ID)),
        )
        .mount(&server)
        .await;
    Mock::given(method("POST"))
        .and(delta_rename_path("src_patch"))
        .respond_with(ResponseTemplate::new(404).set_body_json(json!({
            "error_code": "ENDPOINT_NOT_FOUND",
            "message": "Endpoint not found"
        })))
        .expect(1)
        .mount(&server)
        .await;
    Mock::given(method("PATCH"))
        .and(legacy_table_path("src_patch"))
        .and(body_json(json!({"new_name": "dst_patch"})))
        .respond_with(
            ResponseTemplate::new(200).set_body_json(delta_table_json("dst_patch", DELTA_TABLE_ID)),
        )
        .expect(1)
        .mount(&server)
        .await;

    let provider = mock_provider(&server, "main");
    let ns = Namespace::try_from(vec!["default"]).unwrap();
    provider
        .rename_table(&ns, "src_patch", &ns, "dst_patch")
        .await
        .unwrap();

    // 2. PATCH fallback maps 409/400 conflict, 404 TABLE_DOES_NOT_EXIST, and 405 NotSupported
    for (src_name, patch_status, patch_body, expected) in [
        (
            "patch_conflict",
            409,
            json!({"error_code": "RESOURCE_ALREADY_EXISTS", "message": "already exists"}),
            "already_exists",
        ),
        (
            "patch_missing",
            404,
            json!({"error_code": "TABLE_DOES_NOT_EXIST", "message": "not found"}),
            "not_found",
        ),
        (
            "patch_unsupported",
            405,
            json!({"message": "method not allowed"}),
            "not_supported",
        ),
    ] {
        Mock::given(method("GET"))
            .and(legacy_table_path(src_name))
            .respond_with(
                ResponseTemplate::new(200)
                    .set_body_json(delta_table_json(src_name, DELTA_TABLE_ID)),
            )
            .mount(&server)
            .await;
        Mock::given(method("POST"))
            .and(delta_rename_path(src_name))
            .respond_with(ResponseTemplate::new(404).set_body_json(json!({
                "error_code": "ENDPOINT_NOT_FOUND",
                "message": "Endpoint not found"
            })))
            .mount(&server)
            .await;
        Mock::given(method("PATCH"))
            .and(legacy_table_path(src_name))
            .respond_with(ResponseTemplate::new(patch_status).set_body_json(patch_body))
            .mount(&server)
            .await;
        let err = provider
            .rename_table(&ns, src_name, &ns, "dst")
            .await
            .unwrap_err();
        match expected {
            "already_exists" => assert!(
                matches!(err, CatalogError::AlreadyExists(CatalogObject::Table, _)),
                "{err:?}"
            ),
            "not_found" => assert!(
                matches!(err, CatalogError::NotFound(CatalogObject::Table, _)),
                "{err:?}"
            ),
            "not_supported" => assert!(matches!(err, CatalogError::NotSupported(_)), "{err:?}"),
            _ => unreachable!(),
        }
    }

    // 3. PATCH fallback 503 indeterminate reply confirms completion by table_id readback
    Mock::given(method("GET"))
        .and(legacy_table_path("patch_503"))
        .respond_with(
            ResponseTemplate::new(200).set_body_json(delta_table_json("patch_503", DELTA_TABLE_ID)),
        )
        .up_to_n_times(1)
        .with_priority(1)
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(legacy_table_path("patch_503"))
        .respond_with(ResponseTemplate::new(404).set_body_json(json!({
            "error_code": "TABLE_DOES_NOT_EXIST",
            "message": "not found"
        })))
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(legacy_table_path("patch_503_dst"))
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_json(delta_table_json("patch_503_dst", DELTA_TABLE_ID)),
        )
        .mount(&server)
        .await;
    Mock::given(method("POST"))
        .and(delta_rename_path("patch_503"))
        .respond_with(ResponseTemplate::new(404).set_body_json(json!({
            "error_code": "ENDPOINT_NOT_FOUND",
            "message": "Endpoint not found"
        })))
        .mount(&server)
        .await;
    Mock::given(method("PATCH"))
        .and(legacy_table_path("patch_503"))
        .respond_with(ResponseTemplate::new(503).set_body_string("lost reply"))
        .mount(&server)
        .await;
    provider
        .rename_table(&ns, "patch_503", &ns, "patch_503_dst")
        .await
        .unwrap();

    // 3b. PATCH fallback 503 also confirms completion when the old name was recreated with a
    //     different nonempty table_id while destination holds the original table_id.
    Mock::given(method("GET"))
        .and(legacy_table_path("patch_503_recreated"))
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_json(delta_table_json("patch_503_recreated", DELTA_TABLE_ID)),
        )
        .up_to_n_times(1)
        .with_priority(1)
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(legacy_table_path("patch_503_recreated"))
        .respond_with(ResponseTemplate::new(200).set_body_json(delta_table_json(
            "patch_503_recreated",
            "88888888-8888-8888-8888-888888888888",
        )))
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(legacy_table_path("patch_503_recreated_dst"))
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_json(delta_table_json("patch_503_recreated_dst", DELTA_TABLE_ID)),
        )
        .mount(&server)
        .await;
    Mock::given(method("POST"))
        .and(delta_rename_path("patch_503_recreated"))
        .respond_with(ResponseTemplate::new(404).set_body_json(json!({
            "error_code": "ENDPOINT_NOT_FOUND",
            "message": "Endpoint not found"
        })))
        .mount(&server)
        .await;
    Mock::given(method("PATCH"))
        .and(legacy_table_path("patch_503_recreated"))
        .respond_with(ResponseTemplate::new(503).set_body_string("lost reply"))
        .mount(&server)
        .await;
    provider
        .rename_table(&ns, "patch_503_recreated", &ns, "patch_503_recreated_dst")
        .await
        .unwrap();

    // 3c. PATCH fallback 503 returns CommitStateUnknown when recreated source has empty table_id.
    Mock::given(method("GET"))
        .and(legacy_table_path("patch_503_empty_id"))
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_json(delta_table_json("patch_503_empty_id", DELTA_TABLE_ID)),
        )
        .up_to_n_times(1)
        .with_priority(1)
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(legacy_table_path("patch_503_empty_id"))
        .respond_with(
            ResponseTemplate::new(200).set_body_json(delta_table_json("patch_503_empty_id", "")),
        )
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(legacy_table_path("patch_503_empty_id_dst"))
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_json(delta_table_json("patch_503_empty_id_dst", DELTA_TABLE_ID)),
        )
        .mount(&server)
        .await;
    Mock::given(method("POST"))
        .and(delta_rename_path("patch_503_empty_id"))
        .respond_with(ResponseTemplate::new(404).set_body_json(json!({
            "error_code": "ENDPOINT_NOT_FOUND",
            "message": "Endpoint not found"
        })))
        .mount(&server)
        .await;
    Mock::given(method("PATCH"))
        .and(legacy_table_path("patch_503_empty_id"))
        .respond_with(ResponseTemplate::new(503).set_body_string("lost reply"))
        .mount(&server)
        .await;
    let err = provider
        .rename_table(&ns, "patch_503_empty_id", &ns, "patch_503_empty_id_dst")
        .await
        .unwrap_err();
    assert!(
        matches!(err, CatalogError::CommitStateUnknown(_)),
        "{err:?}"
    );

    // 4. Preview-only server without /delta/v1 still succeeds if PATCH /tables/{full_name} is supported,
    //    and returns NotSupported if PATCH returns 405.
    let preview_server = MockServer::start().await;
    mount_delta_config(&preview_server, ResponseTemplate::new(404)).await;
    Mock::given(method("GET"))
        .and(path_regex(
            r"^/delta/v1/catalogs/main/schemas/default/tables/.*$",
        ))
        .respond_with(ResponseTemplate::new(404))
        .mount(&preview_server)
        .await;
    Mock::given(method("GET"))
        .and(legacy_table_path("preview_ok"))
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_json(delta_table_json("preview_ok", DELTA_TABLE_ID)),
        )
        .mount(&preview_server)
        .await;
    Mock::given(method("PATCH"))
        .and(legacy_table_path("preview_ok"))
        .and(body_json(json!({"new_name": "preview_renamed"})))
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_json(delta_table_json("preview_renamed", DELTA_TABLE_ID)),
        )
        .expect(1)
        .mount(&preview_server)
        .await;
    Mock::given(method("GET"))
        .and(legacy_table_path("preview_405"))
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_json(delta_table_json("preview_405", DELTA_TABLE_ID)),
        )
        .mount(&preview_server)
        .await;
    Mock::given(method("PATCH"))
        .and(legacy_table_path("preview_405"))
        .respond_with(ResponseTemplate::new(405))
        .expect(1)
        .mount(&preview_server)
        .await;

    let preview_provider = mock_provider(&preview_server, "main");
    preview_provider
        .rename_table(&ns, "preview_ok", &ns, "preview_renamed")
        .await
        .unwrap();
    let err = preview_provider
        .rename_table(&ns, "preview_405", &ns, "preview_dst")
        .await
        .unwrap_err();
    assert!(matches!(err, CatalogError::NotSupported(_)), "{err:?}");
}
