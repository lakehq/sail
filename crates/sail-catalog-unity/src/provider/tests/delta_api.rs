// SPDX-License-Identifier: Apache-2.0

use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use sail_catalog::error::CatalogError;
use sail_catalog::lakehouse::RegisterStagedDeltaTableRequest;
use sail_catalog::provider::{DeltaRatifiedPort, LakehouseResolverPort};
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
        .unwrap()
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
        .unwrap()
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
        .unwrap()
        .unwrap();
    assert!(resolved.execution.delta.is_none());
    assert!(
        t0.elapsed() < Duration::from_secs(1),
        "non-Delta table waited for slow load_table: {:?}",
        t0.elapsed()
    );
}
