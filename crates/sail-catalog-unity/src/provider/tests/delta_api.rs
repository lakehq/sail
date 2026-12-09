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
