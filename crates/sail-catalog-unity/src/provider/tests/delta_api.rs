// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use sail_catalog::error::{CatalogError, CatalogObject, CatalogResult};
use sail_catalog::provider::{CatalogProvider, Namespace};
use sail_common_datafusion::catalog::LakehouseOperation;
use sail_common_datafusion::catalog::delta::{DeltaCatalogManaged, DeltaCatalogState};
use wiremock::matchers::{method, path};
use wiremock::{Mock, MockServer, ResponseTemplate};

use super::*;
use crate::delta_gen;
use crate::provider::delta_api::{
    DeltaCommitApi, MAX_LOAD_TABLE_RESENDS, MAX_LOAD_TABLE_TIMEOUT_RESENDS, get_with_resends,
    jittered_backoff, parse_retry_after,
};

/// A server with the Delta REST API states whether a managed Delta table is
/// catalog-managed when the table is resolved, with one request to load the table.
#[tokio::test]
async fn test_lakehouse_table_states_whether_delta_table_is_catalog_managed() {
    use DeltaCatalogManaged::{No, Undetermined, Yes};

    let managed = |commits: Option<Vec<i64>>, latest: Option<i64>| {
        ResponseTemplate::new(200).set_body_json(delta_load_table_json(
            DELTA_TABLE_ID,
            commits,
            latest,
        ))
    };
    // A table without the feature is not catalog-managed, whatever else the response has.
    let mut other = delta_load_table_json("another-table-id", Some(vec![1]), Some(1));
    other["metadata"]["properties"] = serde_json::json!({
        "delta.enableChangeDataFeed": "true",
        "delta.feature.catalogManaged": "enabled"
    });
    let mut feature_in_any_case = delta_load_table_json(DELTA_TABLE_ID, None, Some(0));
    feature_in_any_case["metadata"]["properties"] =
        serde_json::json!({"Delta.Feature.CatalogManaged": "Supported"});
    let no_legacy_properties = serde_json::json!({});
    let legacy_feature = serde_json::json!({"Delta.Feature.CatalogManaged": "SUPPORTED"});
    let unsupported_format = || {
        ResponseTemplate::new(400)
            .set_body_json(delta_api_error_json("UnsupportedTableFormatException", 400))
    };

    // The properties of the table of the legacy API, the answer of the Delta REST API
    // for the table, and the expected state.
    let cases = [
        // The response has all the ratified commits of the table, in any order.
        (
            &no_legacy_properties,
            managed(Some(vec![5, 2, 4]), Some(5)),
            delta_catalog_state(Yes, Some(ratified_commits(5, &[2, 4, 5])), false),
        ),
        // The latest version is the one of the latest commit when it is not stated, and
        // a table with neither is a table without a version.
        (
            &no_legacy_properties,
            managed(Some(vec![7, 6]), None),
            delta_catalog_state(Yes, Some(ratified_commits(7, &[6, 7])), false),
        ),
        (
            &no_legacy_properties,
            managed(Some(vec![]), Some(9)),
            delta_catalog_state(Yes, Some(ratified_commits(9, &[])), false),
        ),
        (
            &no_legacy_properties,
            managed(None, None),
            delta_catalog_state(Yes, Some(ratified_commits(-1, &[])), false),
        ),
        (
            &no_legacy_properties,
            ResponseTemplate::new(200).set_body_json(feature_in_any_case),
            delta_catalog_state(Yes, Some(ratified_commits(0, &[])), false),
        ),
        // The answer of the Delta REST API decides, and not the legacy properties.
        (
            &legacy_feature,
            ResponseTemplate::new(200).set_body_json(other.clone()),
            delta_catalog_state(No, None, false),
        ),
        (
            &no_legacy_properties,
            ResponseTemplate::new(200).set_body_json(other),
            delta_catalog_state(No, None, false),
        ),
        // The server explicitly reports that the table format is not served by the Delta
        // REST API (`UnsupportedTableFormatException`), so the legacy properties decide.
        (
            &no_legacy_properties,
            unsupported_format(),
            delta_catalog_state(Undetermined, None, false),
        ),
        (
            &legacy_feature,
            unsupported_format(),
            delta_catalog_state(Yes, None, false),
        ),
    ];
    for (index, (properties, table, expected)) in cases.into_iter().enumerate() {
        let server = MockServer::start().await;
        mount_delta_config_ok(&server).await;
        mount_legacy_table(
            &server,
            "MANAGED",
            "DELTA",
            Some(DELTA_TABLE_ID),
            properties.clone(),
        )
        .await;
        mount_load_table(&server, table).await;
        let provider = mock_provider(&server, "main");
        let state = resolve_delta_catalog_state(&provider).await.unwrap();
        assert_eq!(state, Some(expected), "case {index}");
        // The table is loaded once for the answer and the commits.
        assert_eq!(
            received_targets(&server).await,
            vec![LEGACY_TABLE_TARGET, DELTA_CONFIG_TARGET, DELTA_TABLE_TARGET],
            "case {index}"
        );
    }
}

/// A resolution for a statement costs the table of the legacy API and the table of the
/// Delta REST API, once the provider knows which API the catalog has.
#[tokio::test]
async fn test_lakehouse_table_of_known_delta_api_costs_two_requests() {
    let server = MockServer::start().await;
    mount_delta_config_ok(&server).await;
    mount_legacy_delta_table(&server).await;
    let table = delta_load_table_json(DELTA_TABLE_ID, Some(vec![2, 1]), Some(2));
    mount_load_table(&server, ResponseTemplate::new(200).set_body_json(table)).await;
    let provider = mock_provider(&server, "main");
    let expected = Some(delta_catalog_state(
        DeltaCatalogManaged::Yes,
        Some(ratified_commits(2, &[1, 2])),
        false,
    ));
    assert_eq!(
        resolve_delta_catalog_state(&provider).await.unwrap(),
        expected
    );
    server.reset().await;
    // The configuration of the catalog is not mounted any more.
    mount_legacy_delta_table(&server).await;
    let table = delta_load_table_json(DELTA_TABLE_ID, Some(vec![3, 2, 1]), Some(3));
    mount_load_table(&server, ResponseTemplate::new(200).set_body_json(table)).await;
    for operation in [LakehouseOperation::Read, LakehouseOperation::Write] {
        let database = Namespace::try_from(vec!["default"]).unwrap();
        let (_, resolved) = provider
            .get_lakehouse_table(&database, "events", lakehouse_table_request(operation))
            .await
            .unwrap();
        // The state is the one of the table now, and not one that is remembered.
        assert_eq!(
            resolved.execution.delta,
            Some(delta_catalog_state(
                DeltaCatalogManaged::Yes,
                Some(ratified_commits(3, &[1, 2, 3])),
                false,
            ))
        );
        assert_eq!(
            received_targets(&server).await,
            vec![LEGACY_TABLE_TARGET, DELTA_TABLE_TARGET],
            "{operation:?}"
        );
        server.reset().await;
        mount_legacy_delta_table(&server).await;
        let table = delta_load_table_json(DELTA_TABLE_ID, Some(vec![3, 2, 1]), Some(3));
        mount_load_table(&server, ResponseTemplate::new(200).set_body_json(table)).await;
    }
}

/// A failure to load the table is an error of the resolution, unless the server does not
/// serve the table with the Delta REST API, since the table may be catalog-managed.
#[tokio::test]
async fn test_lakehouse_table_fails_when_the_delta_table_is_not_loaded() {
    // The answer of the Delta REST API for the table, and the number of requests for it.
    let resent = 1 + MAX_LOAD_TABLE_RESENDS as usize;
    let failed = |status| ResponseTemplate::new(status).set_body_string("table answer");
    let mismatch = delta_load_table_json(
        "00000000-0000-0000-0000-000000000000",
        Some(vec![1]),
        Some(1),
    );
    for (case, table, requests) in [
        ("401", failed(401), 1),
        ("403", failed(403), 1),
        ("409", failed(409), 1),
        ("429", failed(429).insert_header("Retry-After", "0"), resent),
        ("500", failed(500), resent),
        ("503", failed(503), resent),
        // The response is not one of the Delta REST API.
        (
            "undecodable",
            ResponseTemplate::new(200).set_body_json(serde_json::json!({"commits": []})),
            1,
        ),
        // The loaded table is not the table that the catalog resolved.
        (
            "another table",
            ResponseTemplate::new(200).set_body_json(mismatch),
            1,
        ),
    ] {
        let server = MockServer::start().await;
        mount_delta_config_ok(&server).await;
        // The legacy properties do not decide when the table is not loaded.
        let properties = serde_json::json!({"delta.feature.catalogManaged": "supported"});
        mount_legacy_table(
            &server,
            "MANAGED",
            "DELTA",
            Some(DELTA_TABLE_ID),
            properties,
        )
        .await;
        mount_load_table(&server, table).await;
        let provider = mock_provider(&server, "main");
        let error = resolve_delta_catalog_state(&provider).await.unwrap_err();
        let message = error.to_string();
        let expected = match case {
            "401" => {
                matches!(error, CatalogError::Unauthorized(_)) && message.contains("table answer")
            }
            "403" => {
                matches!(error, CatalogError::Forbidden(_)) && message.contains("table answer")
            }
            "another table" => {
                matches!(error, CatalogError::InvalidArgument(_))
                    && message.contains("table id mismatch for `events`")
            }
            "undecodable" => {
                matches!(error, CatalogError::External(_))
                    && message.contains("missing field `metadata`")
            }
            _ => matches!(error, CatalogError::External(_)) && message.contains("table answer"),
        };
        assert!(expected, "{case}: {error:?}");
        if case != "another table" {
            assert!(
                message
                    .contains("Failed to load Delta table main.default.events from Unity Catalog"),
                "{case}: {message}"
            );
        }
        let mut targets = vec![LEGACY_TABLE_TARGET, DELTA_CONFIG_TARGET];
        targets.extend(std::iter::repeat_n(DELTA_TABLE_TARGET, requests));
        assert_eq!(received_targets(&server).await, targets, "{case}");

        // The failure does not change the API of the catalog, and nothing of the failed
        // resolution is remembered: the next resolution loads the table.
        assert_eq!(
            cached_delta_commit_api(&provider, "main"),
            Some(DeltaCommitApi::V1),
            "{case}"
        );
        server.reset().await;
        mount_legacy_delta_table(&server).await;
        let table = delta_load_table_json(DELTA_TABLE_ID, Some(vec![1]), Some(1));
        mount_load_table(&server, ResponseTemplate::new(200).set_body_json(table)).await;
        assert_eq!(
            resolve_delta_catalog_state(&provider).await.unwrap(),
            Some(delta_catalog_state(
                DeltaCatalogManaged::Yes,
                Some(ratified_commits(1, &[1])),
                false,
            )),
            "{case}"
        );
        assert_eq!(
            received_targets(&server).await,
            vec![LEGACY_TABLE_TARGET, DELTA_TABLE_TARGET],
            "{case}"
        );
    }

    // A server that fails to tell which API the catalog has may serve the table with
    // the Delta REST API, so the resolution fails and the table is not loaded.
    for status in [500, 503] {
        let server = MockServer::start().await;
        mount_delta_config(&server, ResponseTemplate::new(status)).await;
        mount_legacy_delta_table(&server).await;
        let provider = mock_provider(&server, "main");
        let error = resolve_delta_catalog_state(&provider).await.unwrap_err();
        assert!(
            matches!(&error, CatalogError::External(message) if message.contains("Delta API configuration")),
            "status {status}: {error:?}"
        );
        let mut targets = vec![LEGACY_TABLE_TARGET];
        targets.extend(std::iter::repeat_n(DELTA_CONFIG_TARGET, resent));
        assert_eq!(received_targets(&server).await, targets, "status {status}");
        assert_eq!(cached_delta_commit_api(&provider, "main"), None);
    }

    // A request without a response is an error as well, whether or not the API of the
    // catalog is known.
    let server = MockServer::start().await;
    mount_legacy_delta_table(&server).await;
    let database = Namespace::try_from(vec!["default"]).unwrap();
    let status = mock_provider(&server, "main")
        .get_table(&database, "events")
        .await
        .unwrap();
    let options = UnityCatalogOptions {
        uri: "http://127.0.0.1:1".to_string(),
        ..empty_options("main")
    };
    let provider = UnityCatalogProvider::new("test".to_string(), options).unwrap();
    for api in [None, Some(DeltaCommitApi::V1)] {
        if let Some(api) = api {
            set_delta_commit_api(&provider, "main", api);
        }
        let request = lakehouse_table_request(LakehouseOperation::Read);
        let error = provider
            .resolve_lakehouse_table(&database, "events", &status, request)
            .await
            .unwrap_err();
        assert!(
            matches!(error, CatalogError::External(_)),
            "{api:?}: {error:?}"
        );
    }
}

/// A server without the Delta REST API cannot tell whether a table is catalog-managed,
/// and it registers a table before the Delta log of the table is written.
#[tokio::test]
async fn test_lakehouse_table_of_legacy_server_is_decided_by_the_legacy_properties() {
    use DeltaCatalogManaged::{Undetermined, Yes};

    for (properties, catalog_managed) in [
        (serde_json::json!({}), Undetermined),
        (
            serde_json::json!({"delta.feature.catalogManaged": "disabled"}),
            Undetermined,
        ),
        (
            serde_json::json!({"delta.feature.catalogManaged": "supported"}),
            Yes,
        ),
        (
            serde_json::json!({"DELTA.FEATURE.CATALOGMANAGED": "Supported"}),
            Yes,
        ),
    ] {
        let server = MockServer::start().await;
        mount_delta_config(&server, ResponseTemplate::new(404)).await;
        mount_refusing_legacy_commits(&server).await;
        let case = properties.to_string();
        mount_legacy_table(
            &server,
            "MANAGED",
            "DELTA",
            Some(DELTA_TABLE_ID),
            properties,
        )
        .await;
        let provider = mock_provider(&server, "main");
        let expected = Some(delta_catalog_state(catalog_managed, None, true));
        for _ in 0..2 {
            let state = resolve_delta_catalog_state(&provider).await.unwrap();
            assert_eq!(state, expected, "{case}");
        }
        // The table of the Delta REST API is requested once, to learn that the server
        // does not have the API. The legacy commits are not requested.
        assert_eq!(
            received_targets(&server).await,
            vec![
                LEGACY_TABLE_TARGET,
                DELTA_CONFIG_TARGET,
                DELTA_TABLE_TARGET,
                LEGACY_TABLE_TARGET,
            ],
            "{case}"
        );
    }
}

/// Only a managed Delta table with a Unity Catalog table ID may be catalog-managed. Any
/// other table is resolved with the table of the legacy API alone.
#[tokio::test]
async fn test_lakehouse_table_of_other_tables_sends_no_delta_request() {
    for (table_type, format, table_id) in [
        ("EXTERNAL", "DELTA", Some(DELTA_TABLE_ID)),
        ("EXTERNAL_SHALLOW_CLONE", "DELTA", Some(DELTA_TABLE_ID)),
        ("MANAGED", "PARQUET", Some(DELTA_TABLE_ID)),
        ("MANAGED", "ICEBERG", Some(DELTA_TABLE_ID)),
        ("EXTERNAL", "CSV", Some(DELTA_TABLE_ID)),
        ("MANAGED", "DELTA", None),
    ] {
        let server = MockServer::start().await;
        mount_delta_config_ok(&server).await;
        // The properties do not make such a table catalog-managed.
        let properties = serde_json::json!({"delta.feature.catalogManaged": "supported"});
        mount_legacy_table(&server, table_type, format, table_id, properties).await;
        let table = delta_load_table_json(DELTA_TABLE_ID, Some(vec![1]), Some(1));
        mount_load_table(&server, ResponseTemplate::new(200).set_body_json(table)).await;
        let provider = mock_provider(&server, "main");
        let database = Namespace::try_from(vec!["default"]).unwrap();
        for operation in [LakehouseOperation::Read, LakehouseOperation::Write] {
            let (_, resolved) = provider
                .get_lakehouse_table(&database, "events", lakehouse_table_request(operation))
                .await
                .unwrap();
            let case = format!("{table_type} {format} {table_id:?} {operation:?}");
            assert_eq!(resolved.execution.delta, None, "{case}");
            assert_ne!(
                resolved.execution.commit,
                CommitAuthority::DeltaRatifiedCommit,
                "{case}"
            );
        }
        assert_eq!(
            received_targets(&server).await,
            vec![LEGACY_TABLE_TARGET, LEGACY_TABLE_TARGET],
            "{table_type} {format} {table_id:?}"
        );
    }
}

#[tokio::test]
async fn test_delta_table_load_retries_transient_failures() {
    async fn table_requests(server: &MockServer) -> usize {
        let target = format!("GET {DELTA_TABLE_PATH}");
        received_targets(server)
            .await
            .into_iter()
            .filter(|t| *t == target)
            .count()
    }
    async fn load(server: &MockServer) -> CatalogResult<Option<DeltaCatalogState>> {
        resolve_delta_catalog_state(&mock_provider(server, "main")).await
    }
    async fn server_with_failures(failure: ResponseTemplate, failures: u64) -> MockServer {
        let server = MockServer::start().await;
        mount_delta_config_ok(&server).await;
        mount_legacy_delta_table(&server).await;
        Mock::given(method("GET"))
            .and(path(DELTA_TABLE_PATH))
            .respond_with(failure)
            .up_to_n_times(failures)
            .mount(&server)
            .await;
        mount_load_table(
            &server,
            ResponseTemplate::new(200).set_body_json(delta_load_table_json(
                DELTA_TABLE_ID,
                Some(vec![2, 1]),
                Some(2),
            )),
        )
        .await;
        server
    }

    // Transient failures are retried, and the table is then loaded.
    for failure in [
        ResponseTemplate::new(503).set_body_string("unavailable"),
        ResponseTemplate::new(429).insert_header("Retry-After", "0"),
    ] {
        let server = server_with_failures(failure, 2).await;
        let state = load(&server).await.unwrap();
        assert_eq!(
            state,
            Some(delta_catalog_state(
                DeltaCatalogManaged::Yes,
                Some(ratified_commits(2, &[1, 2])),
                false,
            ))
        );
        assert_eq!(table_requests(&server).await, 3);
    }

    // Failures that a retry does not change are not retried.
    for status in [400, 401, 403, 404] {
        let server =
            server_with_failures(ResponseTemplate::new(status).set_body_string("failed"), 1).await;
        let _ = load(&server).await;
        assert_eq!(table_requests(&server).await, 1, "status {status}");
    }

    // A failure that persists is an error after a bounded number of requests, when the
    // table is resolved and when its commits are requested.
    let server = server_with_failures(
        ResponseTemplate::new(503).set_body_string("unavailable"),
        10,
    )
    .await;
    let error = load(&server).await.unwrap_err();
    assert!(
        matches!(&error, CatalogError::External(message)
            if message.contains("Failed to load Delta table") && message.contains("unavailable")),
        "{error:?}"
    );
    assert_eq!(
        table_requests(&server).await,
        1 + MAX_LOAD_TABLE_RESENDS as usize
    );
    let server = server_with_failures(
        ResponseTemplate::new(503).set_body_string("unavailable"),
        10,
    )
    .await;
    let provider = mock_provider(&server, "main");
    let database = Namespace::try_from(vec!["default"]).unwrap();
    let error = provider
        .get_delta_ratified_commits(&database, "events", delta_ratified_commit_request(1, None))
        .await
        .unwrap_err();
    assert!(
        matches!(&error, CatalogError::External(message)
            if message.contains("Failed to get Delta commits") && message.contains("unavailable")),
        "{error:?}"
    );
    assert_eq!(
        table_requests(&server).await,
        1 + MAX_LOAD_TABLE_RESENDS as usize
    );
}

#[tokio::test]
async fn test_delta_table_load_retries_a_timeout_once() {
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .respond_with(ResponseTemplate::new(200).set_delay(Duration::from_secs(30)))
        .mount(&server)
        .await;
    let client = reqwest::Client::builder()
        .timeout(Duration::from_millis(50))
        .build()
        .unwrap();
    let requests = AtomicUsize::new(0);
    let load = |url: String| {
        let client = &client;
        let requests = &requests;
        move || {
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
    let error = get_with_resends(load(server.uri())).await.unwrap_err();
    assert!(
        matches!(&error, delta_gen::ApiError::Request(e) if e.is_timeout()),
        "{error:?}"
    );
    assert_eq!(
        requests.swap(0, Ordering::SeqCst),
        1 + MAX_LOAD_TABLE_TIMEOUT_RESENDS as usize
    );

    // A connection failure is retried as many times as the other transient failures.
    let error = get_with_resends(load("http://127.0.0.1:1".to_string()))
        .await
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

/// Starts a server that answers each request with the headers of a successful response
/// and a part of the body, and then stalls or closes the connection.
/// Returns the address of the server and the number of requests.
async fn partial_body_server(stall: bool) -> (String, Arc<AtomicUsize>) {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let uri = format!("http://{}", listener.local_addr().unwrap());
    let requests = Arc::new(AtomicUsize::new(0));
    let counter = Arc::clone(&requests);
    tokio::spawn(async move {
        loop {
            let Ok((mut stream, _)) = listener.accept().await else {
                return;
            };
            let counter = Arc::clone(&counter);
            tokio::spawn(async move {
                let mut buffer = [0u8; 4096];
                let mut request = Vec::new();
                while !request.windows(4).any(|x| x == b"\r\n\r\n") {
                    match stream.read(&mut buffer).await {
                        Ok(n) if n > 0 => request.extend_from_slice(&buffer[..n]),
                        _ => return,
                    }
                }
                counter.fetch_add(1, Ordering::SeqCst);
                let response = "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\n\
                                content-length: 1000\r\n\r\n{\"metadata\":";
                let _ = stream.write_all(response.as_bytes()).await;
                let _ = stream.flush().await;
                if stall {
                    tokio::time::sleep(Duration::from_secs(30)).await;
                }
            });
        }
    });
    (uri, requests)
}

#[tokio::test]
async fn test_delta_table_load_retries_a_response_body_that_is_not_read() {
    let load = |uri: String| {
        let http_client = reqwest::Client::builder()
            .timeout(Duration::from_millis(200))
            .build()
            .unwrap();
        let client = delta_gen::ApiClient::new(uri, http_client, Default::default());
        async move {
            get_with_resends(|| {
                client.load_table("c".to_string(), "s".to_string(), "t".to_string())
            })
            .await
            .unwrap_err()
        }
    };

    // The request times out while the body of a successful response is read.
    // It is a request timeout, which is retried once, and not a response with the
    // status 200 that is not understood.
    let (uri, requests) = partial_body_server(true).await;
    let error = load(uri).await;
    assert!(
        matches!(&error, delta_gen::ApiError::Request(e) if e.is_timeout()),
        "{error:?}"
    );
    assert_eq!(error.status(), None);
    assert_eq!(
        requests.load(Ordering::SeqCst),
        1 + MAX_LOAD_TABLE_TIMEOUT_RESENDS as usize
    );

    // The connection is closed before the end of the body.
    let (uri, requests) = partial_body_server(false).await;
    let error = load(uri).await;
    assert!(
        matches!(&error, delta_gen::ApiError::Request(e) if !e.is_timeout()),
        "{error:?}"
    );
    assert_eq!(
        requests.load(Ordering::SeqCst),
        1 + MAX_LOAD_TABLE_RESENDS as usize
    );
}

/// Mounts the legacy commit endpoints, which refuse every request as the endpoints of
/// a server that serves catalog-managed tables with the Delta REST API only.
async fn mount_refusing_legacy_commits(server: &MockServer) {
    Mock::given(path("/delta/preview/commits"))
        .respond_with(ResponseTemplate::new(401).set_body_string("legacy refused"))
        .mount(server)
        .await;
}

async fn config_requests(server: &MockServer) -> usize {
    received_targets(server)
        .await
        .iter()
        .filter(|target| target.starts_with("GET /delta/v1/config"))
        .count()
}

async fn legacy_commit_requests(server: &MockServer) -> usize {
    received_targets(server)
        .await
        .iter()
        .filter(|target| target.contains("/delta/preview/commits"))
        .count()
}

/// A server that has the Delta REST API without its configuration endpoint, or that
/// refuses the endpoint, serves the table with the Delta REST API.
#[tokio::test]
async fn test_delta_api_is_used_when_the_server_refuses_its_configuration_only() {
    for status in [404, 400, 401, 403, 405, 501] {
        let server = MockServer::start().await;
        mount_delta_config(
            &server,
            ResponseTemplate::new(status).set_body_string("no configuration"),
        )
        .await;
        mount_legacy_delta_table(&server).await;
        mount_refusing_legacy_commits(&server).await;
        mount_load_table(
            &server,
            ResponseTemplate::new(200).set_body_json(delta_load_table_json(
                DELTA_TABLE_ID,
                Some(vec![3, 2]),
                Some(3),
            )),
        )
        .await;

        let provider = mock_provider(&server, "main");
        let database = Namespace::try_from(vec!["default"]).unwrap();
        for _ in 0..2 {
            let response = provider
                .get_delta_ratified_commits(
                    &database,
                    "events",
                    delta_ratified_commit_request(2, None),
                )
                .await
                .unwrap();
            assert_eq!(response.latest_table_version, 3, "status {status}");
        }
        // The answer is remembered, and the legacy API is never requested.
        assert_eq!(config_requests(&server).await, 1, "status {status}");
        assert_eq!(legacy_commit_requests(&server).await, 0, "status {status}");
    }
}

/// An error of the Delta REST API for the table shows that the server has the API, so
/// the error is reported and the legacy API is not requested.
#[tokio::test]
async fn test_delta_api_error_for_the_table_is_not_hidden_by_the_legacy_api() {
    for (status, error_type) in [
        (404, "NoSuchTableException"),
        (401, "UnauthenticatedException"),
        (403, "PermissionDeniedException"),
    ] {
        let server = MockServer::start().await;
        mount_delta_config(&server, ResponseTemplate::new(404)).await;
        mount_legacy_delta_table(&server).await;
        mount_refusing_legacy_commits(&server).await;
        mount_load_table(
            &server,
            ResponseTemplate::new(status).set_body_json(delta_api_error_json(error_type, status)),
        )
        .await;

        let provider = mock_provider(&server, "main");
        let database = Namespace::try_from(vec!["default"]).unwrap();
        for _ in 0..2 {
            let error = provider
                .get_delta_ratified_commits(
                    &database,
                    "events",
                    delta_ratified_commit_request(2, None),
                )
                .await
                .unwrap_err();
            assert!(
                match (status, &error) {
                    (404, CatalogError::NotFound(CatalogObject::Table, _)) => true,
                    (401, CatalogError::Unauthorized(message))
                    | (403, CatalogError::Forbidden(message)) => message.contains(error_type),
                    _ => false,
                },
                "status {status}: {error:?}"
            );
            assert!(!error.to_string().contains("legacy refused"), "{error}");
        }
        assert_eq!(config_requests(&server).await, 1, "status {status}");
        assert_eq!(legacy_commit_requests(&server).await, 0, "status {status}");
    }
}

/// When the server does not tell which API the catalog has, the request fails with the
/// answers of the server. The legacy API is not used, and nothing is remembered.
#[tokio::test]
async fn test_delta_api_that_is_not_known_is_an_error_and_is_asked_again() {
    // The status of the configuration request, the status of loading the table when
    // the table is loaded, and whether the request is sent again as a transient failure.
    for (config_status, table_status, resent) in [
        (401, Some(401), false),
        (403, Some(403), false),
        (404, Some(401), false),
        (404, Some(403), false),
        (404, Some(429), false),
        (404, Some(500), false),
        (401, Some(404), false),
        (403, Some(501), false),
        (429, None, true),
        (500, None, true),
        (503, None, true),
    ] {
        let server = MockServer::start().await;
        mount_delta_config(
            &server,
            ResponseTemplate::new(config_status).set_body_string("configuration answer"),
        )
        .await;
        mount_legacy_delta_table(&server).await;
        mount_refusing_legacy_commits(&server).await;
        mount_load_table(
            &server,
            ResponseTemplate::new(table_status.unwrap_or(200)).set_body_string("table answer"),
        )
        .await;

        let provider = mock_provider(&server, "main");
        let database = Namespace::try_from(vec!["default"]).unwrap();
        let error = provider
            .get_delta_ratified_commits(&database, "events", delta_ratified_commit_request(2, None))
            .await
            .unwrap_err();
        let case = format!("{config_status} {table_status:?}: {error:?}");
        let message = error.to_string();
        assert!(message.contains("configuration answer"), "{case}");
        assert_eq!(
            message.contains("table answer"),
            table_status.is_some(),
            "{case}"
        );
        assert!(!message.contains("legacy refused"), "{case}");
        // The error is of the answer for the table, unless the server does not have
        // the endpoint.
        let status = match table_status {
            Some(404 | 501) | None => config_status,
            Some(status) => status,
        };
        assert!(
            match status {
                401 => matches!(error, CatalogError::Unauthorized(_)),
                403 => matches!(error, CatalogError::Forbidden(_)),
                _ => matches!(error, CatalogError::External(_)),
            },
            "{case}"
        );
        let commit = provider
            .commit_delta_table(
                &database,
                "events",
                delta_commit_request(legacy_delta_commit(3)),
            )
            .await;
        assert!(commit.is_err(), "{case}");
        let requests = if resent {
            1 + MAX_LOAD_TABLE_RESENDS as usize
        } else {
            1
        };
        assert_eq!(config_requests(&server).await, 2 * requests, "{case}");
        assert_eq!(legacy_commit_requests(&server).await, 0, "{case}");

        // The API is asked again, and the answer is used.
        server.reset().await;
        mount_delta_config_ok(&server).await;
        mount_load_table(
            &server,
            ResponseTemplate::new(200).set_body_json(delta_load_table_json(
                DELTA_TABLE_ID,
                Some(vec![]),
                Some(0),
            )),
        )
        .await;
        let response = provider
            .get_delta_ratified_commits(&database, "events", delta_ratified_commit_request(1, None))
            .await
            .unwrap();
        assert_eq!(response.latest_table_version, 0, "{case}");
    }
}

/// A server without the Delta REST API is asked once, and the legacy API is used from
/// then on. The error of the legacy API is reported as it is.
#[tokio::test]
async fn test_legacy_api_is_remembered_and_reports_its_own_error() {
    for status in [401, 403, 500] {
        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path("/delta/preview/commits"))
            .respond_with(ResponseTemplate::new(status).set_body_string("legacy answer"))
            .mount(&server)
            .await;

        let provider = mock_provider(&server, "main");
        let database = Namespace::try_from(vec!["default"]).unwrap();
        for _ in 0..2 {
            let error = provider
                .get_delta_ratified_commits(
                    &database,
                    "events",
                    delta_ratified_commit_request(2, None),
                )
                .await
                .unwrap_err();
            assert!(
                match status {
                    401 => matches!(error, CatalogError::Unauthorized(_)),
                    403 => matches!(error, CatalogError::Forbidden(_)),
                    _ => matches!(error, CatalogError::External(_)),
                },
                "status {status}: {error:?}"
            );
            assert!(error.to_string().contains("legacy answer"), "{error}");
        }
        let table = format!("GET {DELTA_TABLE_PATH}");
        let expected_commits = if status == 500 {
            2 * (1 + usize::try_from(MAX_LOAD_TABLE_RESENDS).unwrap())
        } else {
            2
        };
        let mut expected = vec![
            "GET /delta/v1/config?catalog=main&protocol-versions=1.0",
            table.as_str(),
        ];
        expected.extend(std::iter::repeat_n(
            "GET /delta/preview/commits",
            expected_commits,
        ));
        assert_eq!(received_targets(&server).await, expected, "status {status}");
    }
}

#[tokio::test]
async fn test_delta_api_is_used_for_any_successful_configuration_response() {
    for config in [
        ResponseTemplate::new(200).set_body_json(serde_json::json!({"endpoints": null})),
        ResponseTemplate::new(200).set_body_string("OK"),
        ResponseTemplate::new(204),
    ] {
        let server = MockServer::start().await;
        mount_delta_config(&server, config).await;
        mount_legacy_delta_table(&server).await;
        // The response has only the fields used for commit discovery, with values of
        // other fields that are not in the specification.
        mount_load_table(
            &server,
            ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "metadata": {
                    "table-uuid": DELTA_TABLE_ID.to_uppercase(),
                    "table-type": "MANAGED_SHALLOW_CLONE",
                    "columns": null
                },
                "commits": [
                    {"version": 4, "file-name": "00000000000000000004.uuid.json"},
                    {"version": 3, "file-name": "00000000000000000003.uuid.json"}
                ]
            })),
        )
        .await;

        let provider = mock_provider(&server, "main");
        let database = Namespace::try_from(vec!["default"]).unwrap();
        let response = provider
            .get_delta_ratified_commits(&database, "events", delta_ratified_commit_request(1, None))
            .await
            .unwrap();
        // The latest table version defaults to the version of the latest commit.
        assert_eq!(response.latest_table_version, 4);
        assert_eq!(
            response
                .commits
                .iter()
                .map(|commit| (commit.version, commit.file_name.as_str()))
                .collect::<Vec<_>>(),
            vec![
                (3, "00000000000000000003.uuid.json"),
                (4, "00000000000000000004.uuid.json")
            ]
        );
    }
}

/// On a confirmed Delta REST API (`V1`) server, `400` (such as a rejected `User-Agent`),
/// `404` (concurrently dropped table), and `501` are surfaced rather than silently swallowed.
#[tokio::test]
async fn test_get_delta_catalog_state_surfaces_400_404_501_on_confirmed_v1_server() {
    #[derive(Clone, Copy)]
    enum ExpectedError {
        RejectedUserAgent,
        NotFound,
        NotSupported,
    }
    let cases = [
        (
            "rejected user-agent 400",
            ExpectedError::RejectedUserAgent,
            ResponseTemplate::new(400).set_body_json(serde_json::json!({"error": {
                "message": "The UC Delta API requires clients to identify the calling application \
                            in the User-Agent header. The provided User-Agent 'Sail/0.7.3' is \
                            insufficient.",
                "type": "BadRequestException",
                "code": 400
            }})),
        ),
        (
            "dropped table 404",
            ExpectedError::NotFound,
            ResponseTemplate::new(404)
                .set_body_json(delta_api_error_json("NoSuchTableException", 404)),
        ),
        (
            "not implemented 501",
            ExpectedError::NotSupported,
            ResponseTemplate::new(501).set_body_string("not implemented"),
        ),
    ];
    for (label, expected, response) in cases {
        let server = MockServer::start().await;
        mount_delta_config_ok(&server).await;
        mount_legacy_delta_table(&server).await;
        mount_load_table(&server, response).await;
        let provider = mock_provider(&server, "main");
        let error = resolve_delta_catalog_state(&provider).await.unwrap_err();
        match expected {
            ExpectedError::RejectedUserAgent => {
                assert!(
                    matches!(&error, CatalogError::InvalidArgument(msg) if msg.contains("user_agent")),
                    "{label}: {error:?}"
                );
            }
            ExpectedError::NotFound => {
                assert!(
                    matches!(&error, CatalogError::NotFound(CatalogObject::Table, _)),
                    "{label}: {error:?}"
                );
            }
            ExpectedError::NotSupported => {
                assert!(
                    matches!(&error, CatalogError::NotSupported(_)),
                    "{label}: {error:?}"
                );
            }
        }
    }
}

/// Concurrent first requests to the same catalog coalesce onto a single `/delta/v1/config`
/// request via per-catalog `OnceCell` single-flight initialization.
#[tokio::test]
async fn test_delta_commit_api_single_flight_coalesces_concurrent_config_requests() {
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/delta/v1/config"))
        .respond_with(
            ResponseTemplate::new(200)
                .set_delay(Duration::from_millis(50))
                .set_body_json(serde_json::json!({
                    "protocol-version": "1.0",
                    "endpoints": []
                })),
        )
        .mount(&server)
        .await;
    mount_legacy_delta_table(&server).await;
    mount_load_table(
        &server,
        ResponseTemplate::new(200).set_body_json(delta_load_table_json(
            DELTA_TABLE_ID,
            Some(vec![1]),
            Some(1),
        )),
    )
    .await;

    let provider = Arc::new(mock_provider(&server, "main"));
    let mut handles = Vec::new();
    for _ in 0..8 {
        let provider = Arc::clone(&provider);
        handles.push(tokio::spawn(async move {
            resolve_delta_catalog_state(&provider).await.unwrap()
        }));
    }
    for handle in handles {
        let state = handle.await.unwrap();
        assert_eq!(
            state,
            Some(delta_catalog_state(
                DeltaCatalogManaged::Yes,
                Some(ratified_commits(1, &[1])),
                false,
            ))
        );
    }
    assert_eq!(config_requests(&server).await, 1);
}

/// When `/delta/v1/config` is refused and capability detection probes `load_table`,
/// the first call reuses that `load_table` response instead of sending a duplicate request.
#[tokio::test]
async fn test_delta_api_probe_reuses_load_table_response_on_first_call() {
    let server = MockServer::start().await;
    mount_delta_config(&server, ResponseTemplate::new(404)).await;
    mount_legacy_delta_table(&server).await;
    mount_load_table(
        &server,
        ResponseTemplate::new(200).set_body_json(delta_load_table_json(
            DELTA_TABLE_ID,
            Some(vec![2, 1]),
            Some(2),
        )),
    )
    .await;

    let provider = mock_provider(&server, "main");
    let state = resolve_delta_catalog_state(&provider).await.unwrap();
    assert_eq!(
        state,
        Some(delta_catalog_state(
            DeltaCatalogManaged::Yes,
            Some(ratified_commits(2, &[1, 2])),
            false,
        ))
    );
    // Exactly one GET /tables, one GET /delta/v1/config, and ONE GET /delta/v1/.../tables/events.
    assert_eq!(
        received_targets(&server).await,
        vec![LEGACY_TABLE_TARGET, DELTA_CONFIG_TARGET, DELTA_TABLE_TARGET]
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
fn test_jittered_backoff_and_retry_after_parsing() {
    // Jittered backoff stays within [0.75 * base, 1.0 * base] for each resend attempt.
    for (resends, nominal_ms) in [(0u32, 200u64), (1, 400), (2, 800)] {
        let min = Duration::from_millis(nominal_ms * 3 / 4);
        let max = Duration::from_millis(nominal_ms);
        for _ in 0..32 {
            let delay = jittered_backoff(resends);
            assert!(
                delay >= min && delay <= max,
                "resends={resends}: delay {delay:?} outside [{min:?}, {max:?}]"
            );
        }
    }
    // Delta-seconds Retry-After.
    assert_eq!(parse_retry_after("0"), Some(Duration::from_secs(0)));
    assert_eq!(parse_retry_after(" 5 "), Some(Duration::from_secs(5)));
    assert_eq!(parse_retry_after("invalid"), None);
    // Past HTTP-date clamps to zero; future HTTP-date produces positive duration.
    assert_eq!(
        parse_retry_after("Wed, 21 Oct 2015 07:28:00 GMT"),
        Some(Duration::ZERO)
    );
    let future = (chrono::Utc::now() + chrono::TimeDelta::seconds(3)).to_rfc2822();
    let parsed = parse_retry_after(&future).unwrap();
    assert!(parsed <= Duration::from_secs(4), "{parsed:?}");
}

/// A pre-header TCP drop (e.g. a server closing an idle keep-alive connection before
/// sending response headers) yields a `reqwest::Error::is_request()` error and is retried
/// by `get_with_resends`.
#[tokio::test]
async fn test_get_with_resends_retries_pre_header_tcp_drop() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let attempts = Arc::new(AtomicUsize::new(0));
    let server_attempts = Arc::clone(&attempts);
    let server_task = tokio::spawn(async move {
        let mut buf = [0u8; 4096];
        loop {
            let Ok((mut stream, _)) = listener.accept().await else {
                break;
            };
            let _ = stream.read(&mut buf).await;
            let n = server_attempts.fetch_add(1, Ordering::SeqCst);
            if n == 0 {
                // Close connection immediately before writing any response headers.
                drop(stream);
                continue;
            }
            let body = r#"{"protocol-version":"1.0","endpoints":[]}"#;
            let response = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                body.len(),
                body
            );
            let _ = stream.write_all(response.as_bytes()).await;
            let _ = stream.shutdown().await;
            break;
        }
    });

    let options = UnityCatalogOptions {
        uri: format!("http://{addr}"),
        ..empty_options("main")
    };
    let provider = UnityCatalogProvider::new("test".to_string(), options).unwrap();
    let client = provider.get_delta_client().await.unwrap();
    let result =
        get_with_resends(|| client.get_config("main".to_string(), "1.0".to_string())).await;
    assert!(result.is_ok(), "expected retry to succeed: {result:?}");
    assert_eq!(attempts.load(Ordering::SeqCst), 2);
    server_task.await.unwrap();
}

/// When `/delta/v1/config` is refused (`404`), the fallback `load_table` discovery probe
/// retries transient `503` responses (resolving to `V1` and reusing the probed table) while
/// still failing immediately with 0 retries on `404` (resolving to `Preview`).
#[tokio::test]
async fn test_fallback_load_table_probe_retries_transient_503_and_does_not_retry_404() {
    // 1. `/delta/v1/config` -> 404, fallback `load_table` -> 503 once then 200 -> V1.
    let server = MockServer::start().await;
    mount_delta_config(&server, ResponseTemplate::new(404)).await;
    mount_legacy_delta_table(&server).await;
    Mock::given(method("GET"))
        .and(path(DELTA_TABLE_PATH))
        .respond_with(ResponseTemplate::new(503).set_body_string("temporarily unavailable"))
        .up_to_n_times(1)
        .mount(&server)
        .await;
    mount_load_table(
        &server,
        ResponseTemplate::new(200).set_body_json(delta_load_table_json(
            DELTA_TABLE_ID,
            Some(vec![1]),
            Some(1),
        )),
    )
    .await;

    let provider = mock_provider(&server, "main");
    let state = resolve_delta_catalog_state(&provider).await.unwrap();
    assert_eq!(
        state,
        Some(delta_catalog_state(
            DeltaCatalogManaged::Yes,
            Some(ratified_commits(1, &[1])),
            false,
        ))
    );
    assert_eq!(
        cached_delta_commit_api(&provider, "main"),
        Some(DeltaCommitApi::V1)
    );
    assert_eq!(
        received_targets(&server).await,
        vec![
            LEGACY_TABLE_TARGET,
            DELTA_CONFIG_TARGET,
            DELTA_TABLE_TARGET,
            DELTA_TABLE_TARGET,
        ]
    );

    // 2. `/delta/v1/config` -> 404, fallback `load_table` -> 404 -> Preview with 0 retries.
    let legacy_server = MockServer::start().await;
    mount_delta_config(&legacy_server, ResponseTemplate::new(404)).await;
    mount_load_table(&legacy_server, ResponseTemplate::new(404)).await;
    mount_legacy_delta_table(&legacy_server).await;
    let legacy_provider = mock_provider(&legacy_server, "main");
    let state = resolve_delta_catalog_state(&legacy_provider).await.unwrap();
    assert_eq!(
        state,
        Some(delta_catalog_state(
            DeltaCatalogManaged::Undetermined,
            None,
            true,
        ))
    );
    assert_eq!(
        cached_delta_commit_api(&legacy_provider, "main"),
        Some(DeltaCommitApi::Preview)
    );
    assert_eq!(
        received_targets(&legacy_server).await,
        vec![LEGACY_TABLE_TARGET, DELTA_CONFIG_TARGET, DELTA_TABLE_TARGET]
    );
}
