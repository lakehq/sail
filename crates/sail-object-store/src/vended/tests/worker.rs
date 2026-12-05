// SPDX-License-Identifier: Apache-2.0

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

use datafusion::execution::object_store::ObjectStoreRegistry;
use object_store::ObjectStoreExt;
use object_store::path::Path;
use sail_common_datafusion::catalog::StorageAccess;
use url::Url;

use super::{age, counting_fetch, provider_stores, registry, s3_credentials, session_fetch};
use crate::vended::credentials::{FAILURE_BACKOFF, FETCH_TIMEOUT};
use crate::vended::{
    SessionStorageCredentialFetch, StorageCredentialsError, StorageCredentialsRequest,
    StorageRoute, StorageRoutes,
};

#[tokio::test]
async fn storage_credentials_are_only_given_to_the_workers_of_the_session() {
    let location = Url::parse("memory:///warehouse/items").unwrap();
    let (catalog, catalog_requests) = counting_fetch(None);
    let session = provider_stores();
    let session_registry = registry();
    session
        .install(
            &session_registry,
            &location,
            "table",
            s3_credentials("initial", None),
            catalog.clone(),
        )
        .unwrap();
    let routes = session.routes().unwrap();
    let request = StorageCredentialsRequest {
        token: Arc::from(routes.token.as_slice()),
        owner: "table".to_string(),
        location: location.to_string(),
        access: StorageAccess::Read,
    };
    let credentials = session.credentials(&request).await.unwrap();
    assert_eq!(credentials, s3_credentials("initial", None));

    // Another session has the same table, and its workers have another token.
    let other = provider_stores();
    other
        .install(
            &registry(),
            &location,
            "table",
            s3_credentials("other", None),
            catalog,
        )
        .unwrap();
    assert_ne!(other.routes().unwrap().token, routes.token);
    assert_eq!(
        other.credentials(&request).await,
        Err(StorageCredentialsError::Denied)
    );
    for token in [vec![], vec![0; 32], routes.token[..31].to_vec()] {
        let request = StorageCredentialsRequest {
            token: Arc::from(token),
            ..request.clone()
        };
        assert_eq!(
            session.credentials(&request).await,
            Err(StorageCredentialsError::Denied)
        );
    }

    // The credentials are for the table at its location.
    for (owner, location) in [
        ("other", location.as_str()),
        ("table", "memory:///warehouse/other"),
    ] {
        let request = StorageCredentialsRequest {
            owner: owner.to_string(),
            location: location.to_string(),
            ..request.clone()
        };
        assert!(matches!(
            session.credentials(&request).await,
            Err(StorageCredentialsError::Unavailable(_))
        ));
    }

    // The credentials are not given after the table is dropped.
    session.remove("table");
    let error = session.credentials(&request).await.unwrap_err();
    assert!(matches!(error, StorageCredentialsError::Unavailable(_)));
    let message = format!("{error:?}");
    for secret in ["initial", "secret-value", "token-value"] {
        assert!(!message.contains(secret), "{message}");
    }
    assert_eq!(session.routes().unwrap().version, 2);
    assert!(session.routes().unwrap().routes.is_empty());
    assert!(catalog_requests.lock().unwrap().is_empty());
}

#[tokio::test]
async fn apply_routes_rejects_empty_token_and_is_atomic_on_partial_failure() {
    let items = Url::parse("memory:///warehouse/items").unwrap();
    let new_valid = Url::parse("memory:///warehouse/new_valid").unwrap();
    let (catalog, _) = counting_fetch(None);
    let session = provider_stores();
    let session_registry = registry();
    session
        .install(
            &session_registry,
            &items,
            "table",
            s3_credentials("k", None),
            catalog,
        )
        .unwrap();
    let first = session.routes().unwrap();
    let fetch = session_fetch(&session);

    let worker = provider_stores();
    let worker_registry = registry();

    // Empty token is rejected on an unbound worker and leaves token/version unset.
    let empty_token = StorageRoutes {
        version: 1,
        token: Vec::new(),
        routes: first.routes.clone(),
    };
    assert!(
        worker
            .apply_routes(&worker_registry, &empty_token, &fetch)
            .is_err()
    );
    assert!(worker.session().token.is_none());
    assert_eq!(worker.routes_version(), 0);

    // A partial failure on an unbound worker leaves token/version unset.
    let initial_partial = StorageRoutes {
        version: 1,
        token: first.token.clone(),
        routes: vec![
            StorageRoute {
                location: new_valid.to_string(),
                owner: "ok".to_string(),
                version: 1,
                not_issued: None,
                write_not_issued: None,
            },
            StorageRoute {
                location: "unsupported-scheme://bucket/path".to_string(),
                owner: "bad".to_string(),
                version: 1,
                not_issued: None,
                write_not_issued: None,
            },
        ],
    };
    assert!(
        worker
            .apply_routes(&worker_registry, &initial_partial, &fetch)
            .is_err()
    );
    assert!(worker.session().token.is_none());
    assert_eq!(worker.routes_version(), 0);
    assert!(!worker.contains(&new_valid, "ok"));

    // Bind the worker to v1.
    worker
        .apply_routes(&worker_registry, &first, &fetch)
        .unwrap();
    assert!(worker.contains(&items, "table"));
    assert_eq!(worker.routes_version(), 1);

    // Apply v2 that removes `items`, adds valid `new_valid`, and fails on route #2
    // during `get_store` resolution: v1 must remain 100% intact and `new_valid` must not appear.
    let partial_v2 = StorageRoutes {
        version: 2,
        token: first.token.clone(),
        routes: vec![
            StorageRoute {
                location: new_valid.to_string(),
                owner: "new_owner".to_string(),
                version: 2,
                not_issued: None,
                write_not_issued: None,
            },
            StorageRoute {
                location: "unsupported-scheme://bucket/path".to_string(),
                owner: "bad_owner".to_string(),
                version: 2,
                not_issued: None,
                write_not_issued: None,
            },
        ],
    };
    assert!(
        worker
            .apply_routes(&worker_registry, &partial_v2, &fetch)
            .is_err()
    );
    assert!(worker.contains(&items, "table"));
    assert!(!worker.contains(&new_valid, "new_owner"));
    assert_eq!(worker.routes_version(), 1);
    assert_eq!(worker.session().routes.len(), 1);
}

/// The driver does not answer the request of a worker for storage credentials.
#[tokio::test(start_paused = true)]
async fn workers_do_not_wait_for_a_session_that_does_not_answer() {
    let location = Url::parse("memory:///warehouse/items").unwrap();
    let path = Path::from("warehouse/items/part-0");
    let (catalog, _) = counting_fetch(None);
    let session = provider_stores();
    session
        .install(
            &registry(),
            &location,
            "table",
            s3_credentials("k", None),
            catalog,
        )
        .unwrap();
    let (answers, requests) = (Arc::new(AtomicBool::new(false)), Arc::new(Mutex::new(0)));
    let fetch: SessionStorageCredentialFetch = {
        let (session, answers, requests) = (session.clone(), answers.clone(), requests.clone());
        Arc::new(move |request| {
            *requests.lock().unwrap() += 1;
            if !answers.load(Ordering::Relaxed) {
                return Box::pin(futures::future::pending());
            }
            let session = Arc::clone(&session);
            Box::pin(async move {
                let credentials = session.credentials(&request).await;
                credentials.map_err(|e| format!("{e:?}"))
            })
        })
    };
    let worker = provider_stores();
    let worker_registry = registry();
    worker
        .apply_routes(&worker_registry, &session.routes().unwrap(), &fetch)
        .unwrap();
    let store = worker_registry.get_store(&location).unwrap();

    let started = tokio::time::Instant::now();
    let results = futures::future::join_all((0..4).map(|_| store.get(&path))).await;
    assert_eq!(started.elapsed(), FETCH_TIMEOUT);
    let late = store.get(&path).await;
    for result in results.into_iter().chain([late]) {
        let error = result.unwrap_err().to_string();
        assert!(error.contains("not issued within"), "{error}");
    }
    assert_eq!(started.elapsed(), FETCH_TIMEOUT);
    assert_eq!(*requests.lock().unwrap(), 1);

    age(FAILURE_BACKOFF).await;
    assert!(store.get(&path).await.is_err());
    assert_eq!(*requests.lock().unwrap(), 2);
    answers.store(true, Ordering::Relaxed);
    age(FAILURE_BACKOFF).await;
    let error = store.get(&path).await.unwrap_err();
    assert!(matches!(error, object_store::Error::NotFound { .. }));
    assert_eq!(*requests.lock().unwrap(), 3);
}
