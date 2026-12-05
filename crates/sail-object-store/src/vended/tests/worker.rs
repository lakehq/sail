// SPDX-License-Identifier: Apache-2.0

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use datafusion::execution::object_store::ObjectStoreRegistry;
use object_store::memory::InMemory;
use object_store::path::Path;
use object_store::{ObjectStore, ObjectStoreExt};
use sail_common_datafusion::catalog::{StorageAccess, TableStorageCredentials};
use url::Url;

use super::{
    age, counting_fetch, endpoint_url, key_id, key_routed_factory, memory_stores, now_ms, paths,
    provider, provider_stores, read_bytes, registry, s3_credentials, s3_credentials_with_endpoint,
    session_fetch, upload_multipart, wait_for_refresh,
};
use crate::vended::credentials::{FAILURE_BACKOFF, FETCH_TIMEOUT, REFRESH_INTERVAL};
use crate::vended::{
    FailedNotIssuedRoute, SessionStorageCredentialFetch, StorageCredentialFetch,
    StorageCredentialsError, StorageCredentialsRequest, StorageRoute, StorageRoutes,
    StorePairFactory, VendedObjectStores,
};

#[tokio::test(start_paused = true)]
async fn workers_use_the_storage_credentials_of_their_session() {
    let location = Url::parse("memory:///warehouse/items").unwrap();
    let path = Path::from("warehouse/items/part-0");
    let (catalog, catalog_requests) = counting_fetch(Some(now_ms() + 3_600_000));
    let (session, session_providers) = provider_stores();
    let session_registry = registry();
    assert!(session.routes().is_none());
    session
        .install(
            &session_registry,
            &location,
            "table",
            s3_credentials("initial", Some(now_ms() + 60_000)),
            catalog,
        )
        .unwrap();
    let routes = session.routes().unwrap();
    assert_eq!(routes.version, 1);
    assert_eq!(
        routes.routes,
        vec![StorageRoute {
            location: location.to_string(),
            owner: "table".to_string(),
            version: 1,
            not_issued: None,
            write_not_issued: None,
        }]
    );
    let debug = format!("{routes:?}");
    assert!(debug.contains("<redacted>"), "{debug}");
    assert!(!debug.contains(&format!("{:?}", routes.token)), "{debug}");

    let (worker, worker_providers) = provider_stores();
    let worker_registry = registry();
    let (fetch, requests) = session_fetch(&session);
    worker
        .apply_routes(&worker_registry, &routes, &fetch)
        .unwrap();
    assert!(worker.contains(&location, "table"));
    assert!(requests.lock().unwrap().is_empty());
    let store = worker_registry.get_store(&location).unwrap();
    for _ in 0..2 {
        store.put(&path, "x".into()).await.unwrap();
        let _ = store.head(&path).await;
    }
    assert_eq!(
        *requests.lock().unwrap(),
        vec![StorageAccess::ReadWrite, StorageAccess::Read]
    );
    let worker_read = provider(&worker_providers, StorageAccess::Read);
    let worker_write = provider(&worker_providers, StorageAccess::ReadWrite);
    assert_eq!(key_id(&worker_read).await, "initial");
    assert_eq!(key_id(&worker_write).await, "ReadWrite-1");

    // The catalog is asked once for the session and its workers.
    session_registry
        .get_store(&location)
        .unwrap()
        .put(&path, "x".into())
        .await
        .unwrap();
    let session_write = provider(&session_providers, StorageAccess::ReadWrite);
    assert_eq!(key_id(&session_write).await, "ReadWrite-1");
    assert_eq!(
        *catalog_requests.lock().unwrap(),
        vec![StorageAccess::ReadWrite]
    );

    // The worker replaces a credential before it expires with one that the session
    // fetches once from the catalog, and uses the current credential until then.
    age(REFRESH_INTERVAL).await;
    assert_eq!(key_id(&worker_read).await, "initial");
    wait_for_refresh(&worker_read).await;
    assert_eq!(key_id(&worker_read).await, "Read-2");
    let session_read = provider(&session_providers, StorageAccess::Read);
    assert_eq!(key_id(&session_read).await, "initial");
    wait_for_refresh(&session_read).await;
    assert_eq!(key_id(&session_read).await, "Read-2");
    assert_eq!(
        *catalog_requests.lock().unwrap(),
        vec![StorageAccess::ReadWrite, StorageAccess::Read]
    );
    assert_eq!(
        *requests.lock().unwrap(),
        vec![
            StorageAccess::ReadWrite,
            StorageAccess::Read,
            StorageAccess::Read
        ]
    );
}

#[tokio::test]
async fn storage_credentials_are_only_given_to_the_workers_of_the_session() {
    let location = Url::parse("memory:///warehouse/items").unwrap();
    let (catalog, catalog_requests) = counting_fetch(None);
    let (session, _) = provider_stores();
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
    let (other, _) = provider_stores();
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
async fn workers_follow_the_storage_routes_of_their_session() {
    let items = Url::parse("memory:///warehouse/items").unwrap();
    let moved = Url::parse("memory:///warehouse/moved").unwrap();
    let refused = Url::parse("memory:///warehouse/refused").unwrap();
    let (fetch, _) = counting_fetch(None);
    let (session, _) = provider_stores();
    let session_registry = registry();
    let install = |location: &Url| {
        session
            .install(
                &session_registry,
                location,
                "table",
                s3_credentials("k", None),
                fetch.clone(),
            )
            .unwrap();
        session.routes().unwrap()
    };
    let (worker, _) = provider_stores();
    let worker_registry = registry();
    let (fetch, requests) = session_fetch(&session);
    let apply = |routes: &StorageRoutes| {
        worker
            .apply_routes(&worker_registry, routes, &fetch)
            .unwrap()
    };

    let first = install(&items);
    apply(&first);
    assert!(worker.contains(&items, "table"));

    let second = install(&moved);
    session
        .install_not_issued(
            &session_registry,
            &refused,
            "refused",
            StorageAccess::Read,
            "no privilege",
        )
        .unwrap();
    let third = session.routes().unwrap();
    assert_eq!((second.version, third.version), (2, 3));
    assert_eq!(third.routes[1].not_issued.as_deref(), Some("no privilege"));
    apply(&third);
    assert!(!worker.contains(&items, "table"));
    assert!(worker.contains(&moved, "table"));
    assert_eq!(worker.session().routes.len(), 2);

    // The routes of an earlier version do not replace the routes of a later version.
    apply(&first);
    apply(&second);
    assert!(worker.contains(&moved, "table"));
    assert_eq!(worker.session().routes.len(), 2);

    // The tables are dropped.
    session.remove("table");
    session.remove("refused");
    session.remove("refused");
    let last = session.routes().unwrap();
    assert_eq!(last.version, 5);
    apply(&last);
    assert!(!worker.contains(&moved, "table"));
    assert!(worker.session().routes.is_empty());

    // The object stores of a location that the session accesses anew are replaced.
    for version in [6, 7] {
        let routes = install(&items);
        assert_eq!(
            (routes.version, routes.routes[0].version),
            (version, version)
        );
        apply(&routes);
        assert_eq!(
            worker.session().routes[&(
                "table".to_string(),
                VendedObjectStores::canonical_place(&items)
            )]
                .version,
            version
        );
    }
    assert!(requests.lock().unwrap().is_empty());
}

#[tokio::test]
async fn concurrent_multi_owner_routes_sharing_prefix_do_not_evict_each_other() {
    let location = Url::parse("memory:///warehouse/items").unwrap();
    let same = Url::parse("memory:///warehouse/items/").unwrap();
    let other = Url::parse("memory:///warehouse/other").unwrap();
    let (catalog, _) = counting_fetch(None);
    let (session, _) = provider_stores();
    let session_registry = registry();
    let install = |owner: &str, location: &Url| {
        session
            .install(
                &session_registry,
                location,
                owner,
                s3_credentials("k", None),
                catalog.clone(),
            )
            .unwrap();
        session.routes().unwrap()
    };
    let owners = |routes: &StorageRoutes| {
        routes
            .routes
            .iter()
            .map(|x| x.owner.clone())
            .collect::<Vec<_>>()
    };
    let (early, _) = provider_stores();
    let (late, _) = provider_stores();
    let (early_registry, late_registry) = (registry(), registry());
    let (fetch, _) = session_fetch(&session);

    let first = install("b", &location);
    early.apply_routes(&early_registry, &first, &fetch).unwrap();
    assert!(early.contains(&location, "b"));
    let second = install("a", &same);
    assert_eq!(owners(&second), ["b", "a"]);
    early
        .apply_routes(&early_registry, &second, &fetch)
        .unwrap();
    late.apply_routes(&late_registry, &second, &fetch).unwrap();
    let location_prefix = VendedObjectStores::prefix(&location).unwrap();
    let location_key = VendedObjectStores::key(&location);
    for stores in [&session, &early, &late] {
        assert!(stores.contains(&location, "a"));
        assert!(!stores.contains(&location, "b"));
        assert!(
            stores
                .stores
                .lock()
                .unwrap()
                .get(&location_key)
                .unwrap()
                .has_route(&location_prefix, "b")
        );
        assert_eq!(stores.session().routes.len(), 2);
    }
    let request = |owner: &str, loc: &Url| StorageCredentialsRequest {
        token: Arc::from(second.token.as_slice()),
        owner: owner.to_string(),
        location: loc.to_string(),
        access: StorageAccess::Read,
    };
    assert!(session.credentials(&request("b", &location)).await.is_ok());
    assert!(session.credentials(&request("a", &same)).await.is_ok());
    assert!(session.credentials(&request("a", &location)).await.is_ok());

    install("c", &other);
    session
        .install_not_issued(
            &session_registry,
            &location,
            "b",
            StorageAccess::Read,
            "no privilege",
        )
        .unwrap();
    let last = session.routes().unwrap();
    assert_eq!(owners(&last), ["a", "c", "b"]);
    early.apply_routes(&early_registry, &last, &fetch).unwrap();
    late.apply_routes(&late_registry, &last, &fetch).unwrap();
    for stores in [&session, &early, &late] {
        assert!(stores.contains(&location, "a"));
        assert!(!stores.contains(&location, "b"));
        assert!(stores.contains(&other, "c"));
        assert_eq!(stores.session().routes.len(), 3);
    }

    session.remove("b");
    let after_remove = session.routes().unwrap();
    assert_eq!(owners(&after_remove), ["a", "c"]);
    early
        .apply_routes(&early_registry, &after_remove, &fetch)
        .unwrap();
    late.apply_routes(&late_registry, &after_remove, &fetch)
        .unwrap();
    for stores in [&session, &early, &late] {
        assert!(stores.contains(&location, "a"));
        assert!(stores.contains(&other, "c"));
        assert_eq!(stores.session().routes.len(), 2);
    }
    assert!(session.credentials(&request("a", &same)).await.is_ok());
    assert!(matches!(
        session.credentials(&request("b", &location)).await,
        Err(StorageCredentialsError::Unavailable(_))
    ));
}

#[tokio::test]
async fn workers_only_follow_the_storage_routes_of_their_session() {
    let items = Url::parse("memory:///warehouse/items").unwrap();
    let moved = Url::parse("memory:///warehouse/moved").unwrap();
    let (catalog, _) = counting_fetch(None);
    let (session, _) = provider_stores();
    let session_registry = registry();
    let install = |location: &Url| {
        session
            .install(
                &session_registry,
                location,
                "table",
                s3_credentials("k", None),
                catalog.clone(),
            )
            .unwrap();
        session.routes().unwrap()
    };
    let (worker, _) = provider_stores();
    let worker_registry = registry();
    let (fetch, _) = session_fetch(&session);
    let apply = |routes: &StorageRoutes| worker.apply_routes(&worker_registry, routes, &fetch);
    let first = install(&items);
    apply(&first).unwrap();

    // The routes of another session are rejected, whatever their version is.
    let (other, _) = provider_stores();
    other
        .install(
            &registry(),
            &moved,
            "table",
            s3_credentials("k", None),
            catalog.clone(),
        )
        .unwrap();
    let mut foreign = other.routes().unwrap().as_ref().clone();
    for version in [0, 1, 2, u64::MAX] {
        foreign.version = version;
        let error = apply(&foreign).unwrap_err().to_string();
        assert!(error.contains("not from the session"), "{error}");
        assert!(worker.contains(&items, "table"));
        assert_eq!(worker.session().version, 1);
    }
    // The routes that cannot be applied change nothing.
    let invalid = StorageRoutes {
        version: 2,
        token: first.token.clone(),
        routes: vec![StorageRoute {
            location: "warehouse/items".to_string(),
            owner: "other".to_string(),
            version: 2,
            not_issued: None,
            write_not_issued: None,
        }],
    };
    assert!(apply(&invalid).is_err());
    assert!(worker.contains(&items, "table"));
    assert_eq!(worker.session().version, 1);

    // The worker keeps following its session.
    let second = install(&moved);
    apply(&second).unwrap();
    assert!(worker.contains(&moved, "table"));
    assert_eq!(worker.session().version, 2);
}

#[tokio::test]
async fn apply_routes_rejects_empty_token_and_is_atomic_on_partial_failure() {
    let items = Url::parse("memory:///warehouse/items").unwrap();
    let new_valid = Url::parse("memory:///warehouse/new_valid").unwrap();
    let (catalog, _) = counting_fetch(None);
    let (session, _) = provider_stores();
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
    let (fetch, _) = session_fetch(&session);

    let (worker, _) = provider_stores();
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
    let (session, _) = provider_stores();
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
    let (worker, _) = provider_stores();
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

#[tokio::test(start_paused = true)]
async fn workers_do_not_use_a_storage_credential_for_another_storage() {
    let location = Url::parse("s3://bucket/items").unwrap();
    let path = Path::from("items/part-0");
    let credentials = |endpoint: &str| {
        s3_credentials_with_endpoint(
            "key-value",
            Some(now_ms() + 60_000),
            Some(endpoint_url(endpoint)),
        )
    };
    let (session, _) = provider_stores();
    let session_registry = registry();
    let install = |endpoint: &'static str| {
        let catalog: StorageCredentialFetch =
            Arc::new(move |_| Box::pin(async move { Ok(credentials(endpoint)) }));
        session
            .install(
                &session_registry,
                &location,
                "table",
                credentials(endpoint),
                catalog,
            )
            .unwrap();
        session.routes().unwrap()
    };
    let created = Arc::new(Mutex::new(Vec::new()));
    let fetch_of_store = Arc::new(Mutex::new(None));
    let worker = {
        let (created, fetch_of_store) = (created.clone(), fetch_of_store.clone());
        VendedObjectStores::with_factory(Arc::new(move |request| {
            let endpoint = request.kind.s3_endpoint().map(|x| x.url.clone());
            created.lock().unwrap().push(endpoint);
            *fetch_of_store.lock().unwrap() = Some(request.fetch);
            Ok(Arc::new(InMemory::new()) as Arc<dyn ObjectStore>)
        }))
    };
    let worker_registry = registry();
    let (fetch, _) = session_fetch(&session);
    let read = || async {
        let store = worker_registry.get_store(&location).unwrap();
        let _ = store.get(&path).await;
    };

    worker
        .apply_routes(&worker_registry, &install("http://a:9000"), &fetch)
        .unwrap();
    read().await;
    let fetch_of_a = fetch_of_store.lock().unwrap().clone().unwrap();
    assert!(fetch_of_a(StorageAccess::Read).await.is_ok());

    let routes = install("http://b:9000");
    age(REFRESH_INTERVAL).await;
    let error = fetch_of_a(StorageAccess::Read).await.unwrap_err();
    assert!(error.contains("another storage"), "{error}");
    assert!(!error.contains("key-value"), "{error}");

    worker
        .apply_routes(&worker_registry, &routes, &fetch)
        .unwrap();
    read().await;
    assert_eq!(
        *created.lock().unwrap(),
        [
            Some("http://a:9000".to_string()),
            Some("http://b:9000".to_string())
        ]
    );
}

#[tokio::test]
async fn worker_multipart_store_routes_to_vended_and_default_stores() {
    let vended_url = Url::parse("memory:///warehouse/vended").unwrap();
    let plain_url = Url::parse("memory:///warehouse/plain").unwrap();
    let (catalog, _) = counting_fetch(None);

    let (session, _) = provider_stores();
    let session_registry = registry();
    session
        .install(
            &session_registry,
            &vended_url,
            "vended",
            s3_credentials("k", None),
            catalog,
        )
        .unwrap();
    let routes = session.routes().unwrap();

    let worker_vended_write = Arc::new(InMemory::new());
    let worker_factory: StorePairFactory = {
        let write = worker_vended_write.clone();
        Arc::new(move |_| Ok((write.clone(), Some(write.clone()))))
    };
    let worker_registry = Arc::new(registry());
    let worker = VendedObjectStores::with_multipart_factory(worker_factory)
        .with_dynamic_registry(Arc::clone(&worker_registry));
    let worker_default = worker_registry.get_store(&plain_url).unwrap();
    let (fetch, requests) = session_fetch(&session);
    worker
        .apply_routes(worker_registry.as_ref(), &routes, &fetch)
        .unwrap();

    let multipart = worker_registry
        .multipart_store(&vended_url)
        .unwrap()
        .unwrap();
    assert!(requests.lock().unwrap().is_empty());

    let vended_path = Path::from("warehouse/vended/part-0.parquet");
    upload_multipart(multipart.as_ref(), &vended_path, &["worker-vended"]).await;
    assert_eq!(*requests.lock().unwrap(), vec![StorageAccess::ReadWrite]);
    assert_eq!(
        read_bytes(worker_vended_write.as_ref(), &vended_path).await,
        b"worker-vended"
    );
    assert!(worker_default.head(&vended_path).await.is_err());

    let plain_path = Path::from("warehouse/plain/part-0.parquet");
    upload_multipart(multipart.as_ref(), &plain_path, &["worker-plain"]).await;
    assert_eq!(
        read_bytes(worker_default.as_ref(), &plain_path).await,
        b"worker-plain"
    );
}

#[tokio::test]
async fn routes_version_tracks_changes_lock_free() {
    let location = Url::parse("memory:///warehouse/items").unwrap();
    let (stores, _, _, _) = memory_stores();
    let session_registry = registry();
    let (fetch, _) = counting_fetch(None);

    assert_eq!(stores.routes_version(), 0);
    assert!(stores.routes().is_none());

    stores
        .install(
            &session_registry,
            &location,
            "t1",
            s3_credentials("k", None),
            fetch,
        )
        .unwrap();
    assert_eq!(stores.routes_version(), 1);
    assert_eq!(stores.routes().unwrap().version, 1);

    // Removing an unknown owner does not bump the version.
    stores.remove("nonexistent");
    assert_eq!(stores.routes_version(), 1);

    // Removing an existing owner bumps the version.
    stores.remove("t1");
    assert_eq!(stores.routes_version(), 2);
    let routes = stores.routes().unwrap();
    assert_eq!(routes.version, 2);
    assert!(routes.routes.is_empty());
}

#[tokio::test]
async fn worker_apply_routes_handles_multi_prefix_single_owner_and_partial_updates() {
    let root = Url::parse("s3://bucket-a/warehouse/t1").unwrap();
    let sub = Url::parse("s3://bucket-a/warehouse/t1/data").unwrap();
    let ext = Url::parse("s3://bucket-b/ext/t1").unwrap();

    let (session, _) = provider_stores();
    let session_registry = registry();
    let (catalog_fetch, _) = counting_fetch(None);
    let cred = |key: &str| TableStorageCredentials {
        access: StorageAccess::ReadWrite,
        ..s3_credentials(key, None)
    };

    session
        .install_all(
            &session_registry,
            "t1",
            vec![
                (root.clone(), cred("key-root"), catalog_fetch.clone()),
                (sub.clone(), cred("key-sub"), catalog_fetch.clone()),
                (ext.clone(), cred("key-ext"), catalog_fetch.clone()),
            ],
        )
        .unwrap();

    let worker_root = Arc::new(InMemory::new());
    let worker_sub = Arc::new(InMemory::new());
    let worker_ext = Arc::new(InMemory::new());
    let created_keys = Arc::new(Mutex::new(Vec::new()));
    let worker_factory = key_routed_factory(
        vec![
            ("key-root", worker_root.clone()),
            ("key-sub", worker_sub.clone()),
            ("key-ext", worker_ext.clone()),
        ],
        Some(Arc::clone(&created_keys)),
    );

    let worker = VendedObjectStores::with_factory(worker_factory);
    let worker_registry = registry();
    let (fetch, _) = session_fetch(&session);

    let routes_v1 = session.routes().unwrap();
    assert_eq!(routes_v1.routes.len(), 3);
    worker
        .apply_routes(&worker_registry, &routes_v1, &fetch)
        .unwrap();
    assert!(worker.contains(&root, "t1"));
    assert!(worker.contains(&sub, "t1"));
    assert!(worker.contains(&ext, "t1"));

    let store_a = worker_registry.get_store(&root).unwrap();
    let store_b = worker_registry.get_store(&ext).unwrap();
    let meta_path = Path::from("warehouse/t1/metadata/v1.json");
    let data_path = Path::from("warehouse/t1/data/part-0.parquet");
    let ext_path = Path::from("ext/t1/part-1.parquet");
    store_a.put(&meta_path, "meta".into()).await.unwrap();
    store_a.put(&data_path, "data".into()).await.unwrap();
    store_b.put(&ext_path, "ext".into()).await.unwrap();

    assert_eq!(
        paths(worker_root.as_ref(), None).await,
        vec![meta_path.to_string()]
    );
    assert_eq!(
        paths(worker_sub.as_ref(), None).await,
        vec![data_path.to_string()]
    );
    assert_eq!(
        paths(worker_ext.as_ref(), None).await,
        vec![ext_path.to_string()]
    );

    // Drop `ext` while keeping `root` and `sub` at version 1.
    let mut routes_v2 = routes_v1.as_ref().clone();
    routes_v2.version = 2;
    routes_v2.routes.retain(|r| r.location != ext.as_str());
    worker
        .apply_routes(&worker_registry, &routes_v2, &fetch)
        .unwrap();
    assert!(worker.contains(&root, "t1"));
    assert!(worker.contains(&sub, "t1"));
    assert!(!worker.contains(&ext, "t1"));
    let before_count = created_keys.lock().unwrap().len();
    store_a
        .put(
            &Path::from("warehouse/t1/data/part-2.parquet"),
            "data2".into(),
        )
        .await
        .unwrap();
    assert_eq!(created_keys.lock().unwrap().len(), before_count);

    // Removing the owner on the driver removes all remaining prefixes on the worker.
    session.remove("t1");
    let mut routes_v3 = session.routes().unwrap().as_ref().clone();
    routes_v3.version = 3;
    worker
        .apply_routes(&worker_registry, &routes_v3, &fetch)
        .unwrap();
    assert!(!worker.contains(&root, "t1"));
    assert!(!worker.contains(&sub, "t1"));
    assert!(!worker.contains(&ext, "t1"));
    assert!(worker.session().routes.is_empty());
}

#[tokio::test]
async fn worker_updates_credentials_on_in_place_rotation_and_skips_unchanged_reloads() {
    let root = Url::parse("s3://bucket-a/warehouse/t_rot").unwrap();
    let sub = Url::parse("s3://bucket-a/warehouse/t_rot/data").unwrap();
    let ttl_loc = Url::parse("s3://bucket-a/warehouse/t_ttl").unwrap();
    let root_path = Path::from("warehouse/t_rot/metadata/v1.json");
    let sub_path = Path::from("warehouse/t_rot/data/part-0.parquet");
    let ttl_path = Path::from("warehouse/t_ttl/data/part-0.parquet");

    let (session, session_providers) = provider_stores();
    let session_registry = registry();
    let (catalog_fetch, _) = counting_fetch(None);
    let (worker, worker_providers) = provider_stores();
    let worker_registry = registry();
    let (fetch, requests) = session_fetch(&session);

    // 1. Install two prefixes for `t_rot` with `expires_at_ms = None`.
    session
        .install_all(
            &session_registry,
            "t_rot",
            vec![
                (
                    root.clone(),
                    s3_credentials("KEY_ROT1", None),
                    catalog_fetch.clone(),
                ),
                (
                    sub.clone(),
                    s3_credentials("KEY_SUB1", None),
                    catalog_fetch.clone(),
                ),
            ],
        )
        .unwrap();
    assert_eq!(session.routes_version(), 1);
    let driver_store_count = session_providers.lock().unwrap().len();

    worker
        .apply_routes(&worker_registry, &session.routes().unwrap(), &fetch)
        .unwrap();
    let worker_store = worker_registry.get_store(&root).unwrap();
    let _ = worker_store.head(&root_path).await;
    let _ = worker_store.head(&sub_path).await;
    assert_eq!(requests.lock().unwrap().len(), 2);

    // 2. Reloading identical credentials must NOT bump `routes_version` or cause worker fetches.
    session
        .install_all(
            &session_registry,
            "t_rot",
            vec![
                (
                    root.clone(),
                    s3_credentials("KEY_ROT1", None),
                    catalog_fetch.clone(),
                ),
                (
                    sub.clone(),
                    s3_credentials("KEY_SUB1", None),
                    catalog_fetch.clone(),
                ),
            ],
        )
        .unwrap();
    assert_eq!(session.routes_version(), 1);
    assert_eq!(session_providers.lock().unwrap().len(), driver_store_count);
    worker
        .apply_routes(&worker_registry, &session.routes().unwrap(), &fetch)
        .unwrap();
    let _ = worker_store.head(&root_path).await;
    let _ = worker_store.head(&sub_path).await;
    assert_eq!(requests.lock().unwrap().len(), 2);

    // 3. Rotating ONLY `root` (`KEY_ROT1` -> `KEY_ROT2`, `expires_at_ms = None`) must bump
    //    `routes_version` and `root`'s route version without rebuilding driver stores or
    //    invalidating unchanged sibling `sub`.
    session
        .install_all(
            &session_registry,
            "t_rot",
            vec![
                (
                    root.clone(),
                    s3_credentials("KEY_ROT2", None),
                    catalog_fetch.clone(),
                ),
                (
                    sub.clone(),
                    s3_credentials("KEY_SUB1", None),
                    catalog_fetch.clone(),
                ),
            ],
        )
        .unwrap();
    assert_eq!(session.routes_version(), 2);
    assert_eq!(session_providers.lock().unwrap().len(), driver_store_count);
    let routes_v2 = session.routes().unwrap();
    let root_route = routes_v2
        .routes
        .iter()
        .find(|r| r.location == root.as_str())
        .unwrap();
    let sub_route = routes_v2
        .routes
        .iter()
        .find(|r| r.location == sub.as_str())
        .unwrap();
    assert_eq!(root_route.version, 2);
    assert_eq!(sub_route.version, 1);

    worker
        .apply_routes(&worker_registry, &routes_v2, &fetch)
        .unwrap();
    let _ = worker_store.head(&root_path).await;
    let _ = worker_store.head(&sub_path).await;
    // Only the rotated `root` route re-fetched credentials; unchanged `sub` was reused.
    assert_eq!(requests.lock().unwrap().len(), 3);
    assert_eq!(
        key_id(&provider(&worker_providers, StorageAccess::Read)).await,
        "KEY_ROT2"
    );

    // 4. With finite `expires_at_ms`: extending expiry for the SAME key does NOT bump
    //    `routes_version`, whereas rotating to a NEW key with a newer expiry DOES bump
    //    `routes_version` and causes the worker to fetch `KEY_TTL2` immediately.
    let now = now_ms();
    session
        .install_all(
            &session_registry,
            "t_ttl",
            vec![(
                ttl_loc.clone(),
                s3_credentials("KEY_TTL1", Some(now + 600_000)),
                catalog_fetch.clone(),
            )],
        )
        .unwrap();
    assert_eq!(session.routes_version(), 3);
    worker
        .apply_routes(&worker_registry, &session.routes().unwrap(), &fetch)
        .unwrap();
    let _ = worker_store.head(&ttl_path).await;
    assert_eq!(requests.lock().unwrap().len(), 4);
    assert_eq!(
        key_id(&provider(&worker_providers, StorageAccess::Read)).await,
        "KEY_TTL1"
    );

    session
        .install_all(
            &session_registry,
            "t_ttl",
            vec![(
                ttl_loc.clone(),
                s3_credentials("KEY_TTL1", Some(now + 1_200_000)),
                catalog_fetch.clone(),
            )],
        )
        .unwrap();
    assert_eq!(session.routes_version(), 3);
    worker
        .apply_routes(&worker_registry, &session.routes().unwrap(), &fetch)
        .unwrap();
    let _ = worker_store.head(&ttl_path).await;
    assert_eq!(requests.lock().unwrap().len(), 4);

    session
        .install_all(
            &session_registry,
            "t_ttl",
            vec![(
                ttl_loc.clone(),
                s3_credentials("KEY_TTL2", Some(now + 3_600_000)),
                catalog_fetch,
            )],
        )
        .unwrap();
    assert_eq!(session.routes_version(), 4);
    worker
        .apply_routes(&worker_registry, &session.routes().unwrap(), &fetch)
        .unwrap();
    let _ = worker_store.head(&ttl_path).await;
    assert_eq!(requests.lock().unwrap().len(), 5);
    assert_eq!(
        key_id(&provider(&worker_providers, StorageAccess::Read)).await,
        "KEY_TTL2"
    );
}

#[tokio::test]
async fn worker_tracks_warm_read_to_read_write_upgrade_and_not_issued_fallback() {
    let loc = Url::parse("memory:///warehouse/upgrade_tbl").unwrap();
    let file_path = Path::from("warehouse/upgrade_tbl/part-0.parquet");
    let (catalog_fetch, catalog_calls) = counting_fetch(None);
    let (session, _) = provider_stores();
    let session_registry = registry();
    let (worker, worker_providers) = provider_stores();
    let worker_registry = registry();
    let (fetch, driver_requests) = session_fetch(&session);

    // 1. Driver installs READ-only credential (v1); worker reads with KEY_RO.
    session
        .install_all(
            &session_registry,
            "t_upgrade",
            vec![(
                loc.clone(),
                TableStorageCredentials {
                    access: StorageAccess::Read,
                    ..s3_credentials("KEY_RO", None)
                },
                catalog_fetch.clone(),
            )],
        )
        .unwrap();
    assert_eq!(session.routes_version(), 1);
    worker
        .apply_routes(&worker_registry, &session.routes().unwrap(), &fetch)
        .unwrap();
    let worker_store = worker_registry.get_store(&loc).unwrap();
    let _ = worker_store.head(&file_path).await;
    assert_eq!(driver_requests.lock().unwrap().len(), 1);
    assert_eq!(
        key_id(&provider(&worker_providers, StorageAccess::Read)).await,
        "KEY_RO"
    );

    // 2. Driver upgrades in place to READ_WRITE (v2); worker applies bumped route and fetches
    //    the cached READ_WRITE credential from driver with 0 extra catalog fetches.
    session
        .install_all(
            &session_registry,
            "t_upgrade",
            vec![(
                loc.clone(),
                TableStorageCredentials {
                    access: StorageAccess::ReadWrite,
                    ..s3_credentials("KEY_RW", None)
                },
                catalog_fetch,
            )],
        )
        .unwrap();
    assert_eq!(session.routes_version(), 2);
    worker
        .apply_routes(&worker_registry, &session.routes().unwrap(), &fetch)
        .unwrap();
    let _ = worker_store.put(&file_path, "data".into()).await;
    assert!(catalog_calls.lock().unwrap().is_empty());
    assert_eq!(
        key_id(&provider(&worker_providers, StorageAccess::ReadWrite)).await,
        "KEY_RW"
    );

    // 3. Driver overlays Write NotIssued (S1 -> S4, v3): wire carries `(None, Some(w))`.
    //    Worker preserves vended Read, routes writes to NotIssued(default), and driver
    //    rejects stale ReadWrite credential RPCs with `Unavailable` (0 catalog calls).
    session
        .install_not_issued(
            &session_registry,
            &loc,
            "t_upgrade",
            StorageAccess::ReadWrite,
            "write declined 403",
        )
        .unwrap();
    session.set_not_issued(
        &loc,
        "t_upgrade",
        StorageAccess::ReadWrite,
        Duration::from_secs(300),
    );
    assert_eq!(session.routes_version(), 3);
    let routes_v3 = session.routes().unwrap();
    assert_eq!(routes_v3.routes[0].not_issued, None);
    assert_eq!(
        routes_v3.routes[0].write_not_issued.as_deref(),
        Some("write declined 403")
    );
    // Stale worker requesting `ReadWrite` in S4 gets `Unavailable` with 0 catalog calls.
    let stale_err = session
        .credentials(&StorageCredentialsRequest {
            token: Arc::from(routes_v3.token.as_slice()),
            owner: "t_upgrade".to_string(),
            location: loc.to_string(),
            access: StorageAccess::ReadWrite,
        })
        .await
        .unwrap_err();
    assert_eq!(
        stale_err,
        StorageCredentialsError::Unavailable("write declined 403".to_string())
    );
    assert!(catalog_calls.lock().unwrap().is_empty());

    worker
        .apply_routes(&worker_registry, &routes_v3, &fetch)
        .unwrap();
    assert!(worker.contains(&loc, "t_upgrade"));
    // Worker write goes through NotIssued(default); non-access error does not trip `failed`.
    worker_store
        .put(&file_path, "ambient".into())
        .await
        .unwrap();
    let err = worker_store
        .copy(
            &Path::from("warehouse/t_upgrade/missing.parquet"),
            &file_path,
        )
        .await
        .unwrap_err();
    assert!(matches!(err, object_store::Error::NotFound { .. }));
    assert!(worker.take_failed_not_issued_routes().is_empty());

    // Simulate a Read NotIssued (S2) failure on another owner to test structured
    // worker -> driver invalidation round-trip alongside S4 warm Read preservation.
    let loc_s2 = Url::parse("memory:///warehouse/t_s2").unwrap();
    session
        .install_not_issued(
            &session_registry,
            &loc_s2,
            "t_s2",
            StorageAccess::Read,
            "read declined 403",
        )
        .unwrap();
    session.set_not_issued(
        &loc_s2,
        "t_s2",
        StorageAccess::Read,
        Duration::from_secs(300),
    );
    let routes_v4 = session.routes().unwrap();
    worker
        .apply_routes(&worker_registry, &routes_v4, &fetch)
        .unwrap();
    let s2_file = Path::from("warehouse/t_s2/part-0.parquet");
    worker_store.put(&s2_file, "data".into()).await.unwrap();
    let err = worker_store
        .get_range(&s2_file, 100..200)
        .await
        .unwrap_err();
    assert!(
        err.to_string().contains("read declined 403"),
        "expected catalog refusal reason on worker NotIssued route, got: {err}"
    );
    let failed = worker.take_failed_not_issued_routes();
    assert_eq!(
        failed,
        vec![FailedNotIssuedRoute {
            owner: "t_s2".to_string(),
            location: loc_s2.to_string(),
            access: StorageAccess::Read,
            version: routes_v4.version,
        }]
    );
    // Drained on the worker so subsequent unrelated task failures never re-emit it.
    assert!(worker.take_failed_not_issued_routes().is_empty());
    assert!(session.invalidate_not_issued_routes(&failed));
    assert!(!session.is_not_issued(&loc_s2, "t_s2", StorageAccess::Read));
    assert!(session.contains_access(&loc, "t_upgrade", StorageAccess::Read));
    assert!(session.is_not_issued(&loc, "t_upgrade", StorageAccess::ReadWrite));

    // Re-installing `t_s2` at v5 must NOT be poisoned by a delayed duplicate report at v4.
    session
        .install_not_issued(
            &session_registry,
            &loc_s2,
            "t_s2",
            StorageAccess::Read,
            "read declined 403 again",
        )
        .unwrap();
    session.set_not_issued(
        &loc_s2,
        "t_s2",
        StorageAccess::Read,
        Duration::from_secs(300),
    );
    assert!(!session.invalidate_not_issued_routes(&failed));
    assert!(session.is_not_issued(&loc_s2, "t_s2", StorageAccess::Read));
}
