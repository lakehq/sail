// SPDX-License-Identifier: Apache-2.0

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

use datafusion::execution::object_store::ObjectStoreRegistry;
use futures::StreamExt;
use object_store::ObjectStoreExt;
use object_store::path::Path;
use sail_common_datafusion::catalog::{
    S3Endpoint, StorageAccess, StorageCredential, TableStorageCredentials,
};
use url::Url;

use super::{
    age, counting_fetch, now_ms, provider_stores, registry, s3_credentials, session_fetch,
};
use crate::vended::credentials::{FAILURE_BACKOFF, FETCH_TIMEOUT, REFRESH_INTERVAL};
use crate::vended::{
    RouteCachePolicy, RouteCacheScope, RouteReadToken, SessionStorageCredentialFetch,
    StorageCredentialsError, StorageCredentialsRequest, StorageRoute, StorageRoutes,
    VendedObjectStores,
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

#[derive(Debug)]
struct DeniedStore;

impl std::fmt::Display for DeniedStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "DeniedStore")
    }
}

#[async_trait::async_trait]
impl object_store::ObjectStore for DeniedStore {
    async fn put_opts(
        &self,
        location: &Path,
        _payload: object_store::PutPayload,
        _opts: object_store::PutOptions,
    ) -> object_store::Result<object_store::PutResult> {
        Err(object_store::Error::PermissionDenied {
            path: location.to_string(),
            source: "access denied".into(),
        })
    }

    async fn put_multipart_opts(
        &self,
        location: &Path,
        _opts: object_store::PutMultipartOptions,
    ) -> object_store::Result<Box<dyn object_store::MultipartUpload>> {
        Err(object_store::Error::PermissionDenied {
            path: location.to_string(),
            source: "access denied".into(),
        })
    }

    async fn get_opts(
        &self,
        location: &Path,
        _options: object_store::GetOptions,
    ) -> object_store::Result<object_store::GetResult> {
        Err(object_store::Error::PermissionDenied {
            path: location.to_string(),
            source: "access denied".into(),
        })
    }

    fn delete_stream(
        &self,
        _locations: futures::stream::BoxStream<'static, object_store::Result<Path>>,
    ) -> futures::stream::BoxStream<'static, object_store::Result<Path>> {
        futures::stream::empty().boxed()
    }

    fn list(
        &self,
        _prefix: Option<&Path>,
    ) -> futures::stream::BoxStream<'static, object_store::Result<object_store::ObjectMeta>> {
        futures::stream::empty().boxed()
    }

    async fn list_with_delimiter(
        &self,
        _prefix: Option<&Path>,
    ) -> object_store::Result<object_store::ListResult> {
        Err(object_store::Error::PermissionDenied {
            path: String::new(),
            source: "access denied".into(),
        })
    }

    async fn copy_opts(
        &self,
        from: &Path,
        _to: &Path,
        _options: object_store::CopyOptions,
    ) -> object_store::Result<()> {
        Err(object_store::Error::PermissionDenied {
            path: from.to_string(),
            source: "access denied".into(),
        })
    }

    async fn rename_opts(
        &self,
        from: &Path,
        _to: &Path,
        _options: object_store::RenameOptions,
    ) -> object_store::Result<()> {
        Err(object_store::Error::PermissionDenied {
            path: from.to_string(),
            source: "access denied".into(),
        })
    }
}

#[tokio::test(start_paused = true)]
async fn split_not_issued_read_expiry_and_worker_read_failure_unblock_write_retries() {
    use std::time::Duration;

    let location = Url::parse("memory:///warehouse/split").unwrap();
    let file_path = Path::from("warehouse/split/part-0.parquet");
    let driver = provider_stores();
    let driver_registry = registry();
    driver_registry.register_store(&location, Arc::new(DeniedStore));

    // 1. Cold ReadWrite declined (300s TTL) + fallback Read transient failure (15s FAILED_TTL).
    driver
        .install_not_issued(
            &driver_registry,
            &location,
            "table",
            StorageAccess::ReadWrite,
            "write forbidden",
        )
        .unwrap();
    driver.set_not_issued(
        &location,
        "table",
        StorageAccess::ReadWrite,
        Duration::from_secs(300),
    );
    driver
        .install_not_issued(
            &driver_registry,
            &location,
            "table",
            StorageAccess::Read,
            "read transient 503",
        )
        .unwrap();
    driver.set_not_issued(
        &location,
        "table",
        StorageAccess::Read,
        Duration::from_secs(15),
    );
    assert!(driver.is_not_issued(&location, "table", StorageAccess::Read));
    assert!(driver.is_not_issued(&location, "table", StorageAccess::ReadWrite));

    // Once the 15s Read TTL expires, ReadWrite must also retry instead of staying locked out for 300s.
    age(Duration::from_secs(16)).await;
    assert!(!driver.is_not_issued(&location, "table", StorageAccess::Read));
    assert!(!driver.is_not_issued(&location, "table", StorageAccess::ReadWrite));

    // 2. Re-install split NotIssued with long TTL on both sides and propagate to a worker.
    driver
        .install_not_issued(
            &driver_registry,
            &location,
            "table",
            StorageAccess::ReadWrite,
            "write forbidden",
        )
        .unwrap();
    driver.set_not_issued(
        &location,
        "table",
        StorageAccess::ReadWrite,
        Duration::from_secs(300),
    );
    driver
        .install_not_issued(
            &driver_registry,
            &location,
            "table",
            StorageAccess::Read,
            "read forbidden",
        )
        .unwrap();
    driver.set_not_issued(
        &location,
        "table",
        StorageAccess::Read,
        Duration::from_secs(300),
    );
    assert!(driver.is_not_issued(&location, "table", StorageAccess::Read));
    assert!(driver.is_not_issued(&location, "table", StorageAccess::ReadWrite));

    let worker = provider_stores();
    let worker_registry = registry();
    worker_registry.register_store(&location, Arc::new(DeniedStore));
    let fetch = session_fetch(&driver);
    worker
        .apply_routes(&worker_registry, &driver.routes().unwrap(), &fetch)
        .unwrap();

    // A worker read-phase 403 trips Read NotIssued; draining and invalidating on the driver must
    // invalidate BOTH Read and ReadWrite negative caches on the split NotIssued route.
    let worker_store = worker_registry.get_store(&location).unwrap();
    assert!(worker_store.get(&file_path).await.is_err());
    let failed = worker.take_failed_not_issued_routes();
    assert_eq!(failed.len(), 1);
    assert_eq!(failed[0].access, StorageAccess::Read);
    assert!(driver.invalidate_not_issued_routes(&failed));
    assert!(!driver.is_not_issued(&location, "table", StorageAccess::Read));
    assert!(!driver.is_not_issued(&location, "table", StorageAccess::ReadWrite));

    // 3. On a local split NotIssued route, a local read 403 also unblocks ReadWrite retries.
    driver.set_not_issued(
        &location,
        "table",
        StorageAccess::ReadWrite,
        Duration::from_secs(300),
    );
    driver
        .install_not_issued(
            &driver_registry,
            &location,
            "table",
            StorageAccess::ReadWrite,
            "write forbidden",
        )
        .unwrap();
    driver
        .install_not_issued(
            &driver_registry,
            &location,
            "table",
            StorageAccess::Read,
            "read forbidden",
        )
        .unwrap();
    driver.set_not_issued(
        &location,
        "table",
        StorageAccess::Read,
        Duration::from_secs(300),
    );
    assert!(driver.is_not_issued(&location, "table", StorageAccess::ReadWrite));
    let driver_store = driver_registry.get_store(&location).unwrap();
    assert!(driver_store.get(&file_path).await.is_err());
    assert!(!driver.is_not_issued(&location, "table", StorageAccess::Read));
    assert!(!driver.is_not_issued(&location, "table", StorageAccess::ReadWrite));

    // 4. Warm vended Read + ambient Write NotIssued must preserve warm Read on Write failure.
    let (catalog, _) = counting_fetch(None);
    driver
        .install_read_with_write_not_issued(
            &driver_registry,
            &location,
            "table",
            s3_credentials("warm-read", None),
            catalog,
            "write forbidden",
        )
        .unwrap();
    driver.set_not_issued(
        &location,
        "table",
        StorageAccess::ReadWrite,
        Duration::from_secs(300),
    );
    let routes = driver.routes().unwrap();
    worker
        .apply_routes(&worker_registry, &routes, &fetch)
        .unwrap();
    let worker_store = worker_registry.get_store(&location).unwrap();
    assert!(worker_store.put(&file_path, "x".into()).await.is_err());
    let write_failed = worker.take_failed_not_issued_routes();
    assert_eq!(write_failed.len(), 1);
    assert_eq!(write_failed[0].access, StorageAccess::ReadWrite);
    assert!(driver.invalidate_not_issued_routes(&write_failed));
    assert!(!driver.is_not_issued(&location, "table", StorageAccess::ReadWrite));
    assert!(driver.contains_access(&location, "table", StorageAccess::Read));
}

fn route_for(stores: &VendedObjectStores, owner: &str) -> StorageRoute {
    stores
        .routes()
        .unwrap()
        .routes
        .iter()
        .find(|r| r.owner == owner)
        .cloned()
        .unwrap()
}

#[tokio::test(start_paused = true)]
async fn global_not_issued_pruning_does_not_revive_expired_read_into_broken_split_route() {
    use std::time::Duration;

    let loc_a = Url::parse("memory:///warehouse/table_a").unwrap();
    let loc_b = Url::parse("memory:///warehouse/table_b").unwrap();
    let file_a = Path::from("warehouse/table_a/part-0.parquet");
    let driver = provider_stores();
    let driver_registry = registry();
    driver_registry.register_store(&loc_a, Arc::new(DeniedStore));

    // 1. table_a gets a transient 15s Read NotIssued.
    driver
        .install_not_issued(
            &driver_registry,
            &loc_a,
            "table_a",
            StorageAccess::Read,
            "500 transient read",
        )
        .unwrap();
    driver.set_not_issued(
        &loc_a,
        "table_a",
        StorageAccess::Read,
        Duration::from_secs(15),
    );
    assert!(driver.is_not_issued(&loc_a, "table_a", StorageAccess::Read));

    // 2. After 16s, table_b calls set_not_issued, pruning expired (table_a, Read) from `not_issued`.
    age(Duration::from_secs(16)).await;
    driver.set_not_issued(
        &loc_b,
        "table_b",
        StorageAccess::Read,
        Duration::from_secs(300),
    );
    assert!(!driver.is_not_issued(&loc_a, "table_a", StorageAccess::Read));

    // 3. table_a now gets a 400 ReadWrite NotIssued (300s TTL). It must replace the expired Read
    // route cleanly rather than overlaying onto it and creating a broken split route.
    driver
        .install_not_issued(
            &driver_registry,
            &loc_a,
            "table_a",
            StorageAccess::ReadWrite,
            "400 write unavailable",
        )
        .unwrap();
    driver.set_not_issued(
        &loc_a,
        "table_a",
        StorageAccess::ReadWrite,
        Duration::from_secs(300),
    );

    assert!(driver.is_not_issued(&loc_a, "table_a", StorageAccess::ReadWrite));
    let route_a = route_for(&driver, "table_a");
    assert_eq!(route_a.not_issued.as_deref(), Some("400 write unavailable"));
    assert_eq!(
        route_a.write_not_issued.as_deref(),
        Some("400 write unavailable")
    );

    // Negative cache stays active for the full 300s TTL (not defeated immediately), then expires.
    age(Duration::from_secs(299)).await;
    assert!(driver.is_not_issued(&loc_a, "table_a", StorageAccess::ReadWrite));
    let store_a = driver_registry.get_store(&loc_a).unwrap();
    let err = store_a.get(&file_a).await.unwrap_err().to_string();
    assert!(err.contains("400 write unavailable"), "{err}");
    assert!(!err.contains("500 transient read"), "{err}");
    // Ambient storage failure immediately invalidates the negative cache as expected.
    assert!(!driver.is_not_issued(&loc_a, "table_a", StorageAccess::ReadWrite));
}

#[tokio::test(start_paused = true)]
async fn global_not_issued_pruning_does_not_preserve_expired_write_overlay_on_reuse_or_reinstall() {
    use std::time::Duration;

    let loc_a = Url::parse("memory:///warehouse/table_a").unwrap();
    let loc_b = Url::parse("memory:///warehouse/table_b").unwrap();
    let file_a = Path::from("warehouse/table_a/part-0.parquet");
    let (catalog, _) = counting_fetch(None);
    let driver = provider_stores();
    let driver_registry = registry();
    driver_registry.register_store(&loc_a, Arc::new(DeniedStore));

    // 1. Warm vended Read + 15s Write NotIssued overlay, then expire + global prune by table_b.
    driver
        .install(
            &driver_registry,
            &loc_a,
            "table_a",
            s3_credentials("read-1", None),
            catalog.clone(),
        )
        .unwrap();
    driver
        .install_not_issued(
            &driver_registry,
            &loc_a,
            "table_a",
            StorageAccess::ReadWrite,
            "500 transient write 1",
        )
        .unwrap();
    driver.set_not_issued(
        &loc_a,
        "table_a",
        StorageAccess::ReadWrite,
        Duration::from_secs(15),
    );
    assert!(driver.is_not_issued(&loc_a, "table_a", StorageAccess::ReadWrite));

    age(Duration::from_secs(16)).await;
    driver.set_not_issued(
        &loc_b,
        "table_b",
        StorageAccess::Read,
        Duration::from_secs(300),
    );

    // 2. Compatible-route reuse (`install_all` with Read creds) must clear the expired overlay.
    let version_before = driver.routes_version();
    driver
        .install_all(
            &driver_registry,
            "table_a",
            vec![(
                loc_a.clone(),
                s3_credentials("read-1", None),
                catalog.clone(),
            )],
        )
        .unwrap();
    assert!(driver.routes_version() > version_before);
    assert_eq!(route_for(&driver, "table_a").write_not_issued, None);
    let store_a = driver_registry.get_store(&loc_a).unwrap();
    store_a.put(&file_a, "ok-after-reuse".into()).await.unwrap();

    // 3. Non-reuse `install` (Read) after global prune must also drop an expired write overlay.
    driver
        .install_not_issued(
            &driver_registry,
            &loc_a,
            "table_a",
            StorageAccess::ReadWrite,
            "500 transient write 2",
        )
        .unwrap();
    driver.set_not_issued(
        &loc_a,
        "table_a",
        StorageAccess::ReadWrite,
        Duration::from_secs(15),
    );
    age(Duration::from_secs(16)).await;
    driver.set_not_issued(
        &loc_b,
        "table_b",
        StorageAccess::Read,
        Duration::from_secs(300),
    );

    driver
        .install(
            &driver_registry,
            &loc_a,
            "table_a",
            s3_credentials("read-2", None),
            catalog.clone(),
        )
        .unwrap();
    assert_eq!(route_for(&driver, "table_a").write_not_issued, None);
    store_a
        .put(&file_a, "ok-after-install".into())
        .await
        .unwrap();

    // 4. An overlay preserved across an in-TTL `install(Read)` still retains its expiry deadline
    //    and clears once it expires and gets globally pruned.
    driver
        .install_not_issued(
            &driver_registry,
            &loc_a,
            "table_a",
            StorageAccess::ReadWrite,
            "500 transient write 3",
        )
        .unwrap();
    driver.set_not_issued(
        &loc_a,
        "table_a",
        StorageAccess::ReadWrite,
        Duration::from_secs(15),
    );
    age(Duration::from_secs(5)).await;
    driver
        .install(
            &driver_registry,
            &loc_a,
            "table_a",
            s3_credentials("read-3", None),
            catalog.clone(),
        )
        .unwrap();
    assert_eq!(
        route_for(&driver, "table_a").write_not_issued.as_deref(),
        Some("500 transient write 3")
    );

    age(Duration::from_secs(11)).await;
    driver.set_not_issued(
        &loc_b,
        "table_b",
        StorageAccess::Read,
        Duration::from_secs(300),
    );
    driver
        .install_all(
            &driver_registry,
            "table_a",
            vec![(loc_a.clone(), s3_credentials("read-3", None), catalog)],
        )
        .unwrap();
    assert_eq!(route_for(&driver, "table_a").write_not_issued, None);
}

#[track_caller]
fn assert_route_epoch(policy: &RouteCachePolicy, expected_epoch: u64) {
    assert!(
        matches!(
            policy,
            RouteCachePolicy::Scoped(RouteCacheScope::Route {
                token: RouteReadToken {
                    credential_epoch,
                    ..
                },
                ..
            }) if *credential_epoch == expected_epoch
        ),
        "expected route epoch {expected_epoch}, got {policy:?}"
    );
}

#[tokio::test(start_paused = true)]
async fn driver_on_change_storage_changed_and_worker_cold_bypass_lifecycle() {
    let location = Url::parse("memory:///warehouse/cache_iso").unwrap();
    let file_path = Path::from("warehouse/cache_iso/part-0.parquet");
    let long_expiry = now_ms() + 3_600_000;
    let (catalog, _) = counting_fetch(Some(long_expiry));
    let driver = provider_stores();
    let driver_registry = registry();

    driver
        .install(
            &driver_registry,
            &location,
            "table",
            s3_credentials("k1", Some(now_ms() + 60_000)),
            catalog.clone(),
        )
        .unwrap();
    let v1 = driver.routes().unwrap();
    assert_eq!(v1.version, 1);

    assert_route_epoch(&driver.read_route_cache_policy(&location, &file_path), 1);

    // 1. Worker starts cold (`Bypass`) before first I/O, then moves to `Scoped(epoch 1)` after I/O.
    let worker = provider_stores();
    let worker_registry = registry();
    let fetch = session_fetch(&driver);
    worker.apply_routes(&worker_registry, &v1, &fetch).unwrap();
    assert_eq!(
        worker.read_route_cache_policy(&location, &file_path),
        RouteCachePolicy::Bypass
    );
    let worker_store = worker_registry.get_store(&location).unwrap();
    let _ = worker_store.get(&file_path).await;
    let worker_policy_1 = worker.read_route_cache_policy(&location, &file_path);
    assert_route_epoch(&worker_policy_1, 1);

    // 2. Driver `fetch()` rotating k1 -> Read-1 fires `on_change`, bumping driver epoch 1 -> 2
    //    AND bumping `routes_version` so workers replace the route on the next `apply_routes`.
    age(REFRESH_INTERVAL).await;
    let req = StorageCredentialsRequest {
        token: Arc::from(v1.token.as_slice()),
        owner: "table".to_string(),
        location: location.to_string(),
        access: StorageAccess::Read,
    };
    let refreshed = driver.credentials(&req).await.unwrap();
    assert_eq!(refreshed, s3_credentials("Read-1", Some(long_expiry)));
    assert_eq!(driver.routes_version(), 2);
    assert_route_epoch(&driver.read_route_cache_policy(&location, &file_path), 2);

    let v2 = driver.routes().unwrap();
    assert_eq!(v2.version, 2);
    worker.apply_routes(&worker_registry, &v2, &fetch).unwrap();
    assert_eq!(
        worker.read_route_cache_policy(&location, &file_path),
        RouteCachePolicy::Bypass
    );
    let _ = worker_store.get(&file_path).await;
    let worker_policy_2 = worker.read_route_cache_policy(&location, &file_path);
    assert!(matches!(worker_policy_2, RouteCachePolicy::Scoped(_)));
    assert_ne!(worker_policy_2, worker_policy_1);

    // 3. `install_all` reuse with shorter-TTL different cred bumps epoch & version;
    //    with identical unexpired cred leaves epoch & version unchanged;
    //    with expired incoming cred preserves the live route (epoch & version unchanged),
    //    while an already-expired route stays in `Bypass`.
    driver
        .install_all(
            &driver_registry,
            "table",
            vec![(
                location.clone(),
                s3_credentials("shorter-ttl-key", Some(now_ms() + 900_000)),
                catalog.clone(),
            )],
        )
        .unwrap();
    assert_eq!(driver.routes_version(), 3);
    assert_route_epoch(&driver.read_route_cache_policy(&location, &file_path), 3);

    driver
        .install_all(
            &driver_registry,
            "table",
            vec![(
                location.clone(),
                s3_credentials("shorter-ttl-key", Some(now_ms() + 1_800_000)),
                catalog.clone(),
            )],
        )
        .unwrap();
    assert_eq!(driver.routes_version(), 3);

    driver
        .install_all(
            &driver_registry,
            "table",
            vec![(
                location.clone(),
                s3_credentials("expired-incoming", Some(now_ms() - 1)),
                catalog.clone(),
            )],
        )
        .unwrap();
    assert_eq!(driver.routes_version(), 3);
    assert_route_epoch(&driver.read_route_cache_policy(&location, &file_path), 3);

    driver
        .install(
            &driver_registry,
            &location,
            "table",
            s3_credentials("expired-initial", Some(now_ms() - 1)),
            catalog.clone(),
        )
        .unwrap();
    let expired_version = driver.routes_version();
    assert_eq!(
        driver.read_route_cache_policy(&location, &file_path),
        RouteCachePolicy::Bypass
    );
    driver
        .install_all(
            &driver_registry,
            "table",
            vec![(
                location.clone(),
                s3_credentials("expired-incoming-again", Some(now_ms() - 1)),
                catalog.clone(),
            )],
        )
        .unwrap();
    assert_eq!(driver.routes_version(), expired_version);
    assert_eq!(
        driver.read_route_cache_policy(&location, &file_path),
        RouteCachePolicy::Bypass
    );

    // 4. `Arc::ptr_eq` guard: a refresh completing on a superseded `SessionCredentials`
    //    must NOT bump `routes_version` of the newer route.
    driver
        .install(
            &driver_registry,
            &location,
            "table",
            s3_credentials("superseded-k", Some(now_ms() + 60_000)),
            catalog.clone(),
        )
        .unwrap();
    let old_creds = driver
        .session()
        .routes
        .values()
        .find(|r| r.location == location)
        .and_then(|r| r.credentials.clone())
        .unwrap();
    driver
        .install(
            &driver_registry,
            &location,
            "table",
            s3_credentials("replacement-k", Some(long_expiry)),
            catalog.clone(),
        )
        .unwrap();
    let version_after_replace = driver.routes_version();
    age(REFRESH_INTERVAL).await;
    let stale_refreshed = old_creds.get(StorageAccess::Read).await.unwrap();
    assert_ne!(
        stale_refreshed.credential,
        s3_credentials("superseded-k", Some(long_expiry)).credential
    );
    assert_eq!(driver.routes_version(), version_after_replace);

    // 5. `storage_changed` during refresh immediately marks `CredentialCacheState` invalidated,
    //    forcing `Bypass` even for direct path queries.
    let changed_endpoint_fetch: crate::vended::StorageCredentialFetch = Arc::new(move |_| {
        Box::pin(async move {
            Ok(TableStorageCredentials {
                credential: StorageCredential::S3 {
                    access_key_id: "new-ep-key".to_string(),
                    secret_access_key: "secret".to_string(),
                    session_token: None,
                    endpoint: Some(S3Endpoint {
                        url: "http://127.0.0.1:9999".to_string(),
                        region: Some("us-east-1".to_string()),
                        path_style_access: Some(true),
                    }),
                },
                expires_at_ms: Some(long_expiry),
                access: StorageAccess::Read,
            })
        })
    });
    driver
        .install(
            &driver_registry,
            &location,
            "table",
            s3_credentials("before-ep-change", Some(now_ms() + 60_000)),
            changed_endpoint_fetch,
        )
        .unwrap();
    assert!(matches!(
        driver.read_route_cache_policy(&location, &file_path),
        RouteCachePolicy::Scoped(_)
    ));
    age(REFRESH_INTERVAL).await;
    // `get_fresh()` triggers `fetch()`, which sees the different endpoint and marks invalidated.
    let _ = driver.credentials(&req).await;
    assert_eq!(
        driver.read_route_cache_policy(&location, &file_path),
        RouteCachePolicy::Bypass
    );
}

#[tokio::test]
async fn worker_not_issued_read_cache_policy_stays_bypass_after_draining_failure_report() {
    let location = Url::parse("memory:///warehouse/not_issued_worker").unwrap();
    let route_prefix = Path::from("warehouse/not_issued_worker");
    let parent_prefix = Path::from("warehouse");
    let file_path = Path::from("warehouse/not_issued_worker/part-0.parquet");

    let driver = provider_stores();
    let driver_registry = registry();
    driver_registry.register_store(&location, Arc::new(DeniedStore));
    driver
        .install_not_issued(
            &driver_registry,
            &location,
            "table",
            StorageAccess::Read,
            "read declined",
        )
        .unwrap();
    let v1 = driver.routes().unwrap();

    let worker = provider_stores();
    let worker_registry = registry();
    worker_registry.register_store(&location, Arc::new(DeniedStore));
    let fetch = session_fetch(&driver);
    worker.apply_routes(&worker_registry, &v1, &fetch).unwrap();

    // Before any ambient failure, the worker `NotIssued(Read)` route is scoped (epoch 0).
    assert_route_epoch(&worker.read_route_cache_policy(&location, &file_path), 0);
    assert_route_epoch(
        &worker.listing_route_cache_policy(&location, &route_prefix),
        0,
    );
    assert!(matches!(
        worker.listing_route_cache_policy(&location, &parent_prefix),
        RouteCachePolicy::Scoped(RouteCacheScope::Subtree { .. })
    ));
    assert!(worker.take_failed_not_issued_routes().is_empty());

    // An ambient access error trips both sticky `failed` and drainable `unreported`.
    let worker_store = worker_registry.get_store(&location).unwrap();
    let err = worker_store.get(&file_path).await.unwrap_err().to_string();
    assert!(err.contains("read declined"), "{err}");
    assert_eq!(
        worker.read_route_cache_policy(&location, &file_path),
        RouteCachePolicy::Bypass
    );
    assert_eq!(
        worker.listing_route_cache_policy(&location, &route_prefix),
        RouteCachePolicy::Bypass
    );
    assert_eq!(
        worker.listing_route_cache_policy(&location, &parent_prefix),
        RouteCachePolicy::Bypass
    );

    // Draining returns the failed route once, and empty on a second drain.
    let failed = worker.take_failed_not_issued_routes();
    assert_eq!(failed.len(), 1);
    assert_eq!(failed[0].owner, "table");
    assert_eq!(failed[0].location, location.to_string());
    assert_eq!(failed[0].access, StorageAccess::Read);
    assert_eq!(failed[0].version, v1.version);
    assert!(worker.take_failed_not_issued_routes().is_empty());

    // After draining, BOTH read and listing cache policies on the worker MUST remain `Bypass`,
    // matching driver/local mode until a new route version replaces this route.
    assert_eq!(
        worker.read_route_cache_policy(&location, &file_path),
        RouteCachePolicy::Bypass
    );
    assert_eq!(
        worker.listing_route_cache_policy(&location, &route_prefix),
        RouteCachePolicy::Bypass
    );
    assert_eq!(
        worker.listing_route_cache_policy(&location, &parent_prefix),
        RouteCachePolicy::Bypass
    );

    assert!(driver.invalidate_not_issued_routes(&failed));
    assert_eq!(
        driver.read_route_cache_policy(&location, &file_path),
        RouteCachePolicy::Bypass
    );
    assert_eq!(
        driver.listing_route_cache_policy(&location, &route_prefix),
        RouteCachePolicy::Bypass
    );

    // Another ambient access error on the same route re-arms reporting while staying `Bypass`.
    assert!(worker_store.get(&file_path).await.is_err());
    assert_eq!(worker.take_failed_not_issued_routes(), failed);
    assert!(worker.take_failed_not_issued_routes().is_empty());
    assert_eq!(
        worker.read_route_cache_policy(&location, &file_path),
        RouteCachePolicy::Bypass
    );
    assert_eq!(
        worker.listing_route_cache_policy(&location, &route_prefix),
        RouteCachePolicy::Bypass
    );

    // Replacing the route with a newer version resets the worker route back to `Scoped(epoch 0)`.
    driver
        .install_not_issued(
            &driver_registry,
            &location,
            "table",
            StorageAccess::Read,
            "read declined v2",
        )
        .unwrap();
    let v2 = driver.routes().unwrap();
    assert!(v2.version > v1.version);
    worker.apply_routes(&worker_registry, &v2, &fetch).unwrap();
    assert_route_epoch(&worker.read_route_cache_policy(&location, &file_path), 0);
    assert_route_epoch(
        &worker.listing_route_cache_policy(&location, &route_prefix),
        0,
    );
    assert!(matches!(
        worker.listing_route_cache_policy(&location, &parent_prefix),
        RouteCachePolicy::Scoped(RouteCacheScope::Subtree { .. })
    ));

    // A write failure on the same cold single-direction `NotIssued(Read)` worker route also
    // drains once via `Read` while keeping read and listing policies in sticky `Bypass`.
    assert!(worker_store.put(&file_path, "x".into()).await.is_err());
    let write_tripped = worker.take_failed_not_issued_routes();
    assert_eq!(write_tripped.len(), 1);
    assert_eq!(write_tripped[0].access, StorageAccess::Read);
    assert_eq!(write_tripped[0].version, v2.version);
    assert!(worker.take_failed_not_issued_routes().is_empty());
    assert_eq!(
        worker.read_route_cache_policy(&location, &file_path),
        RouteCachePolicy::Bypass
    );
    assert_eq!(
        worker.listing_route_cache_policy(&location, &route_prefix),
        RouteCachePolicy::Bypass
    );
    assert_eq!(
        worker.listing_route_cache_policy(&location, &parent_prefix),
        RouteCachePolicy::Bypass
    );

    // Overlaying `ReadWrite` `NotIssued` produces a split `NotIssued` route on the worker;
    // draining a read failure must likewise keep read and listing cache policies in `Bypass`.
    driver
        .install_not_issued(
            &driver_registry,
            &location,
            "table",
            StorageAccess::ReadWrite,
            "write declined",
        )
        .unwrap();
    let v3 = driver.routes().unwrap();
    assert!(v3.version > v2.version);
    worker.apply_routes(&worker_registry, &v3, &fetch).unwrap();
    assert_route_epoch(&worker.read_route_cache_policy(&location, &file_path), 0);
    assert!(worker_store.get(&file_path).await.is_err());
    let split_failed = worker.take_failed_not_issued_routes();
    assert_eq!(split_failed.len(), 1);
    assert_eq!(split_failed[0].access, StorageAccess::Read);
    assert_eq!(split_failed[0].version, v3.version);
    assert!(worker.take_failed_not_issued_routes().is_empty());
    assert_eq!(
        worker.read_route_cache_policy(&location, &file_path),
        RouteCachePolicy::Bypass
    );
    assert_eq!(
        worker.listing_route_cache_policy(&location, &route_prefix),
        RouteCachePolicy::Bypass
    );
    assert_eq!(
        worker.listing_route_cache_policy(&location, &parent_prefix),
        RouteCachePolicy::Bypass
    );
}
