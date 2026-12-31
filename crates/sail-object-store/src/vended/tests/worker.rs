// SPDX-License-Identifier: Apache-2.0

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use datafusion::execution::object_store::ObjectStoreRegistry;
use futures::StreamExt;
use object_store::memory::InMemory;
use object_store::path::Path;
use object_store::{ObjectStore, ObjectStoreExt};
use sail_common_datafusion::catalog::{
    S3Endpoint, StorageAccess, StorageCredential, TableStorageCredentials,
};
use url::Url;

use super::{
    age, counting_fetch, now_ms, owner, provider_stores, provider_stores_with_factory,
    s3_credentials, session_fetch,
};
use crate::vended::VendedObjectStores;
use crate::vended::credentials::{FAILURE_BACKOFF, FETCH_TIMEOUT, REFRESH_INTERVAL};
use crate::vended::routing::{RouteCachePolicy, RouteCacheScope, RouteReadToken};
use crate::vended::types::{
    FailedNotIssuedRoute, ScopedRouteInstall, SessionStorageCredentialFetch,
    StorageCredentialFetch, StorageCredentialsError, StorageCredentialsRequest, StorageRoute,
    StorageRouteMode, StorageRouteTarget, StorageRoutes, TableOwnerKey, VendedStoreFactory,
};

fn target_of(raw: &str) -> (Url, StorageRouteTarget) {
    let url = Url::parse(raw).unwrap();
    let target = StorageRouteTarget::from_url(&url).unwrap();
    (url, target)
}

fn install_one(
    stores: &VendedObjectStores,
    owner: &TableOwnerKey,
    target: &StorageRouteTarget,
    initial: TableStorageCredentials,
    fetch: StorageCredentialFetch,
) -> u64 {
    stores
        .install_all(
            owner,
            vec![ScopedRouteInstall::new(target.clone(), initial, fetch)],
        )
        .unwrap()
}

fn azure_sas(token: &str) -> TableStorageCredentials {
    TableStorageCredentials {
        credential: StorageCredential::AzureSas {
            token: format!("sig={token}"),
        },
        expires_at_ms: None,
        access: StorageAccess::Read,
    }
}

#[tokio::test]
async fn onelake_sas_alias_requires_an_unambiguous_workspace_and_storage_host() {
    let (driver, _) = provider_stores();
    for location in [
        "https://onelake.dfs.fabric.microsoft.com/",
        "https://onelake.blob.fabric.microsoft.com/ws%5Cother/lh/t",
        "https://ws@onelake.blob.fabric.microsoft.com/ws/lh/t",
        "https://ws.invalid.dfs.fabric.microsoft.com/ws/lh/t",
        "abfss://onelake.dfs.fabric.microsoft.com/lh/t",
        "abfss://ws%2Fother@onelake.dfs.fabric.microsoft.com/lh/t",
        "abfss://ws%5Cother@onelake.dfs.fabric.microsoft.com/lh/t",
        "abfss://ws@onelake.dfs.fabric.microsoft.com:8443/lh/t",
        "abfss://ws@account.dfs.core.windows.net/lh/t",
    ] {
        let (_, target) = target_of(location);
        install_one(
            &driver,
            &owner("items"),
            &target,
            azure_sas("root"),
            counting_fetch(None).0,
        );
        assert_eq!(driver.routes().unwrap().routes.len(), 1, "{location}");
    }
}

#[tokio::test]
async fn onelake_sas_routes_cover_equivalent_manifest_paths_on_workers() {
    fn target(location: &str) -> StorageRouteTarget {
        let url = Url::parse(location).unwrap();
        let path = crate::iceberg_url_to_object_path(&url).unwrap();
        StorageRouteTarget::from_url_and_prefix(&url, path).unwrap()
    }
    let abfs = "abfss://My%20WS%40%3A%2520%26%2B@onelake.dfs.fabric.microsoft.com/lh/Tables/t%3D1";
    let https = "https://onelake.dfs.fabric.microsoft.com/My%20WS@:%2520&+/lh/Tables/t%3D1";
    let abfs_blob =
        "abfss://My%20WS%40%3A%2520%26%2B@onelake.blob.fabric.microsoft.com/lh/Tables/t%3D1";
    let https_blob = "https://onelake.blob.fabric.microsoft.com/My%20WS@:%2520&+/lh/Tables/t%3D1";
    let raw_abfs = abfs.replace("%26%2B", "&+");
    let wasb = abfs.replace("abfss:", "wasbs:");
    let wasb_blob = abfs_blob.replace("abfss:", "wasbs:");
    for root in [abfs, https_blob, &wasb_blob] {
        let (driver, _) = provider_stores();
        let (worker, _) = provider_stores();
        let table = owner("items");
        let fetch: StorageCredentialFetch =
            Arc::new(|_| Box::pin(async { Ok(azure_sas("fresh")) }));
        let expired = TableStorageCredentials {
            expires_at_ms: Some(0),
            ..azure_sas("expired")
        };
        driver
            .install_all(
                &table,
                vec![
                    ScopedRouteInstall::new(target(root), expired, Arc::clone(&fetch)),
                    ScopedRouteInstall::new(
                        target(&format!("{root}/private")),
                        azure_sas("child"),
                        fetch,
                    ),
                ],
            )
            .unwrap();
        let routes = driver.routes().unwrap();
        assert_eq!(routes.routes.len(), 12);
        worker
            .apply_routes(&routes, &session_fetch(&driver))
            .unwrap();
        let request = |location: &str| StorageCredentialsRequest {
            token: Arc::from(routes.token.as_slice()),
            owner: table.clone(),
            target: target(location),
            access: StorageAccess::Read,
        };
        for alias in [
            abfs, &raw_abfs, https, abfs_blob, https_blob, &wasb, &wasb_blob,
        ] {
            assert!(worker.contains_access(&table, &target(alias), StorageAccess::Read));
            for (path, expected) in [("data/a.parquet", "fresh"), ("private/a.parquet", "child")] {
                let file = format!("{alias}/{path}");
                assert_eq!(
                    driver.credentials(&request(&file)).await.unwrap(),
                    azure_sas(expected)
                );
            }
            for other in [
                alias.replace("onelake.", "other."),
                alias.replace("My%20WS", "other"),
                alias.replace("t%3D1", "t=1"),
                format!("{alias}0"),
            ] {
                assert!(matches!(
                    driver.credentials(&request(&other)).await,
                    Err(StorageCredentialsError::Unavailable(_))
                ));
            }
        }
    }
}

#[tokio::test]
async fn onelake_sas_routes_prefer_explicit_then_same_host_credentials() {
    let (driver, _) = provider_stores();
    let table = owner("items");
    let (_, dfs) = target_of("abfss://ws@item.z28.dfs.fabric.microsoft.com/lh/t");
    let (_, blob) = target_of("https://item.z28.blob.fabric.microsoft.com/ws/lh/t");
    let (_, dfs_https) = target_of("https://item.z28.dfs.fabric.microsoft.com/ws/lh/t");
    let (_, blob_abfs) = target_of("abfss://ws@item.z28.blob.fabric.microsoft.com/lh/t");
    let fetch = counting_fetch(None).0;
    driver
        .install_all(
            &table,
            vec![
                ScopedRouteInstall::default_store(blob_abfs.clone()),
                ScopedRouteInstall::new(dfs.clone(), azure_sas("dfs"), Arc::clone(&fetch)),
                ScopedRouteInstall::new(blob.clone(), azure_sas("blob"), fetch),
            ],
        )
        .unwrap();
    let routes = driver.routes().unwrap();
    assert_eq!(routes.routes.len(), 6);
    assert!(
        routes
            .routes
            .iter()
            .any(|route| route.target == blob_abfs && route.mode == StorageRouteMode::DefaultStore)
    );
    for (target, expected) in [(dfs, "dfs"), (blob, "blob"), (dfs_https, "dfs")] {
        let request = StorageCredentialsRequest {
            token: Arc::from(routes.token.as_slice()),
            owner: table.clone(),
            target,
            access: StorageAccess::Read,
        };
        assert_eq!(
            driver.credentials(&request).await.unwrap(),
            azure_sas(expected)
        );
    }
}

#[tokio::test]
async fn storage_credentials_are_only_given_to_the_workers_of_the_session() {
    let (_, location_target) = target_of("memory:///warehouse/items");
    let (_, other_target) = target_of("memory:///warehouse/other");
    let table_owner = owner("table");
    let other_owner = owner("other");
    let (catalog, catalog_requests) = counting_fetch(None);
    let (session, _session_registry) = provider_stores();
    install_one(
        &session,
        &table_owner,
        &location_target,
        s3_credentials("initial", None),
        catalog.clone(),
    );
    let routes = session.routes().unwrap();
    let request = StorageCredentialsRequest {
        token: Arc::from(routes.token.as_slice()),
        owner: table_owner.clone(),
        target: location_target.clone(),
        access: StorageAccess::Read,
    };
    let credentials = session.credentials(&request).await.unwrap();
    assert_eq!(credentials, s3_credentials("initial", None));

    // Another session has the same table, and its workers have another token.
    let (other, _other_registry) = provider_stores();
    install_one(
        &other,
        &table_owner,
        &location_target,
        s3_credentials("other", None),
        catalog,
    );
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
    for (req_owner, req_target) in [
        (other_owner, location_target.clone()),
        (table_owner.clone(), other_target),
    ] {
        let request = StorageCredentialsRequest {
            owner: req_owner,
            target: req_target,
            ..request.clone()
        };
        assert!(matches!(
            session.credentials(&request).await,
            Err(StorageCredentialsError::Unavailable(_))
        ));
    }

    // The credentials are not given after the table is dropped.
    session.remove(&table_owner);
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
    let (items, items_target) = target_of("memory:///warehouse/items");
    let (new_valid, new_valid_target) = target_of("memory:///warehouse/new_valid");
    let (_, bad_target) = target_of("unsupported-scheme://bucket/path");
    let items_file = Path::from("warehouse/items/part-0");
    let new_valid_file = Path::from("warehouse/new_valid/part-0");
    let table_owner = owner("table");
    let ok_owner = owner("ok");
    let bad_owner = owner("bad");
    let new_owner = owner("new_owner");
    let (catalog, _) = counting_fetch(None);
    let (session, _session_registry) = provider_stores();
    install_one(
        &session,
        &table_owner,
        &items_target,
        s3_credentials("k", None),
        catalog,
    );
    let first = session.routes().unwrap();
    let fetch = session_fetch(&session);

    let (worker, _worker_registry) = provider_stores();

    // Empty token is rejected on an unbound worker and leaves token/version unset.
    let empty_token = StorageRoutes {
        version: 1,
        token: Vec::new(),
        routes: first.routes.clone(),
    };
    assert!(worker.apply_routes(&empty_token, &fetch).is_err());
    assert!(worker.session().token.is_none());
    assert_eq!(worker.routes_version(), 0);
    assert!(worker.take_failed_not_issued_routes().is_none());

    // A partial failure on an unbound worker leaves token/version unset (also proven below by
    // binding successfully to `first.token`, which differs from `other_token`).
    let other_token = vec![9u8; 32];
    assert_ne!(other_token, first.token);
    let initial_partial = StorageRoutes {
        version: 1,
        token: other_token,
        routes: vec![
            StorageRoute {
                owner: ok_owner,
                target: new_valid_target.clone(),
                version: 1,
                mode: StorageRouteMode::Vended,
            },
            StorageRoute {
                owner: bad_owner.clone(),
                target: bad_target.clone(),
                version: 1,
                mode: StorageRouteMode::Vended,
            },
        ],
    };
    assert!(worker.apply_routes(&initial_partial, &fetch).is_err());
    assert!(worker.session().token.is_none());
    assert_eq!(worker.routes_version(), 0);
    assert!(worker.session().routes.is_empty());
    assert_eq!(
        worker.read_route_cache_policy(&new_valid, &new_valid_file),
        RouteCachePolicy::Ambient
    );

    // Bind the worker to v1 with `first.token` (succeeds only if `initial_partial` left token unset).
    worker.apply_routes(&first, &fetch).unwrap();
    assert_eq!(worker.routes_version(), 1);
    assert_eq!(worker.session().routes.len(), 1);
    assert!(
        worker
            .session()
            .routes
            .contains_key(&(table_owner.clone(), items_target.canonical_place()))
    );
    // Cold worker vended route starts in `Bypass` rather than `Ambient`.
    assert_eq!(
        worker.read_route_cache_policy(&items, &items_file),
        RouteCachePolicy::Bypass
    );

    // Apply v2 that removes `items`, adds valid `new_valid`, and fails on route #2
    // during `get_store` resolution: v1 must remain 100% intact and `new_valid` must not appear.
    let partial_v2 = StorageRoutes {
        version: 2,
        token: first.token.clone(),
        routes: vec![
            StorageRoute {
                owner: new_owner.clone(),
                target: new_valid_target.clone(),
                version: 2,
                mode: StorageRouteMode::Vended,
            },
            StorageRoute {
                owner: bad_owner,
                target: bad_target,
                version: 2,
                mode: StorageRouteMode::Vended,
            },
        ],
    };
    assert!(worker.apply_routes(&partial_v2, &fetch).is_err());
    assert_eq!(worker.routes_version(), 1);
    assert_eq!(worker.session().routes.len(), 1);
    assert!(
        worker
            .session()
            .routes
            .contains_key(&(table_owner, items_target.canonical_place()))
    );
    assert!(
        !worker
            .session()
            .routes
            .contains_key(&(new_owner, new_valid_target.canonical_place()))
    );
    assert_eq!(
        worker.read_route_cache_policy(&items, &items_file),
        RouteCachePolicy::Bypass
    );
    assert_eq!(
        worker.read_route_cache_policy(&new_valid, &new_valid_file),
        RouteCachePolicy::Ambient
    );
}

/// The driver does not answer the request of a worker for storage credentials.
#[tokio::test(start_paused = true)]
async fn workers_do_not_wait_for_a_session_that_does_not_answer() {
    let (location, location_target) = target_of("memory:///warehouse/items");
    let path = Path::from("warehouse/items/part-0");
    let table_owner = owner("table");
    let (catalog, _) = counting_fetch(None);
    let (session, _session_registry) = provider_stores();
    install_one(
        &session,
        &table_owner,
        &location_target,
        s3_credentials("k", None),
        catalog,
    );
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
    let (worker, worker_registry) = provider_stores();
    worker
        .apply_routes(&session.routes().unwrap(), &fetch)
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
    let (location, location_target) = target_of("memory:///warehouse/split");
    let file_path = Path::from("warehouse/split/part-0.parquet");
    let table = owner("table");
    let (driver, driver_registry) = provider_stores();
    driver_registry.register_store(&location, Arc::new(DeniedStore));

    // 1. Cold ReadWrite declined (300s TTL) + fallback Read transient failure (15s FAILED_TTL).
    driver
        .install_split_not_issued(
            &table,
            location_target.clone(),
            "read transient 503".to_string(),
            Some(Duration::from_secs(15)),
            "write forbidden".to_string(),
            Some(Duration::from_secs(300)),
        )
        .unwrap();
    assert_eq!(
        route_for(&driver, &table).mode,
        StorageRouteMode::SplitNotIssued {
            read_reason: "read transient 503".to_string(),
            write_reason: "write forbidden".to_string(),
        }
    );
    assert!(driver.is_not_issued(&table, &location_target, StorageAccess::Read));
    assert!(driver.is_not_issued(&table, &location_target, StorageAccess::ReadWrite));

    // Once the 15s Read TTL expires, ReadWrite must also retry instead of staying locked out for 300s.
    age(Duration::from_secs(16)).await;
    assert!(!driver.is_not_issued(&table, &location_target, StorageAccess::Read));
    assert!(!driver.is_not_issued(&table, &location_target, StorageAccess::ReadWrite));

    // 2. Re-install split NotIssued with long TTL on both sides and propagate to a worker.
    driver
        .install_split_not_issued(
            &table,
            location_target.clone(),
            "read forbidden".to_string(),
            Some(Duration::from_secs(300)),
            "write forbidden".to_string(),
            Some(Duration::from_secs(300)),
        )
        .unwrap();
    assert!(driver.is_not_issued(&table, &location_target, StorageAccess::Read));
    assert!(driver.is_not_issued(&table, &location_target, StorageAccess::ReadWrite));

    let (worker, worker_registry) = provider_stores();
    worker_registry.register_store(&location, Arc::new(DeniedStore));
    let fetch = session_fetch(&driver);
    worker
        .apply_routes(&driver.routes().unwrap(), &fetch)
        .unwrap();

    // A worker read-phase 403 trips Read NotIssued; draining and invalidating on the driver must
    // invalidate BOTH Read and ReadWrite negative caches on the split NotIssued route.
    let worker_store = worker_registry.get_store(&location).unwrap();
    assert!(worker_store.get(&file_path).await.is_err());
    let (token, failed) = worker.take_failed_not_issued_routes().unwrap();
    assert_eq!(failed.len(), 1);
    assert_eq!(failed[0].access, StorageAccess::Read);
    driver
        .invalidate_not_issued_routes(&token, &failed)
        .unwrap();
    assert!(!driver.is_not_issued(&table, &location_target, StorageAccess::Read));
    assert!(!driver.is_not_issued(&table, &location_target, StorageAccess::ReadWrite));

    // 3. On a local split NotIssued route, a local read 403 also unblocks ReadWrite retries.
    driver
        .install_split_not_issued(
            &table,
            location_target.clone(),
            "read forbidden".to_string(),
            Some(Duration::from_secs(300)),
            "write forbidden".to_string(),
            Some(Duration::from_secs(300)),
        )
        .unwrap();
    assert!(driver.is_not_issued(&table, &location_target, StorageAccess::ReadWrite));
    let driver_store = driver_registry.get_store(&location).unwrap();
    assert!(driver_store.get(&file_path).await.is_err());
    assert!(!driver.is_not_issued(&table, &location_target, StorageAccess::Read));
    assert!(!driver.is_not_issued(&table, &location_target, StorageAccess::ReadWrite));

    // 4. Warm vended Read + ambient Write NotIssued must preserve warm Read on Write failure.
    let (catalog, _) = counting_fetch(None);
    driver
        .install_read_with_write_not_issued(
            &table,
            ScopedRouteInstall::new(
                location_target.clone(),
                s3_credentials("warm-read", None),
                catalog,
            ),
            "write forbidden".to_string(),
            Some(Duration::from_secs(300)),
        )
        .unwrap();
    assert_eq!(
        route_for(&driver, &table).mode,
        StorageRouteMode::VendedReadWriteNotIssued {
            write_reason: "write forbidden".to_string(),
        }
    );
    let routes = driver.routes().unwrap();
    worker.apply_routes(&routes, &fetch).unwrap();
    let worker_store = worker_registry.get_store(&location).unwrap();
    assert!(worker_store.put(&file_path, "x".into()).await.is_err());
    let (write_token, write_failed) = worker.take_failed_not_issued_routes().unwrap();
    assert_eq!(write_failed.len(), 1);
    assert_eq!(write_failed[0].access, StorageAccess::ReadWrite);
    driver
        .invalidate_not_issued_routes(&write_token, &write_failed)
        .unwrap();
    assert!(!driver.is_not_issued(&table, &location_target, StorageAccess::ReadWrite));
    assert!(driver.contains_access(&table, &location_target, StorageAccess::Read));
}

fn route_for(stores: &VendedObjectStores, owner: &TableOwnerKey) -> StorageRoute {
    stores
        .routes()
        .unwrap()
        .routes
        .iter()
        .find(|r| &r.owner == owner)
        .cloned()
        .unwrap()
}

#[tokio::test(start_paused = true)]
async fn global_not_issued_pruning_does_not_revive_expired_read_into_broken_split_route() {
    let (loc_a, target_a) = target_of("memory:///warehouse/table_a");
    let (_, target_b) = target_of("memory:///warehouse/table_b");
    let file_a = Path::from("warehouse/table_a/part-0.parquet");
    let owner_a = owner("table_a");
    let owner_b = owner("table_b");
    let (driver, driver_registry) = provider_stores();
    driver_registry.register_store(&loc_a, Arc::new(DeniedStore));

    // 1. table_a gets a transient 15s Read NotIssued.
    driver
        .install_not_issued(
            &owner_a,
            target_a.clone(),
            StorageAccess::Read,
            "500 transient read".to_string(),
            Some(Duration::from_secs(15)),
        )
        .unwrap();
    assert!(driver.is_not_issued(&owner_a, &target_a, StorageAccess::Read));

    // 2. After 16s, table_a's Read TTL has expired (and table_b installs its own route).
    age(Duration::from_secs(16)).await;
    driver
        .install_not_issued(
            &owner_b,
            target_b,
            StorageAccess::Read,
            "other table".to_string(),
            Some(Duration::from_secs(300)),
        )
        .unwrap();
    assert!(!driver.is_not_issued(&owner_a, &target_a, StorageAccess::Read));

    // 3. table_a now gets a 400 ReadWrite NotIssued (300s TTL). It must replace the expired Read
    //    route cleanly rather than overlaying onto it and creating a broken split route.
    driver
        .install_not_issued(
            &owner_a,
            target_a.clone(),
            StorageAccess::ReadWrite,
            "400 write unavailable".to_string(),
            Some(Duration::from_secs(300)),
        )
        .unwrap();

    assert!(driver.is_not_issued(&owner_a, &target_a, StorageAccess::ReadWrite));
    let route_a = route_for(&driver, &owner_a);
    assert_eq!(
        route_a.mode,
        StorageRouteMode::NotIssued {
            access: StorageAccess::ReadWrite,
            reason: "400 write unavailable".to_string(),
        }
    );

    // Negative cache stays active for the full 300s TTL (not defeated immediately), then fails
    // with the ReadWrite reason and invalidates on ambient access error.
    age(Duration::from_secs(299)).await;
    assert!(driver.is_not_issued(&owner_a, &target_a, StorageAccess::ReadWrite));
    let store_a = driver_registry.get_store(&loc_a).unwrap();
    let err = store_a.get(&file_a).await.unwrap_err().to_string();
    assert!(err.contains("400 write unavailable"), "{err}");
    assert!(!err.contains("500 transient read"), "{err}");
    // Ambient storage failure immediately invalidates the negative cache as expected.
    assert!(!driver.is_not_issued(&owner_a, &target_a, StorageAccess::ReadWrite));
}

#[tokio::test(start_paused = true)]
async fn global_not_issued_pruning_does_not_preserve_expired_write_overlay_on_reuse_or_reinstall() {
    let (loc_a, target_a) = target_of("memory:///warehouse/table_a");
    let (_, target_b) = target_of("memory:///warehouse/table_b");
    let file_a = Path::from("warehouse/table_a/part-0.parquet");
    let owner_a = owner("table_a");
    let owner_b = owner("table_b");
    let (catalog, _) = counting_fetch(None);
    let (driver, driver_registry) = provider_stores();
    driver_registry.register_store(&loc_a, Arc::new(DeniedStore));

    // 1. Warm vended Read + 15s Write NotIssued overlay, then expire.
    install_one(
        &driver,
        &owner_a,
        &target_a,
        s3_credentials("read-1", None),
        catalog.clone(),
    );
    driver
        .install_not_issued(
            &owner_a,
            target_a.clone(),
            StorageAccess::ReadWrite,
            "500 transient write 1".to_string(),
            Some(Duration::from_secs(15)),
        )
        .unwrap();
    assert!(driver.is_not_issued(&owner_a, &target_a, StorageAccess::ReadWrite));

    age(Duration::from_secs(16)).await;
    driver
        .install_not_issued(
            &owner_b,
            target_b.clone(),
            StorageAccess::Read,
            "other table".to_string(),
            Some(Duration::from_secs(300)),
        )
        .unwrap();

    // 2. Compatible-route reuse (`install_all` with Read creds) must clear the expired overlay.
    let version_before = driver.routes_version();
    install_one(
        &driver,
        &owner_a,
        &target_a,
        s3_credentials("read-1", None),
        catalog.clone(),
    );
    assert!(driver.routes_version() > version_before);
    assert_eq!(route_for(&driver, &owner_a).mode, StorageRouteMode::Vended);
    let store_a = driver_registry.get_store(&loc_a).unwrap();
    store_a.put(&file_a, "ok-after-reuse".into()).await.unwrap();

    // 3. Reinstall with rotated Read credentials after expiry must also drop an expired write overlay.
    driver
        .install_not_issued(
            &owner_a,
            target_a.clone(),
            StorageAccess::ReadWrite,
            "500 transient write 2".to_string(),
            Some(Duration::from_secs(15)),
        )
        .unwrap();
    age(Duration::from_secs(16)).await;
    driver
        .install_not_issued(
            &owner_b,
            target_b.clone(),
            StorageAccess::Read,
            "other table".to_string(),
            Some(Duration::from_secs(300)),
        )
        .unwrap();

    install_one(
        &driver,
        &owner_a,
        &target_a,
        s3_credentials("read-2", None),
        catalog.clone(),
    );
    assert_eq!(route_for(&driver, &owner_a).mode, StorageRouteMode::Vended);
    store_a
        .put(&file_a, "ok-after-install".into())
        .await
        .unwrap();

    // 4. An overlay preserved across an in-TTL `install_all(Read)` still retains its expiry deadline
    //    and clears once it expires.
    driver
        .install_not_issued(
            &owner_a,
            target_a.clone(),
            StorageAccess::ReadWrite,
            "500 transient write 3".to_string(),
            Some(Duration::from_secs(15)),
        )
        .unwrap();
    age(Duration::from_secs(5)).await;
    install_one(
        &driver,
        &owner_a,
        &target_a,
        s3_credentials("read-3", None),
        catalog.clone(),
    );
    assert_eq!(
        route_for(&driver, &owner_a).mode,
        StorageRouteMode::VendedReadWriteNotIssued {
            write_reason: "500 transient write 3".to_string(),
        }
    );

    age(Duration::from_secs(11)).await;
    driver
        .install_not_issued(
            &owner_b,
            target_b,
            StorageAccess::Read,
            "other table".to_string(),
            Some(Duration::from_secs(300)),
        )
        .unwrap();
    install_one(
        &driver,
        &owner_a,
        &target_a,
        s3_credentials("read-3", None),
        catalog,
    );
    assert_eq!(route_for(&driver, &owner_a).mode, StorageRouteMode::Vended);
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
    let (location, location_target) = target_of("memory:///warehouse/cache_iso");
    let file_path = Path::from("warehouse/cache_iso/part-0.parquet");
    let table = owner("table");
    let long_expiry = now_ms() + 3_600_000;
    let (catalog, _) = counting_fetch(Some(long_expiry));

    let captured_fetches: Arc<Mutex<Vec<StorageCredentialFetch>>> =
        Arc::new(Mutex::new(Vec::new()));
    let factory: VendedStoreFactory = {
        let captured = Arc::clone(&captured_fetches);
        Arc::new(move |request| {
            if request.access == StorageAccess::Read {
                captured.lock().unwrap().push(Arc::clone(&request.fetch));
            }
            Ok(Arc::new(InMemory::new()) as Arc<dyn ObjectStore>)
        })
    };
    let (driver, _driver_registry) = provider_stores_with_factory(factory);

    install_one(
        &driver,
        &table,
        &location_target,
        s3_credentials("k1", Some(now_ms() + 60_000)),
        catalog.clone(),
    );
    let v1 = driver.routes().unwrap();
    assert_eq!(v1.version, 1);

    assert_route_epoch(&driver.read_route_cache_policy(&location, &file_path), 1);

    // 1. Worker starts cold (`Bypass`) before first I/O, then moves to `Scoped(epoch 1)` after I/O.
    let (worker, worker_registry) = provider_stores();
    let fetch = session_fetch(&driver);
    worker.apply_routes(&v1, &fetch).unwrap();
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
        owner: table.clone(),
        target: location_target.clone(),
        access: StorageAccess::Read,
    };
    let refreshed = driver.credentials(&req).await.unwrap();
    assert_eq!(refreshed, s3_credentials("Read-1", Some(long_expiry)));
    assert_eq!(driver.routes_version(), 2);
    assert_route_epoch(&driver.read_route_cache_policy(&location, &file_path), 2);

    let v2 = driver.routes().unwrap();
    assert_eq!(v2.version, 2);
    worker.apply_routes(&v2, &fetch).unwrap();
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
    install_one(
        &driver,
        &table,
        &location_target,
        s3_credentials("shorter-ttl-key", Some(now_ms() + 900_000)),
        catalog.clone(),
    );
    assert_eq!(driver.routes_version(), 3);
    assert_route_epoch(&driver.read_route_cache_policy(&location, &file_path), 3);

    install_one(
        &driver,
        &table,
        &location_target,
        s3_credentials("shorter-ttl-key", Some(now_ms() + 1_800_000)),
        catalog.clone(),
    );
    assert_eq!(driver.routes_version(), 3);

    install_one(
        &driver,
        &table,
        &location_target,
        s3_credentials("expired-incoming", Some(now_ms() - 1)),
        catalog.clone(),
    );
    assert_eq!(driver.routes_version(), 3);
    assert_route_epoch(&driver.read_route_cache_policy(&location, &file_path), 3);

    driver.remove(&table);
    install_one(
        &driver,
        &table,
        &location_target,
        s3_credentials("expired-initial", Some(now_ms() - 1)),
        catalog.clone(),
    );
    let expired_version = driver.routes_version();
    assert_eq!(
        driver.read_route_cache_policy(&location, &file_path),
        RouteCachePolicy::Bypass
    );
    install_one(
        &driver,
        &table,
        &location_target,
        s3_credentials("expired-incoming-again", Some(now_ms() - 1)),
        catalog.clone(),
    );
    assert_eq!(driver.routes_version(), expired_version);
    assert_eq!(
        driver.read_route_cache_policy(&location, &file_path),
        RouteCachePolicy::Bypass
    );

    // 4. `Arc::ptr_eq` guard: a refresh completing on a superseded `SessionCredentials`
    //    must NOT bump `routes_version` of the newer route.
    driver.remove(&table);
    captured_fetches.lock().unwrap().clear();
    install_one(
        &driver,
        &table,
        &location_target,
        s3_credentials("superseded-k", Some(now_ms() + 60_000)),
        catalog.clone(),
    );
    let old_fetch = captured_fetches.lock().unwrap().pop().unwrap();
    driver.remove(&table);
    install_one(
        &driver,
        &table,
        &location_target,
        s3_credentials("replacement-k", Some(long_expiry)),
        catalog,
    );
    let version_after_replace = driver.routes_version();
    age(REFRESH_INTERVAL).await;
    let stale_refreshed = old_fetch(StorageAccess::Read).await.unwrap();
    assert_ne!(
        stale_refreshed.credential,
        s3_credentials("superseded-k", Some(long_expiry)).credential
    );
    assert_eq!(driver.routes_version(), version_after_replace);

    // 5. `storage_changed` during refresh immediately marks `CredentialCacheState` invalidated,
    //    forcing `Bypass` even for direct path queries.
    let changed_endpoint_fetch: StorageCredentialFetch = Arc::new(move |_| {
        Box::pin(async move {
            Ok(TableStorageCredentials {
                credential: StorageCredential::S3 {
                    access_key_id: "new-ep-key".to_string(),
                    secret_access_key: "secret".to_string(),
                    session_token: None,
                    endpoint: Some(S3Endpoint {
                        url: Some("http://127.0.0.1:9999".to_string()),
                        region: Some("us-east-1".to_string()),
                        path_style_access: Some(true),
                    }),
                },
                expires_at_ms: Some(long_expiry),
                access: StorageAccess::Read,
            })
        })
    });
    driver.remove(&table);
    install_one(
        &driver,
        &table,
        &location_target,
        s3_credentials("before-ep-change", Some(now_ms() + 60_000)),
        changed_endpoint_fetch,
    );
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
    let (location, route_target) = target_of("memory:///warehouse/not_issued_worker");
    let route_prefix = Path::from("warehouse/not_issued_worker");
    let parent_prefix = Path::from("warehouse");
    let file_path = Path::from("warehouse/not_issued_worker/part-0.parquet");
    let table = owner("table");

    let (driver, driver_registry) = provider_stores();
    driver_registry.register_store(&location, Arc::new(DeniedStore));
    driver
        .install_not_issued(
            &table,
            route_target.clone(),
            StorageAccess::Read,
            "read declined".to_string(),
            None,
        )
        .unwrap();
    let v1 = driver.routes().unwrap();

    let (worker, worker_registry) = provider_stores();
    worker_registry.register_store(&location, Arc::new(DeniedStore));
    let fetch = session_fetch(&driver);
    worker.apply_routes(&v1, &fetch).unwrap();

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
    assert!(worker.take_failed_not_issued_routes().is_none());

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

    // Draining returns `(token, failed)` once, and `None` on a second drain.
    let (token, failed) = worker.take_failed_not_issued_routes().unwrap();
    assert_eq!(token.as_ref(), v1.token.as_slice());
    assert_eq!(failed.len(), 1);
    assert_eq!(failed[0].owner, table);
    assert_eq!(failed[0].target, route_target);
    assert_eq!(failed[0].access, StorageAccess::Read);
    assert_eq!(failed[0].version, v1.version);
    assert!(worker.take_failed_not_issued_routes().is_none());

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

    driver
        .invalidate_not_issued_routes(&token, &failed)
        .unwrap();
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
    let (token2, failed2) = worker.take_failed_not_issued_routes().unwrap();
    assert_eq!(token2.as_ref(), v1.token.as_slice());
    assert_eq!(failed2, failed);
    assert!(worker.take_failed_not_issued_routes().is_none());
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
            &table,
            route_target.clone(),
            StorageAccess::Read,
            "read declined v2".to_string(),
            None,
        )
        .unwrap();
    let v2 = driver.routes().unwrap();
    assert!(v2.version > v1.version);
    worker.apply_routes(&v2, &fetch).unwrap();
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
    let (_token, write_tripped) = worker.take_failed_not_issued_routes().unwrap();
    assert_eq!(write_tripped.len(), 1);
    assert_eq!(write_tripped[0].access, StorageAccess::Read);
    assert_eq!(write_tripped[0].version, v2.version);
    assert!(worker.take_failed_not_issued_routes().is_none());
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
            &table,
            route_target,
            StorageAccess::ReadWrite,
            "write declined".to_string(),
            None,
        )
        .unwrap();
    let v3 = driver.routes().unwrap();
    assert!(v3.version > v2.version);
    worker.apply_routes(&v3, &fetch).unwrap();
    assert_route_epoch(&worker.read_route_cache_policy(&location, &file_path), 0);
    assert!(worker_store.get(&file_path).await.is_err());
    let (_token, split_failed) = worker.take_failed_not_issued_routes().unwrap();
    assert_eq!(split_failed.len(), 1);
    assert_eq!(split_failed[0].access, StorageAccess::Read);
    assert_eq!(split_failed[0].version, v3.version);
    assert!(worker.take_failed_not_issued_routes().is_none());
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

#[tokio::test(start_paused = true)]
async fn policy_version_advances_monotonically_by_two_across_mutations_credentials_and_not_issued()
{
    let (location, route_target) = target_of("memory:///warehouse/policy_ver");
    let file_path = Path::from("warehouse/policy_ver/part-0.parquet");
    let (ni_loc, ni_target) = target_of("memory:///warehouse/policy_ni");
    let ni_file = Path::from("warehouse/policy_ni/part-0.parquet");
    let table = owner("table");
    let ni_table = owner("ni_table");

    let (driver, driver_registry) = provider_stores();
    driver_registry.register_store(&ni_loc, Arc::new(DeniedStore));
    assert_eq!(driver.policy_version(), 0);

    // 1. Driver route mutation (`install_all`) advances `policy_version` by +2 (even).
    let same_key_fetch: StorageCredentialFetch = Arc::new(|_| {
        Box::pin(async move { Ok(s3_credentials("same-key", Some(now_ms() + 3_600_000))) })
    });
    install_one(
        &driver,
        &table,
        &route_target,
        s3_credentials("same-key", Some(now_ms() + 60_000)),
        same_key_fetch,
    );
    let pv_after_install = driver.policy_version();
    assert_eq!(pv_after_install, 2);

    // 2. Driver credential `set_current` (even with the same key where `routes_version` stays 1)
    //    advances `policy_version` by +2.
    let v1 = driver.routes().unwrap();
    let req = StorageCredentialsRequest {
        token: Arc::from(v1.token.as_slice()),
        owner: table.clone(),
        target: route_target.clone(),
        access: StorageAccess::Read,
    };
    age(REFRESH_INTERVAL).await;
    driver.credentials(&req).await.unwrap();
    assert_eq!(driver.routes_version(), 1);
    let pv_after_same_refresh = driver.policy_version();
    assert_eq!(pv_after_same_refresh, pv_after_install + 2);

    // 3. Worker `apply_routes` advances worker `policy_version` by +2, and cold worker I/O
    //    triggering `set_current` advances worker `policy_version` by another +2.
    let (worker, worker_registry) = provider_stores();
    worker_registry.register_store(&ni_loc, Arc::new(DeniedStore));
    assert_eq!(worker.policy_version(), 0);
    let fetch = session_fetch(&driver);
    worker.apply_routes(&v1, &fetch).unwrap();
    let wpv_after_apply = worker.policy_version();
    assert_eq!(wpv_after_apply, 2);

    let worker_store = worker_registry.get_store(&location).unwrap();
    let _ = worker_store.get(&file_path).await;
    let wpv_after_cold_init = worker.policy_version();
    assert_eq!(wpv_after_cold_init, wpv_after_apply + 2);

    // 4. Driver rotated credential `set_current` + `on_change` keeps `policy_version` even & strictly rising.
    let (rotating_fetch, _) = counting_fetch(Some(now_ms() + 3_600_000));
    driver.remove(&table);
    let pv_after_remove = driver.policy_version();
    assert_eq!(pv_after_remove, pv_after_same_refresh + 2);
    install_one(
        &driver,
        &table,
        &route_target,
        s3_credentials("rot-0", Some(now_ms() + 60_000)),
        rotating_fetch,
    );
    let pv_before_rotate = driver.policy_version();
    assert_eq!(pv_before_rotate & 1, 0);
    age(REFRESH_INTERVAL).await;
    let rotated = driver.credentials(&req).await.unwrap();
    assert_eq!(
        rotated.credential,
        s3_credentials("Read-1", None).credential
    );
    let pv_after_rotate = driver.policy_version();
    assert!(pv_after_rotate >= pv_before_rotate + 2);
    assert_eq!(pv_after_rotate & 1, 0);

    // 5. Storage mismatch (`mark_invalidated`) advances driver `policy_version` by at least +2 (even).
    let mismatch_fetch: StorageCredentialFetch = Arc::new(|_| {
        Box::pin(async move {
            Ok(TableStorageCredentials {
                credential: StorageCredential::S3 {
                    access_key_id: "other".to_string(),
                    secret_access_key: "secret".to_string(),
                    session_token: None,
                    endpoint: Some(S3Endpoint {
                        url: Some("http://127.0.0.1:9876".to_string()),
                        region: None,
                        path_style_access: None,
                    }),
                },
                expires_at_ms: Some(now_ms() + 3_600_000),
                access: StorageAccess::Read,
            })
        })
    });
    driver.remove(&table);
    install_one(
        &driver,
        &table,
        &route_target,
        s3_credentials("before-mismatch", Some(now_ms() + 60_000)),
        mismatch_fetch,
    );
    let pv_before_mismatch = driver.policy_version();
    assert_eq!(pv_before_mismatch & 1, 0);
    assert!(matches!(
        driver.read_route_cache_policy(&location, &file_path),
        RouteCachePolicy::Scoped(_)
    ));
    age(REFRESH_INTERVAL).await;
    // `get_fresh()` attempts `fetch()`, observes the endpoint mismatch, marks `cache_state`
    // invalidated (forcing `Bypass` and bumping `policy_version`), and still returns the
    // unexpired credential until it expires.
    let _ = driver.credentials(&req).await;
    assert_eq!(
        driver.read_route_cache_policy(&location, &file_path),
        RouteCachePolicy::Bypass
    );
    let pv_after_mismatch = driver.policy_version();
    assert!(pv_after_mismatch >= pv_before_mismatch + 2);
    assert_eq!(pv_after_mismatch & 1, 0);

    // 6. `NotIssued` failure advances `policy_version` on BOTH worker (ambient error) and
    //    driver (`invalidate_not_issued_routes`).
    driver
        .install_not_issued(
            &ni_table,
            ni_target,
            StorageAccess::Read,
            "read declined".to_string(),
            None,
        )
        .unwrap();
    let v_ni = driver.routes().unwrap();
    worker.apply_routes(&v_ni, &fetch).unwrap();
    let wpv_before_ni_fail = worker.policy_version();
    assert_eq!(wpv_before_ni_fail & 1, 0);

    let worker_ni_store = worker_registry.get_store(&ni_loc).unwrap();
    assert!(worker_ni_store.get(&ni_file).await.is_err());
    let wpv_after_ni_fail = worker.policy_version();
    assert_eq!(wpv_after_ni_fail, wpv_before_ni_fail + 2);

    let (token, failed) = worker.take_failed_not_issued_routes().unwrap();
    let pv_before_invalidate = driver.policy_version();
    assert_eq!(pv_before_invalidate & 1, 0);
    driver
        .invalidate_not_issued_routes(&token, &failed)
        .unwrap();
    let pv_after_invalidate = driver.policy_version();
    assert!(pv_after_invalidate >= pv_before_invalidate + 2);
    assert_eq!(pv_after_invalidate & 1, 0);
}

#[tokio::test]
async fn remove_by_namespace_evicts_matching_catalog_and_namespace_in_one_version_bump() {
    let (stores, _registry) = provider_stores();
    let (catalog, _) = counting_fetch(None);

    let owner_exact = TableOwnerKey::new("cat_a", ["Db1"], "t1", false);
    let owner_nested = TableOwnerKey::new("cat_a", ["Db1", "sub"], "t2", false);
    let owner_lower = TableOwnerKey::new("cat_a", ["db1"], "t3", false);
    let owner_other_ns = TableOwnerKey::new("cat_a", ["db2"], "t4", false);
    let owner_other_cat = TableOwnerKey::new("cat_b", ["Db1"], "t5", false);

    let (_, target_1) = target_of("memory:///warehouse/ns/t1");
    let (_, target_2) = target_of("memory:///warehouse/ns/t2");
    let (_, target_3) = target_of("memory:///warehouse/ns/t3");
    let (_, target_4) = target_of("memory:///warehouse/ns/t4");
    let (_, target_5) = target_of("memory:///warehouse/ns/t5");

    for (o, t, k) in [
        (&owner_exact, &target_1, "k1"),
        (&owner_nested, &target_2, "k2"),
        (&owner_lower, &target_3, "k3"),
        (&owner_other_ns, &target_4, "k4"),
        (&owner_other_cat, &target_5, "k5"),
    ] {
        install_one(&stores, o, t, s3_credentials(k, None), catalog.clone());
    }
    let version_before = stores.routes_version();

    // Case-sensitive eviction removes `cat_a.Db1.t1` and nested `cat_a.Db1.sub.t2` in one bump,
    // leaving `cat_a.db1.t3`, `cat_a.db2.t4`, and `cat_b.Db1.t5` untouched.
    stores.remove_by_namespace("cat_a", &["Db1".to_string()], false);
    assert_eq!(stores.routes_version(), version_before + 1);
    assert!(!stores.contains_access(&owner_exact, &target_1, StorageAccess::Read));
    assert!(!stores.contains_access(&owner_nested, &target_2, StorageAccess::Read));
    assert!(stores.contains_access(&owner_lower, &target_3, StorageAccess::Read));
    assert!(stores.contains_access(&owner_other_ns, &target_4, StorageAccess::Read));
    assert!(stores.contains_access(&owner_other_cat, &target_5, StorageAccess::Read));

    // Case-insensitive eviction on `cat_a.DB1` removes `cat_a.db1.t3` in one bump,
    // still preserving `cat_a.db2.t4` and `cat_b.Db1.t5` (catalog match is always exact).
    stores.remove_by_namespace("cat_a", &["DB1".to_string()], true);
    assert_eq!(stores.routes_version(), version_before + 2);
    assert!(!stores.contains_access(&owner_lower, &target_3, StorageAccess::Read));
    assert!(stores.contains_access(&owner_other_ns, &target_4, StorageAccess::Read));
    assert!(stores.contains_access(&owner_other_cat, &target_5, StorageAccess::Read));

    // Non-matching namespace is a no-op with zero version bump.
    stores.remove_by_namespace("cat_a", &["missing".to_string()], false);
    assert_eq!(stores.routes_version(), version_before + 2);
}

#[tokio::test]
async fn invalidate_not_issued_routes_enforces_token_auth_before_empty_or_version_zero_guards() {
    let (_, route_target) = target_of("memory:///warehouse/auth_first");
    let table = owner("table");
    let (driver, _driver_registry) = provider_stores();
    assert_eq!(driver.routes_version(), 0);

    let dummy_failed = FailedNotIssuedRoute {
        owner: table.clone(),
        target: route_target.clone(),
        access: StorageAccess::Read,
        version: 1,
    };

    // Even when `routes_version() == 0` and `routes` is empty, forged or empty tokens must be Denied.
    assert_eq!(
        driver.invalidate_not_issued_routes(&[], &[]),
        Err(StorageCredentialsError::Denied)
    );
    assert_eq!(
        driver.invalidate_not_issued_routes(&[0u8; 32], &[]),
        Err(StorageCredentialsError::Denied)
    );
    assert_eq!(
        driver.invalidate_not_issued_routes(b"forged-token", std::slice::from_ref(&dummy_failed)),
        Err(StorageCredentialsError::Denied)
    );

    // Install a `NotIssued` route and verify forged/empty/truncated/other-session tokens are
    // still Denied for both empty and non-empty slices without invalidating the active route.
    driver
        .install_not_issued(
            &table,
            route_target.clone(),
            StorageAccess::Read,
            "declined".to_string(),
            Some(Duration::from_secs(300)),
        )
        .unwrap();
    let routes = driver.routes().unwrap();
    let real_failed = FailedNotIssuedRoute {
        owner: table.clone(),
        target: route_target.clone(),
        access: StorageAccess::Read,
        version: routes.version,
    };

    let (other_driver, _) = provider_stores();
    other_driver
        .install_not_issued(
            &table,
            route_target.clone(),
            StorageAccess::Read,
            "declined".to_string(),
            Some(Duration::from_secs(300)),
        )
        .unwrap();
    let other_token = other_driver.routes().unwrap().token.clone();
    assert_ne!(other_token, routes.token);

    for bad_token in [
        Vec::new(),
        vec![0u8; 32],
        routes.token[..routes.token.len() - 1].to_vec(),
        other_token,
    ] {
        assert_eq!(
            driver.invalidate_not_issued_routes(&bad_token, &[]),
            Err(StorageCredentialsError::Denied)
        );
        assert_eq!(
            driver.invalidate_not_issued_routes(&bad_token, std::slice::from_ref(&real_failed)),
            Err(StorageCredentialsError::Denied)
        );
    }
    assert!(driver.is_not_issued(&table, &route_target, StorageAccess::Read));

    // Authentic token with empty slice succeeds as a no-op; with matching failed route invalidates it.
    driver
        .invalidate_not_issued_routes(&routes.token, &[])
        .unwrap();
    assert!(driver.is_not_issued(&table, &route_target, StorageAccess::Read));

    driver
        .invalidate_not_issued_routes(&routes.token, &[real_failed])
        .unwrap();
    assert!(!driver.is_not_issued(&table, &route_target, StorageAccess::Read));
}
