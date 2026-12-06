// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use object_store::memory::InMemory;
use object_store::path::Path;
use object_store::{ObjectStore, ObjectStoreExt};
use sail_common_datafusion::catalog::{StorageAccess, StorageCredential};

use super::{counting_fetch, now_ms, read_bytes, s3_credentials};
use crate::vended::credentials::VendedCredentialProvider;
use crate::vended::routing::{
    PrefixRoutingObjectStore, RouteCachePolicy, RouteCacheScope, RouteReadToken,
};

#[tokio::test]
async fn routing_store_rejects_cross_route_copy_and_rename() {
    let default = Arc::new(InMemory::new());
    let store_a = Arc::new(InMemory::new());
    let store_b = Arc::new(InMemory::new());
    let store = PrefixRoutingObjectStore::new(default.clone());
    store.set_route(Path::from("table_a"), "a", store_a.clone(), store_a.clone());
    store.set_route(Path::from("table_b"), "b", store_b.clone(), store_b.clone());

    let a_src = Path::from("table_a/src");
    let a_dst = Path::from("table_a/dst");
    let b_dst = Path::from("table_b/dst");
    let plain_src = Path::from("plain/src");
    let plain_dst = Path::from("plain/dst");
    store.put(&a_src, "a-data".into()).await.unwrap();
    store.put(&plain_src, "plain-data".into()).await.unwrap();

    // Same-route copy and rename succeed for both vended and default paths.
    store.copy(&a_src, &a_dst).await.unwrap();
    assert_eq!(read_bytes(store_a.as_ref(), &a_dst).await, b"a-data");
    store
        .rename(&a_dst, &Path::from("table_a/moved"))
        .await
        .unwrap();
    assert!(store_a.head(&a_dst).await.is_err());
    assert_eq!(
        read_bytes(store_a.as_ref(), &Path::from("table_a/moved")).await,
        b"a-data"
    );

    store.copy(&plain_src, &plain_dst).await.unwrap();
    store
        .rename(&plain_dst, &Path::from("plain/moved"))
        .await
        .unwrap();
    assert_eq!(
        read_bytes(default.as_ref(), &Path::from("plain/moved")).await,
        b"plain-data"
    );

    // Cross-route copy and rename are rejected without mutating destination stores.
    for (from, to) in [(&a_src, &b_dst), (&a_src, &plain_dst), (&plain_src, &b_dst)] {
        assert!(
            matches!(
                store.copy(from, to).await,
                Err(object_store::Error::NotSupported { .. })
            ),
            "copy {from} -> {to} should be rejected"
        );
        assert!(
            matches!(
                store.rename(from, to).await,
                Err(object_store::Error::NotSupported { .. })
            ),
            "rename {from} -> {to} should be rejected"
        );
    }
    assert!(store_b.head(&b_dst).await.is_err());
    assert!(default.head(&plain_dst).await.is_err());
    assert!(store_a.head(&a_src).await.is_ok());
    assert!(default.head(&plain_src).await.is_ok());
}

#[tokio::test]
async fn same_route_writer_allows_not_issued_and_default_copy_rename_but_blocks_vended_crossings() {
    let default_store = Arc::new(InMemory::new());
    let vended_store = Arc::new(InMemory::new());
    let routing = PrefixRoutingObjectStore::new(Arc::clone(&default_store) as Arc<dyn ObjectStore>);

    routing.set_not_issued_route(
        Path::from("ni_a"),
        "owner_a",
        StorageAccess::ReadWrite,
        "declined a",
        Arc::new(AtomicBool::new(false)),
    );
    routing.set_not_issued_route(
        Path::from("ni_b"),
        "owner_b",
        StorageAccess::ReadWrite,
        "declined b",
        Arc::new(AtomicBool::new(false)),
    );
    routing.set_route(
        Path::from("vended"),
        "owner_v",
        Arc::clone(&vended_store) as Arc<dyn ObjectStore>,
        Arc::clone(&vended_store) as Arc<dyn ObjectStore>,
    );

    let p_a = Path::from("ni_a/file.txt");
    let p_b = Path::from("ni_b/file.txt");
    let p_def = Path::from("plain/file.txt");
    let p_v = Path::from("vended/file.txt");
    default_store.put(&p_a, "payload".into()).await.unwrap();

    // `NotIssued` <-> `default` and `NotIssued` <-> `NotIssued` both succeed against `default`.
    routing.copy(&p_a, &p_def).await.unwrap();
    assert_eq!(read_bytes(default_store.as_ref(), &p_def).await, b"payload");
    routing.rename(&p_def, &p_b).await.unwrap();
    assert_eq!(read_bytes(default_store.as_ref(), &p_b).await, b"payload");

    // Crossing a vended route with `default` or `NotIssued` is still rejected.
    assert!(matches!(
        routing.copy(&p_a, &p_v).await,
        Err(object_store::Error::NotSupported { .. })
    ));
    assert!(matches!(
        routing.rename(&p_v, &p_def).await,
        Err(object_store::Error::NotSupported { .. })
    ));
}

#[test]
fn listing_route_cache_policy_deduplicates_shadowed_descendants_and_respects_not_issued_failure() {
    let default_store = Arc::new(InMemory::new());
    let store_old = Arc::new(InMemory::new());
    let store_new = Arc::new(InMemory::new());
    let routing = PrefixRoutingObjectStore::new(Arc::clone(&default_store) as Arc<dyn ObjectStore>);

    let (fetch, _) = counting_fetch(None);
    let expired_provider = VendedCredentialProvider::<StorageCredential>::new_storage(
        StorageAccess::Read,
        Some(s3_credentials("expired", Some(now_ms() - 1))),
        Arc::clone(&fetch),
        None,
    );
    let live_provider = VendedCredentialProvider::<StorageCredential>::new_storage(
        StorageAccess::Read,
        Some(s3_credentials("live", Some(now_ms() + 3_600_000))),
        fetch,
        None,
    );

    let child_prefix = Path::from("warehouse/t1");
    routing.set_route_with_multipart(
        child_prefix.clone(),
        "owner_old",
        Arc::clone(&store_old) as Arc<dyn ObjectStore>,
        Some(expired_provider.cache_state()),
        Arc::clone(&store_old) as Arc<dyn ObjectStore>,
        None,
    );
    routing.set_route_with_multipart(
        child_prefix.clone(),
        "owner_new",
        Arc::clone(&store_new) as Arc<dyn ObjectStore>,
        Some(live_provider.cache_state()),
        Arc::clone(&store_new) as Arc<dyn ObjectStore>,
        None,
    );

    // Shadowed expired `owner_old` must NOT trigger a spurious Bypass when `owner_new` wins.
    let parent_policy = routing.listing_route_cache_policy(7, &Path::from("warehouse"));
    assert!(
        matches!(
            parent_policy,
            RouteCachePolicy::Scoped(RouteCacheScope::Subtree {
                instance_id: 7,
                matching: None,
                ref descendants,
                ..
            }) if descendants.len() == 1 && descendants[0].credential_epoch == 1
        ),
        "unexpected parent policy: {parent_policy:?}"
    );

    // Removing the winning owner promotes the expired descendant -> parent listing MUST Bypass!
    routing.remove_routes("owner_new");
    assert_eq!(
        routing.listing_route_cache_policy(7, &Path::from("warehouse")),
        RouteCachePolicy::Bypass
    );
    assert_eq!(
        routing.read_route_cache_policy(7, &Path::from("warehouse/t1/part-0.parquet")),
        RouteCachePolicy::Bypass
    );

    // `NotIssued` route starts Scoped (epoch 0) and switches to Bypass once `failed` trips.
    let ni_failed = Arc::new(AtomicBool::new(false));
    routing.set_not_issued_route(
        Path::from("declined/t2"),
        "owner_ni",
        StorageAccess::Read,
        "catalog declined",
        Arc::clone(&ni_failed),
    );
    assert!(matches!(
        routing.read_route_cache_policy(7, &Path::from("declined/t2/file.parquet")),
        RouteCachePolicy::Scoped(RouteCacheScope::Route {
            token: RouteReadToken {
                credential_epoch: 0,
                ..
            },
            ..
        })
    ));
    ni_failed.store(true, Ordering::Release);
    assert_eq!(
        routing.read_route_cache_policy(7, &Path::from("declined/t2/file.parquet")),
        RouteCachePolicy::Bypass
    );
    assert_eq!(
        routing.listing_route_cache_policy(7, &Path::from("declined")),
        RouteCachePolicy::Bypass
    );
}
