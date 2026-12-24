// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use object_store::memory::InMemory;
use object_store::path::Path;
use object_store::{ObjectStore, ObjectStoreExt};
use sail_common_datafusion::catalog::StorageAccess;

use super::{counting_fetch, now_ms, owner, provider_stores, read_bytes, s3_credentials};
use crate::vended::credentials::{
    CredentialCacheState, PolicyChangeCallback, VendedCredentialProvider,
};
use crate::vended::routing::{
    DescendantReadChild, NotIssuedState, PrefixRoutingObjectStore, ReadRouteSpec, RouteCachePolicy,
    RouteCacheScope, RouteReadToken, WriteRouteSpec,
};
use crate::vended::types::{ScopedRouteInstall, StorageRouteTarget};

fn live_vended_read(store: Arc<dyn ObjectStore>) -> ReadRouteSpec {
    ReadRouteSpec::Vended {
        store,
        cache_state: Arc::new(CredentialCacheState::new_live()),
    }
}

fn vended_write(store: Arc<dyn ObjectStore>) -> WriteRouteSpec {
    WriteRouteSpec::Vended {
        store,
        multipart: None,
    }
}

#[tokio::test]
async fn routing_store_rejects_cross_route_copy_and_rename() {
    let default = Arc::new(InMemory::new());
    let store_a = Arc::new(InMemory::new());
    let store_b = Arc::new(InMemory::new());
    let store = PrefixRoutingObjectStore::new(default.clone());
    store.set_route(
        Path::from("table_a"),
        owner("a"),
        live_vended_read(store_a.clone()),
        vended_write(store_a.clone()),
    );
    store.set_route(
        Path::from("table_b"),
        owner("b"),
        live_vended_read(store_b.clone()),
        vended_write(store_b.clone()),
    );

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

    let state_a = Arc::new(NotIssuedState::new("declined a", None, None));
    let state_b = Arc::new(NotIssuedState::new("declined b", None, None));
    routing.set_route(
        Path::from("ni_a"),
        owner("owner_a"),
        ReadRouteSpec::NotIssued(Arc::clone(&state_a)),
        WriteRouteSpec::NotIssued(state_a),
    );
    routing.set_route(
        Path::from("ni_b"),
        owner("owner_b"),
        ReadRouteSpec::NotIssued(Arc::clone(&state_b)),
        WriteRouteSpec::NotIssued(state_b),
    );
    routing.set_route(
        Path::from("vended"),
        owner("owner_v"),
        live_vended_read(Arc::clone(&vended_store) as Arc<dyn ObjectStore>),
        vended_write(Arc::clone(&vended_store) as Arc<dyn ObjectStore>),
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
    let expired_provider = VendedCredentialProvider::new(
        StorageAccess::Read,
        Some(s3_credentials("expired", Some(now_ms() - 1))),
        Arc::clone(&fetch),
        None,
        None,
    );
    let live_provider = VendedCredentialProvider::new(
        StorageAccess::Read,
        Some(s3_credentials("live", Some(now_ms() + 3_600_000))),
        fetch,
        None,
        None,
    );

    let child_prefix = Path::from("warehouse/t1");
    let owner_old = owner("owner_old");
    let owner_new = owner("owner_new");
    routing.set_route(
        child_prefix.clone(),
        owner_old,
        ReadRouteSpec::Vended {
            store: Arc::clone(&store_old) as Arc<dyn ObjectStore>,
            cache_state: expired_provider.cache_state(),
        },
        vended_write(Arc::clone(&store_old) as Arc<dyn ObjectStore>),
    );
    routing.set_route(
        child_prefix,
        owner_new.clone(),
        ReadRouteSpec::Vended {
            store: Arc::clone(&store_new) as Arc<dyn ObjectStore>,
            cache_state: live_provider.cache_state(),
        },
        vended_write(Arc::clone(&store_new) as Arc<dyn ObjectStore>),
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
    routing.remove_routes(&owner_new);
    assert_eq!(
        routing.listing_route_cache_policy(7, &Path::from("warehouse")),
        RouteCachePolicy::Bypass
    );
    assert_eq!(
        routing.read_route_cache_policy(7, &Path::from("warehouse/t1/part-0.parquet")),
        RouteCachePolicy::Bypass
    );

    // `NotIssued` route starts Scoped (epoch 0) and switches to Bypass once `mark_failed()` trips,
    // invoking `on_policy_change`.
    let policy_bumps = Arc::new(AtomicUsize::new(0));
    let on_policy_change: PolicyChangeCallback = {
        let policy_bumps = Arc::clone(&policy_bumps);
        Arc::new(move || {
            policy_bumps.fetch_add(1, Ordering::SeqCst);
        })
    };
    let ni_state = Arc::new(NotIssuedState::new(
        "catalog declined",
        None,
        Some(on_policy_change),
    ));
    routing.set_route(
        Path::from("declined/t2"),
        owner("owner_ni"),
        ReadRouteSpec::NotIssued(Arc::clone(&ni_state)),
        WriteRouteSpec::NotIssued(Arc::clone(&ni_state)),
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
    assert_eq!(policy_bumps.load(Ordering::SeqCst), 0);

    ni_state.mark_failed();
    assert_eq!(policy_bumps.load(Ordering::SeqCst), 1);
    assert_eq!(
        routing.read_route_cache_policy(7, &Path::from("declined/t2/file.parquet")),
        RouteCachePolicy::Bypass
    );
    assert_eq!(
        routing.listing_route_cache_policy(7, &Path::from("declined")),
        RouteCachePolicy::Bypass
    );
}

fn route_token(policy: RouteCachePolicy) -> RouteReadToken {
    let token = match policy {
        RouteCachePolicy::Scoped(RouteCacheScope::Route { token, .. }) => Some(token),
        _ => None,
    };
    token.unwrap()
}

#[tokio::test]
async fn read_cache_seq_prevents_aba_on_shadow_unshadow_without_inverting_priority() {
    let default_store = Arc::new(InMemory::new());
    let store_a = Arc::new(InMemory::new());
    let store_b = Arc::new(InMemory::new());
    let store_c = Arc::new(InMemory::new());
    let routing = PrefixRoutingObjectStore::new(Arc::clone(&default_store) as Arc<dyn ObjectStore>);

    let file = Path::from("warehouse/t1/part-0.parquet");
    store_a.put(&file, "from-a".into()).await.unwrap();
    store_b.put(&file, "from-b".into()).await.unwrap();
    store_c.put(&file, "from-c".into()).await.unwrap();

    // 1. Exact-prefix shadow & unshadow ABA:
    //    Install owner_a -> shadow with owner_b -> remove owner_b -> owner_a's `read_cache_seq`
    //    must advance so stale cache entries from before owner_b cannot collide.
    let owner_a = owner("owner_a");
    let owner_b = owner("owner_b");
    let owner_c = owner("owner_c");
    routing.set_route(
        Path::from("warehouse/t1"),
        owner_a.clone(),
        live_vended_read(Arc::clone(&store_a) as Arc<dyn ObjectStore>),
        vended_write(Arc::clone(&store_a) as Arc<dyn ObjectStore>),
    );
    let token_a1 = route_token(routing.read_route_cache_policy(1, &file));
    assert_eq!(read_bytes(&routing, &file).await, b"from-a");

    routing.set_route(
        Path::from("warehouse/t1"),
        owner_b.clone(),
        live_vended_read(Arc::clone(&store_b) as Arc<dyn ObjectStore>),
        vended_write(Arc::clone(&store_b) as Arc<dyn ObjectStore>),
    );
    let token_b = route_token(routing.read_route_cache_policy(1, &file));
    assert_ne!(token_b.read_cache_seq, token_a1.read_cache_seq);
    assert_eq!(read_bytes(&routing, &file).await, b"from-b");

    routing.remove_routes(&owner_b);
    let token_a2 = route_token(routing.read_route_cache_policy(1, &file));
    assert_eq!(read_bytes(&routing, &file).await, b"from-a");
    assert!(
        token_a2.read_cache_seq > token_a1.read_cache_seq,
        "exact-prefix unshadow must bump read_cache_seq: before={token_a1:?} after={token_a2:?}"
    );

    // 2. Priority preservation: with owner_a (read_seq 1), owner_b (read_seq 2), and
    //    owner_c (read_seq 3) on the same prefix, removing owner_c bumps `read_cache_seq`
    //    on surviving routes (owner_a gets a strictly higher `read_cache_seq` than owner_b
    //    because `table.read` iterates descending), yet owner_b MUST still win reads via `read_seq`.
    routing.set_route(
        Path::from("warehouse/t1"),
        owner_b.clone(),
        live_vended_read(Arc::clone(&store_b) as Arc<dyn ObjectStore>),
        vended_write(Arc::clone(&store_b) as Arc<dyn ObjectStore>),
    );
    let token_b_before = route_token(routing.read_route_cache_policy(1, &file));
    routing.set_route(
        Path::from("warehouse/t1"),
        owner_c.clone(),
        live_vended_read(Arc::clone(&store_c) as Arc<dyn ObjectStore>),
        vended_write(Arc::clone(&store_c) as Arc<dyn ObjectStore>),
    );
    assert_eq!(read_bytes(&routing, &file).await, b"from-c");

    routing.remove_routes(&owner_c);
    assert_eq!(read_bytes(&routing, &file).await, b"from-b");
    let token_b_after = route_token(routing.read_route_cache_policy(1, &file));
    assert!(
        token_b_after.read_cache_seq > token_b_before.read_cache_seq,
        "surviving winner must bump read_cache_seq: before={token_b_before:?} after={token_b_after:?}"
    );

    // 3. Downgrading the winning vended route to `NotIssued` via `set_route` promotes the
    //    surviving vended route (`owner_a`) and bumps its `read_cache_seq`.
    let ni_state = Arc::new(NotIssuedState::new("downgraded", None, None));
    routing.set_route(
        Path::from("warehouse/t1"),
        owner_b.clone(),
        ReadRouteSpec::NotIssued(Arc::clone(&ni_state)),
        WriteRouteSpec::NotIssued(ni_state),
    );
    assert_eq!(read_bytes(&routing, &file).await, b"from-a");
    let token_a3 = route_token(routing.read_route_cache_policy(1, &file));
    assert!(
        token_a3.read_cache_seq > token_a2.read_cache_seq,
        "vended->NotIssued downgrade must bump surviving route read_cache_seq: before={token_a2:?} after={token_a3:?}"
    );

    // 4. `update_read_side` bumps `read_cache_seq` on surviving routes at/above the prefix.
    assert!(routing.update_read_side(
        &Path::from("warehouse/t1"),
        &owner_b,
        live_vended_read(Arc::clone(&store_b) as Arc<dyn ObjectStore>),
    ));
    assert_eq!(read_bytes(&routing, &file).await, b"from-b");
    let token_b_updated = route_token(routing.read_route_cache_policy(1, &file));
    assert!(token_b_updated.read_cache_seq > token_a3.read_cache_seq);

    // 5. Descendant shadow & unshadow ABA:
    //    An ancestor route at `"desc"` is shadowed by a child route at `"desc/sub"`.
    //    Removing the child route unshadows `"desc/sub/file"` back to the ancestor, whose
    //    `read_cache_seq` MUST bump to avoid ABA collision with pre-child cached reads.
    let ancestor_store = Arc::new(InMemory::new());
    let child_store = Arc::new(InMemory::new());
    let desc_file = Path::from("desc/sub/data.parquet");
    ancestor_store
        .put(&desc_file, "ancestor".into())
        .await
        .unwrap();
    child_store.put(&desc_file, "child".into()).await.unwrap();

    let owner_parent = owner("owner_parent");
    let owner_child = owner("owner_child");
    routing.set_route(
        Path::from("desc"),
        owner_parent,
        live_vended_read(Arc::clone(&ancestor_store) as Arc<dyn ObjectStore>),
        vended_write(Arc::clone(&ancestor_store) as Arc<dyn ObjectStore>),
    );
    let parent_token_1 = route_token(routing.read_route_cache_policy(1, &desc_file));
    assert_eq!(read_bytes(&routing, &desc_file).await, b"ancestor");

    routing.set_route(
        Path::from("desc/sub"),
        owner_child.clone(),
        live_vended_read(Arc::clone(&child_store) as Arc<dyn ObjectStore>),
        vended_write(Arc::clone(&child_store) as Arc<dyn ObjectStore>),
    );
    assert_eq!(read_bytes(&routing, &desc_file).await, b"child");

    routing.remove_routes(&owner_child);
    assert_eq!(read_bytes(&routing, &desc_file).await, b"ancestor");
    let parent_token_2 = route_token(routing.read_route_cache_policy(1, &desc_file));
    assert!(
        parent_token_2.read_cache_seq > parent_token_1.read_cache_seq,
        "descendant unshadow must bump ancestor read_cache_seq: before={parent_token_1:?} after={parent_token_2:?}"
    );
}

#[tokio::test]
async fn default_store_shadow_route_cache_policy_and_cross_route_isolation() {
    let default = Arc::new(InMemory::new());
    let vended_root = Arc::new(InMemory::new());
    let vended_sub = Arc::new(InMemory::new());
    let routing = PrefixRoutingObjectStore::new(Arc::clone(&default) as Arc<dyn ObjectStore>);

    let table_owner = owner("rs_shadow_tbl");
    let meta_file = Path::from("tbl/metadata/v1.json");
    let data_file = Path::from("tbl/data/part.parquet");
    let sub_file = Path::from("tbl/data/sub/part.parquet");
    vended_root
        .put(&meta_file, "vended-meta".into())
        .await
        .unwrap();
    default
        .put(&data_file, "ambient-data".into())
        .await
        .unwrap();
    vended_sub
        .put(&sub_file, "vended-sub".into())
        .await
        .unwrap();

    routing.set_route(
        Path::from("tbl"),
        table_owner.clone(),
        live_vended_read(Arc::clone(&vended_root) as Arc<dyn ObjectStore>),
        vended_write(Arc::clone(&vended_root) as Arc<dyn ObjectStore>),
    );
    let root_list_before = routing.listing_route_cache_policy(1, &Path::from("tbl"));

    routing.set_route(
        Path::from("tbl/data"),
        table_owner.clone(),
        ReadRouteSpec::DefaultStore,
        WriteRouteSpec::DefaultStore,
    );
    assert_eq!(
        routing.read_route_cache_policy(1, &data_file),
        RouteCachePolicy::Ambient
    );
    assert_eq!(
        routing.listing_route_cache_policy(1, &Path::from("tbl/data")),
        RouteCachePolicy::Ambient
    );
    let root_list_with_shadow = routing.listing_route_cache_policy(1, &Path::from("tbl"));
    assert_ne!(root_list_before, root_list_with_shadow);

    // 3-level: Vended -> DefaultStore -> Vended
    routing.set_route(
        Path::from("tbl/data/sub"),
        table_owner,
        live_vended_read(Arc::clone(&vended_sub) as Arc<dyn ObjectStore>),
        vended_write(Arc::clone(&vended_sub) as Arc<dyn ObjectStore>),
    );
    assert_eq!(read_bytes(&routing, &meta_file).await, b"vended-meta");
    assert_eq!(read_bytes(&routing, &data_file).await, b"ambient-data");
    assert_eq!(read_bytes(&routing, &sub_file).await, b"vended-sub");
    assert!(matches!(
        routing.listing_route_cache_policy(1, &Path::from("tbl/data")),
        RouteCachePolicy::Scoped(RouteCacheScope::Subtree { matching: None, .. })
    ));

    // Cross-route copy and rename between Vended and DefaultStore are rejected.
    for (from, to) in [
        (&meta_file, &data_file),
        (&data_file, &meta_file),
        (&data_file, &sub_file),
        (&sub_file, &data_file),
    ] {
        assert!(matches!(
            routing.copy(from, to).await,
            Err(object_store::Error::NotSupported { .. })
        ));
        assert!(matches!(
            routing.rename(from, to).await,
            Err(object_store::Error::NotSupported { .. })
        ));
    }
}

#[tokio::test]
async fn descendant_read_child_prefixes_dedupes_and_checks_own_reader() {
    let default = Arc::new(InMemory::new()) as Arc<dyn ObjectStore>;
    let parent_vended = Arc::new(InMemory::new()) as Arc<dyn ObjectStore>;
    let child_a1_b2 = Arc::new(InMemory::new()) as Arc<dyn ObjectStore>;
    let child_a1_b3 = Arc::new(InMemory::new()) as Arc<dyn ObjectStore>;
    let child_a2 = Arc::new(InMemory::new()) as Arc<dyn ObjectStore>;
    let shadowed_store = Arc::new(InMemory::new()) as Arc<dyn ObjectStore>;
    let routing = PrefixRoutingObjectStore::new(Arc::clone(&default));

    // Under ambient `tbl`, `NotIssued` and `DefaultStore` descendants share `&self.default`
    // and must not appear as distinct child readers.
    routing.set_route(
        Path::from("tbl/not_issued"),
        owner("ni"),
        ReadRouteSpec::NotIssued(Arc::new(NotIssuedState::new("no creds", None, None))),
        WriteRouteSpec::DefaultStore,
    );
    routing.set_route(
        Path::from("tbl/default_shadow"),
        owner("ds"),
        ReadRouteSpec::DefaultStore,
        WriteRouteSpec::DefaultStore,
    );
    assert!(
        routing
            .descendant_read_child_prefixes(&Path::from("tbl"))
            .is_empty()
    );

    // Install vended parent on `tbl`, a same-store descendant (skipped by `Arc::ptr_eq`),
    // a shadowed older vended route behind a newer vended route sharing `parent_vended`
    // (`seen_prefixes` must prevent the shadowed store from leaking), two multi-segment
    // descendants sharing immediate child `tbl/a=1` (`has_own_reader == false`), and a direct
    // child `tbl/a=2` (`has_own_reader == true`).
    routing.set_route(
        Path::from("tbl"),
        owner("parent"),
        live_vended_read(Arc::clone(&parent_vended)),
        vended_write(Arc::clone(&parent_vended)),
    );
    routing.set_route(
        Path::from("tbl/same_reader"),
        owner("same"),
        live_vended_read(Arc::clone(&parent_vended)),
        vended_write(Arc::clone(&parent_vended)),
    );
    routing.set_route(
        Path::from("tbl/shadowed"),
        owner("older_shadow"),
        live_vended_read(Arc::clone(&shadowed_store)),
        vended_write(Arc::clone(&shadowed_store)),
    );
    routing.set_route(
        Path::from("tbl/shadowed"),
        owner("newer_winner"),
        live_vended_read(Arc::clone(&parent_vended)),
        vended_write(Arc::clone(&parent_vended)),
    );
    routing.set_route(
        Path::from("tbl/a=1/b=2"),
        owner("b2"),
        live_vended_read(Arc::clone(&child_a1_b2)),
        vended_write(Arc::clone(&child_a1_b2)),
    );
    routing.set_route(
        Path::from("tbl/a=1/b=3"),
        owner("b3"),
        live_vended_read(Arc::clone(&child_a1_b3)),
        vended_write(Arc::clone(&child_a1_b3)),
    );
    routing.set_route(
        Path::from("tbl/a=2"),
        owner("a2"),
        live_vended_read(Arc::clone(&child_a2)),
        vended_write(Arc::clone(&child_a2)),
    );

    // Notice `tbl/not_issued` and `tbl/default_shadow` use `&self.default`, which IS distinct
    // from `parent_vended`, while `tbl/same_reader` and `tbl/shadowed` resolve to `parent_vended`.
    let mut children = routing.descendant_read_child_prefixes(&Path::from("tbl"));
    children.sort_by(|l, r| l.path.as_ref().cmp(r.path.as_ref()));
    assert_eq!(
        children,
        vec![
            DescendantReadChild {
                path: Path::from("tbl/a=1"),
                has_own_reader: false,
            },
            DescendantReadChild {
                path: Path::from("tbl/a=2"),
                has_own_reader: true,
            },
            DescendantReadChild {
                path: Path::from("tbl/default_shadow"),
                has_own_reader: true,
            },
            DescendantReadChild {
                path: Path::from("tbl/not_issued"),
                has_own_reader: true,
            },
        ]
    );

    // Drilling into `tbl/a=1` yields `b=2` and `b=3` directly with `has_own_reader == true`.
    let mut level2 = routing.descendant_read_child_prefixes(&Path::from("tbl/a=1"));
    level2.sort_by(|l, r| l.path.as_ref().cmp(r.path.as_ref()));
    assert_eq!(
        level2,
        vec![
            DescendantReadChild {
                path: Path::from("tbl/a=1/b=2"),
                has_own_reader: true,
            },
            DescendantReadChild {
                path: Path::from("tbl/a=1/b=3"),
                has_own_reader: true,
            },
        ]
    );

    // Also verify `VendedObjectStores::descendant_read_child_prefixes` fast-path (`routes_version == 0`)
    // and routed delegation.
    let (vended, _reg) = provider_stores();
    let bucket_url = url::Url::parse("s3://bucket").unwrap();
    assert!(
        vended
            .descendant_read_child_prefixes(&bucket_url, &Path::from("tbl"))
            .is_empty()
    );
    let sub_url = url::Url::parse("s3://bucket/tbl/p=1/q=2").unwrap();
    let (fetch, _) = counting_fetch(None);
    vended
        .install_all(
            &owner("sub"),
            vec![ScopedRouteInstall::new(
                StorageRouteTarget::from_url(&sub_url).unwrap(),
                s3_credentials("k1", None),
                fetch,
            )],
        )
        .unwrap();
    assert_eq!(
        vended.descendant_read_child_prefixes(&bucket_url, &Path::from("tbl")),
        vec![DescendantReadChild {
            path: Path::from("tbl/p=1"),
            has_own_reader: false,
        }]
    );
    assert_eq!(
        vended.descendant_read_child_prefixes(&bucket_url, &Path::from("tbl/p=1")),
        vec![DescendantReadChild {
            path: Path::from("tbl/p=1/q=2"),
            has_own_reader: true,
        }]
    );
    let other_bucket = url::Url::parse("s3://other-bucket").unwrap();
    assert!(
        vended
            .descendant_read_child_prefixes(&other_bucket, &Path::from("tbl"))
            .is_empty()
    );
}
