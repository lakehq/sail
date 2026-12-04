// SPDX-License-Identifier: Apache-2.0

use std::fmt;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use datafusion::execution::object_store::ObjectStoreRegistry;
use futures::stream::BoxStream;
use futures::{StreamExt, TryFutureExt, TryStreamExt};
use object_store::memory::InMemory;
use object_store::path::Path;
use object_store::{
    CopyOptions, GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta, ObjectStore,
    ObjectStoreExt, PutMultipartOptions, PutOptions, PutPayload, PutResult, Result,
};
use sail_common_datafusion::catalog::{
    S3Endpoint, StorageAccess, StorageCredential, TableStorageCredentials,
};
use url::Url;

use super::{
    counting_fetch, endpoint_url, key_routed_factory, memory_stores, now_ms, paths, read_bytes,
    registry, s3_credentials, s3_credentials_with_endpoint, upload_multipart,
};
use crate::vended::routing::{DELETE_GROUP_SIZE, PrefixRoutingObjectStore, explain_not_issued};
use crate::vended::{
    StorageCredentialFetch, StorageCredentialsError, StorageCredentialsRequest, StorePairFactory,
    VendedObjectStores, VendedStoreFactory,
};

#[test]
fn not_issued_errors_keep_the_kind_and_are_the_innermost_error() {
    let reason: Arc<str> = Arc::from("the catalog refused: no access");
    let source = std::io::Error::other(std::io::Error::other("invalid token"));
    let failed = AtomicBool::new(false);
    let error = explain_not_issued(
        &reason,
        &failed,
        object_store::Error::Unauthenticated {
            path: "a/b".to_string(),
            source: Box::new(source),
        },
    );
    assert!(matches!(error, object_store::Error::Unauthenticated { .. }));
    let mut innermost: &dyn std::error::Error = &error;
    while let Some(source) = innermost.source() {
        innermost = source;
    }
    let message = innermost.to_string();
    assert!(
        message.contains("invalid token") && message.ends_with("(the catalog refused: no access)"),
        "{message}"
    );

    assert!(failed.swap(false, Ordering::Relaxed));
    let error = explain_not_issued(
        &reason,
        &failed,
        object_store::Error::NotFound {
            path: "a/b".to_string(),
            source: "missing".into(),
        },
    );
    assert!(!error.to_string().contains("refused"), "{error}");
    assert!(!failed.load(Ordering::Relaxed));
}

#[tokio::test]
async fn routing_store_routes_by_prefix_and_operation() {
    let default = Arc::new(InMemory::new());
    let read = Arc::new(InMemory::new());
    let write = Arc::new(InMemory::new());
    let nested = Arc::new(InMemory::new());
    let store = PrefixRoutingObjectStore::new(default.clone());
    store.set_route(Path::from("data/items"), "a", read.clone(), write.clone());
    store.set_route(
        Path::from("data/items/nested"),
        "b",
        nested.clone(),
        nested.clone(),
    );
    assert!(store.has_route(&Path::from("data/items"), "a"));
    assert!(!store.has_route(&Path::from("data/items"), "b"));
    assert!(!store.has_route(&Path::from("data"), "a"));

    for path in [
        "data/items/x",
        "data/items2/x",
        "data/x",
        "data/items/nested/x",
    ] {
        store.put(&Path::from(path), path.into()).await.unwrap();
    }
    // The locations under a prefix are written with the store for writing,
    // and a prefix only covers whole path segments.
    assert_eq!(paths(write.as_ref(), None).await, vec!["data/items/x"]);
    assert_eq!(
        paths(nested.as_ref(), None).await,
        vec!["data/items/nested/x"]
    );
    assert_eq!(
        paths(default.as_ref(), None).await,
        vec!["data/items2/x", "data/x"]
    );
    assert!(paths(read.as_ref(), None).await.is_empty());

    // The locations under a prefix are read with the store for reading.
    let path = Path::from("data/items/x");
    assert!(matches!(
        store.get(&path).await,
        Err(object_store::Error::NotFound { .. })
    ));
    read.put(&path, "read".into()).await.unwrap();
    assert_eq!(read_bytes(&store, &path).await, b"read");
    assert_eq!(store.head(&path).await.unwrap().size, 4);
    assert_eq!(
        store.get_ranges(&path, &[0..2, 2..4]).await.unwrap(),
        vec!["re", "ad"]
    );
    assert_eq!(
        paths(&store, Some("data/items")).await,
        vec!["data/items/x"]
    );
    assert_eq!(
        store
            .list_with_delimiter(Some(&Path::from("data/items")))
            .await
            .unwrap()
            .objects
            .len(),
        1
    );
    assert_eq!(
        paths(&store, Some("data/items/nested")).await,
        vec!["data/items/nested/x"]
    );
    // A listing above the prefixes is not covered by the credentials of a prefix.
    assert_eq!(paths(&store, None).await, vec!["data/items2/x", "data/x"]);
    assert_eq!(
        paths(&store, Some("data")).await,
        vec!["data/items2/x", "data/x"]
    );

    store
        .copy(&Path::from("data/items/x"), &Path::from("data/items/y"))
        .await
        .unwrap();
    assert_eq!(
        paths(write.as_ref(), None).await,
        vec!["data/items/x", "data/items/y"]
    );
    let deleted = store
        .delete_stream(
            futures::stream::iter([Ok(Path::from("data/items/x")), Ok(Path::from("data/x"))])
                .boxed(),
        )
        .try_collect::<Vec<_>>()
        .await
        .unwrap();
    assert_eq!(deleted.len(), 2);
    assert_eq!(paths(write.as_ref(), None).await, vec!["data/items/y"]);
    assert_eq!(paths(default.as_ref(), None).await, vec!["data/items2/x"]);

    // Another owner on the same prefix coexists without evicting the first owner,
    // and the most recently added route takes precedence until removed.
    store.set_route(
        Path::from("data/items"),
        "c",
        default.clone(),
        default.clone(),
    );
    assert!(store.has_route(&Path::from("data/items"), "a"));
    assert!(store.has_route(&Path::from("data/items"), "c"));
    assert!(store.get(&path).await.is_err());

    // Removing owner "c" restores owner "a"'s route cleanly.
    store.remove_routes("c");
    assert!(store.has_route(&Path::from("data/items"), "a"));
    assert!(!store.has_route(&Path::from("data/items"), "c"));
    assert_eq!(read_bytes(&store, &path).await, b"read");

    // Replacing the same owner's route replaces only that owner.
    store.set_route(
        Path::from("data/items"),
        "a",
        default.clone(),
        default.clone(),
    );
    assert!(store.has_route(&Path::from("data/items"), "a"));
    assert!(store.get(&path).await.is_err());
}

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

/// An object store in memory that records the number of locations
/// in each batched deletion.
#[derive(Debug, Default)]
struct DeleteCountingStore {
    inner: InMemory,
    deletes: Arc<Mutex<Vec<usize>>>,
}

impl fmt::Display for DeleteCountingStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "DeleteCountingStore")
    }
}

#[async_trait::async_trait]
impl ObjectStore for DeleteCountingStore {
    async fn put_opts(
        &self,
        location: &Path,
        payload: PutPayload,
        opts: PutOptions,
    ) -> Result<PutResult> {
        self.inner.put_opts(location, payload, opts).await
    }

    async fn put_multipart_opts(
        &self,
        location: &Path,
        opts: PutMultipartOptions,
    ) -> Result<Box<dyn MultipartUpload>> {
        self.inner.put_multipart_opts(location, opts).await
    }

    async fn get_opts(&self, location: &Path, options: GetOptions) -> Result<GetResult> {
        self.inner.get_opts(location, options).await
    }

    fn delete_stream(
        &self,
        locations: BoxStream<'static, Result<Path>>,
    ) -> BoxStream<'static, Result<Path>> {
        let inner = self.inner.clone();
        let deletes = Arc::clone(&self.deletes);
        locations
            .try_collect::<Vec<_>>()
            .map_ok(move |locations| {
                deletes.lock().unwrap().push(locations.len());
                inner.delete_stream(futures::stream::iter(locations.into_iter().map(Ok)).boxed())
            })
            .try_flatten_stream()
            .boxed()
    }

    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, Result<ObjectMeta>> {
        self.inner.list(prefix)
    }

    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> Result<ListResult> {
        self.inner.list_with_delimiter(prefix).await
    }

    async fn copy_opts(&self, from: &Path, to: &Path, options: CopyOptions) -> Result<()> {
        self.inner.copy_opts(from, to, options).await
    }
}

#[tokio::test]
async fn routing_store_deletes_locations_in_batches() {
    let default = Arc::new(DeleteCountingStore::default());
    let write = Arc::new(DeleteCountingStore::default());
    let store = PrefixRoutingObjectStore::new(default.clone());
    let locations = |names: &[&str]| names.iter().map(|x| Ok(Path::from(*x))).collect::<Vec<_>>();
    let delete = |locations: Vec<Result<Path>>| {
        store
            .delete_stream(futures::stream::iter(locations).boxed())
            .try_collect::<Vec<_>>()
    };

    // Without routes, the stream is deleted by the default store.
    assert_eq!(
        delete(locations(&["a/1", "a/2", "a/3"]))
            .await
            .unwrap()
            .len(),
        3
    );
    assert_eq!(*default.deletes.lock().unwrap(), vec![3]);

    // With routes, the locations are grouped by store.
    store.set_route(Path::from("t"), "a", write.clone(), write.clone());
    default.deletes.lock().unwrap().clear();
    let many = (0..DELETE_GROUP_SIZE + 2)
        .map(|i| {
            if i % 2 == 0 {
                format!("t/{i}")
            } else {
                format!("a/{i}")
            }
        })
        .collect::<Vec<_>>();
    let many = many.iter().map(|x| x.as_str()).collect::<Vec<_>>();
    let deleted = delete(locations(&many)).await.unwrap();
    assert_eq!(deleted.len(), DELETE_GROUP_SIZE + 2);
    assert_eq!(
        *default.deletes.lock().unwrap(),
        vec![DELETE_GROUP_SIZE / 2, 1]
    );
    assert_eq!(
        *write.deletes.lock().unwrap(),
        vec![DELETE_GROUP_SIZE / 2, 1]
    );

    // The errors of the input are returned.
    let mut input = locations(&["t/x"]);
    input.push(Err(object_store::Error::NotImplemented {
        operation: "test".to_string(),
        implementer: "test".to_string(),
    }));
    assert!(delete(input).await.is_err());
}

#[tokio::test]
async fn vended_object_stores_are_registered_for_the_session_only() {
    let location = Url::parse("memory:///warehouse/items").unwrap();
    let other = Url::parse("memory:///warehouse/other/").unwrap();
    let path = Path::from("warehouse/items/_delta_log/0.json");
    let (fetch, _) = counting_fetch(None);

    let session = registry();
    let (stores, read, write, requests) = memory_stores();
    assert!(!stores.contains(&location, "table"));
    stores
        .install(
            &session,
            &location,
            "table",
            s3_credentials("k", None),
            fetch.clone(),
        )
        .unwrap();
    // The catalog issued a credential for writing the other location.
    let read_write = TableStorageCredentials {
        access: StorageAccess::ReadWrite,
        ..s3_credentials("k", None)
    };
    stores
        .install(&session, &other, "other", read_write, fetch)
        .unwrap();
    assert!(stores.contains(&location, "table"));
    assert!(stores.contains(&Url::parse("memory:///warehouse/items/").unwrap(), "table"));
    assert!(stores.contains(&other, "other"));
    assert!(!stores.contains(&location, "other"));
    assert!(!stores.contains(&Url::parse("memory:///warehouse").unwrap(), "table"));
    // The credentials for reading are given, and the object store for writing
    // is created when the location is first written.
    assert_eq!(
        *requests.lock().unwrap(),
        [
            (location.to_string(), StorageAccess::Read, true),
            (other.to_string(), StorageAccess::Read, true),
        ]
    );

    let store = session.get_store(&location).unwrap();
    store.put(&path, "commit".into()).await.unwrap();
    assert_eq!(
        requests.lock().unwrap()[2..],
        [(location.to_string(), StorageAccess::ReadWrite, false)]
    );
    assert_eq!(paths(write.as_ref(), None).await, vec![path.to_string()]);
    read.put(&path, "commit".into()).await.unwrap();
    assert_eq!(read_bytes(store.as_ref(), &path).await, b"commit");
    // The other locations of the bucket are accessed as before.
    store
        .put(&Path::from("warehouse/x"), "x".into())
        .await
        .unwrap();
    assert_eq!(paths(write.as_ref(), None).await.len(), 1);
    // A credential that was issued for writing is the first credential for writing.
    store
        .put(&Path::from("warehouse/other/x"), "x".into())
        .await
        .unwrap();
    assert_eq!(
        requests.lock().unwrap()[3..],
        [(other.to_string(), StorageAccess::ReadWrite, true)]
    );

    // Another session does not access the location with the credentials.
    let session = registry();
    let store = session.get_store(&location).unwrap();
    assert!(store.get(&path).await.is_err());

    assert!(stores.report_refused("table", "items", "forbidden"));
    assert!(!stores.report_refused("table", "items", "forbidden"));
    assert!(stores.report_refused("other", "items", "forbidden"));
}

#[tokio::test]
async fn vended_object_stores_follow_the_tables_of_the_owners() {
    let tab = Url::parse("memory:///b/tab").unwrap();
    let table = Url::parse("memory:///b/table").unwrap();
    let session = registry();
    let default = session.get_store(&tab).unwrap();
    let (stores, _, write, _) = memory_stores();
    let (fetch, _) = counting_fetch(None);
    stores
        .install(
            &session,
            &tab,
            "t",
            s3_credentials("k", None),
            fetch.clone(),
        )
        .unwrap();
    // A prefix does not cover a location whose last segment only starts with it.
    let store = session.get_store(&table).unwrap();
    for path in ["b/tab/x", "b/table/x"] {
        store.put(&Path::from(path), "x".into()).await.unwrap();
    }
    assert_eq!(paths(write.as_ref(), None).await, vec!["b/tab/x"]);
    assert_eq!(paths(default.as_ref(), None).await, vec!["b/table/x"]);
    assert!(!stores.contains(&table, "t"));

    // The table is created again at another location.
    stores
        .install(&session, &table, "t", s3_credentials("k", None), fetch)
        .unwrap();
    assert!(stores.contains(&table, "t"));
    assert!(!stores.contains(&tab, "t"));

    // The table is dropped.
    stores.set_not_issued(&tab, "t", StorageAccess::Read, Duration::from_secs(60));
    stores.set_not_issued(&tab, "u", StorageAccess::Read, Duration::from_secs(60));
    assert!(stores.is_not_issued(&tab, "t", StorageAccess::Read));
    assert!(!stores.is_not_issued(&tab, "t", StorageAccess::ReadWrite));
    assert!(!stores.is_not_issued(&table, "t", StorageAccess::Read));
    stores.remove("t");
    assert!(!stores.contains(&table, "t"));
    assert!(!stores.is_not_issued(&tab, "t", StorageAccess::Read));
    assert!(stores.is_not_issued(&tab, "u", StorageAccess::Read));
    store
        .put(&Path::from("b/table/y"), "y".into())
        .await
        .unwrap();
    assert_eq!(
        paths(default.as_ref(), None).await,
        vec!["b/table/x", "b/table/y"]
    );

    // What is remembered expires.
    stores.set_not_issued(&tab, "u", StorageAccess::Read, Duration::ZERO);
    assert!(!stores.is_not_issued(&tab, "u", StorageAccess::Read));
}

/// The object stores of a table are for the storage that the catalog names for the
/// table, and are not given a credential for another storage.
#[tokio::test]
async fn vended_object_stores_keep_the_storage_of_the_credential() {
    let credentials = |endpoint: Option<&str>| {
        s3_credentials_with_endpoint("key-value", None, endpoint.map(endpoint_url))
    };
    let created = Arc::new(Mutex::new(Vec::new()));
    let fetch_of_store = Arc::new(Mutex::new(None));
    let stores = {
        let (created, fetch_of_store) = (created.clone(), fetch_of_store.clone());
        VendedObjectStores::with_factory(Arc::new(move |request| {
            let endpoint = request.kind.s3_endpoint().map(|x| x.url.clone());
            created
                .lock()
                .unwrap()
                .push((request.location.to_string(), endpoint));
            *fetch_of_store.lock().unwrap() = Some(request.fetch);
            Ok(Arc::new(InMemory::new()) as Arc<dyn ObjectStore>)
        }))
    };
    let issued = Arc::new(Mutex::new(Some("http://a:9000")));
    let fetch: StorageCredentialFetch = {
        let issued = issued.clone();
        Arc::new(move |_| {
            let credentials = credentials(*issued.lock().unwrap());
            Box::pin(async move { Ok(credentials) })
        })
    };
    let session = registry();
    let a = Url::parse("s3://bucket/a").unwrap();
    let b = Url::parse("s3://bucket/b").unwrap();
    stores
        .install(
            &session,
            &b,
            "b",
            credentials(Some("http://b:9000")),
            fetch.clone(),
        )
        .unwrap();
    stores
        .install(
            &session,
            &a,
            "a",
            credentials(Some("http://a:9000")),
            fetch.clone(),
        )
        .unwrap();
    assert_eq!(
        *created.lock().unwrap(),
        [
            (b.to_string(), Some("http://b:9000".to_string())),
            (a.to_string(), Some("http://a:9000".to_string())),
        ]
    );
    let fetch_of_a = fetch_of_store.lock().unwrap().clone().unwrap();
    assert!(fetch_of_a(StorageAccess::Read).await.is_ok());
    assert!(stores.contains(&a, "a"));

    // The catalog issues a credential for another storage, or for AWS S3.
    for (changed, endpoint) in [(Some("http://c:9000"), Some("http://c:9000")), (None, None)] {
        *issued.lock().unwrap() = changed;
        let fetch_of_a = fetch_of_store.lock().unwrap().clone().unwrap();
        let error = fetch_of_a(StorageAccess::ReadWrite).await.unwrap_err();
        assert!(error.contains("another storage"), "{error}");
        assert!(!error.contains("key-value"), "{error}");
        assert!(!stores.contains(&a, "a"));
        assert!(stores.contains(&b, "b"));
        stores
            .install(&session, &a, "a", credentials(changed), fetch.clone())
            .unwrap();
        assert!(stores.contains(&a, "a"));
        assert_eq!(
            created.lock().unwrap().last().unwrap(),
            &(a.to_string(), endpoint.map(|x| x.to_string()))
        );
    }
}

#[tokio::test]
async fn install_rejects_s3_endpoint_with_userinfo() {
    let session = registry();
    let (stores, _, _, _) = memory_stores();
    let (fetch, _) = counting_fetch(None);
    let location = Url::parse("s3://bucket/table").unwrap();
    let creds = s3_credentials_with_endpoint(
        "k",
        None,
        Some(endpoint_url("https://user:secret-pass@minio:9000")),
    );
    let err = stores
        .install(&session, &location, "t", creds, fetch)
        .unwrap_err()
        .to_string();
    assert!(!err.contains("secret-pass"), "{err}");
    assert!(!stores.contains(&location, "t"));
    assert_eq!(stores.routes_version(), 0);
}

#[tokio::test]
async fn multipart_store_preserved_for_vended_and_non_vended_paths_in_same_bucket() {
    let session_registry = Arc::new(registry());
    let bucket_url = Url::parse("memory:///").unwrap();
    let vended_url = Url::parse("memory:///warehouse/vended").unwrap();
    let refused_url = Url::parse("memory:///warehouse/refused").unwrap();
    let plain_url = Url::parse("memory:///warehouse/plain").unwrap();

    // Capture the bucket's default store before installing any vended route.
    let default_store = session_registry.get_store(&bucket_url).unwrap();
    assert!(
        session_registry
            .multipart_store(&bucket_url)
            .unwrap()
            .is_some()
    );

    let vended_read = Arc::new(InMemory::new());
    let vended_write = Arc::new(InMemory::new());
    let factory: StorePairFactory = {
        let (read, write) = (vended_read.clone(), vended_write.clone());
        Arc::new(move |request| match request.access {
            StorageAccess::Read => Ok((read.clone(), Some(read.clone()))),
            StorageAccess::ReadWrite => Ok((write.clone(), Some(write.clone()))),
        })
    };
    let stores = VendedObjectStores::with_multipart_factory(factory)
        .with_dynamic_registry(Arc::clone(&session_registry));
    let (fetch, _) = counting_fetch(None);
    stores
        .install(
            session_registry.as_ref(),
            &vended_url,
            "vended",
            s3_credentials("k", None),
            fetch,
        )
        .unwrap();
    stores
        .install_not_issued(
            session_registry.as_ref(),
            &refused_url,
            "refused",
            "no privilege",
        )
        .unwrap();

    let multipart = session_registry
        .multipart_store(&plain_url)
        .unwrap()
        .unwrap();

    // 1. Multipart upload to a vended prefix routes to `vended_write`, not `default_store`.
    let vended_path = Path::from("warehouse/vended/part-0.parquet");
    upload_multipart(multipart.as_ref(), &vended_path, &["hello ", "vended"]).await;
    assert_eq!(
        read_bytes(vended_write.as_ref(), &vended_path).await,
        b"hello vended"
    );
    assert!(default_store.head(&vended_path).await.is_err());

    // 2. Multipart upload to a non-vended prefix in the same bucket routes to `default_store`.
    let plain_path = Path::from("warehouse/plain/part-0.parquet");
    upload_multipart(multipart.as_ref(), &plain_path, &["plain-data"]).await;
    assert_eq!(
        read_bytes(default_store.as_ref(), &plain_path).await,
        b"plain-data"
    );
    assert!(vended_write.head(&plain_path).await.is_err());

    // 3. Multipart upload to a `not_issued` prefix still uses `default_store`'s multipart.
    let refused_path = Path::from("warehouse/refused/part-0.parquet");
    upload_multipart(multipart.as_ref(), &refused_path, &["ambient-data"]).await;
    assert_eq!(
        read_bytes(default_store.as_ref(), &refused_path).await,
        b"ambient-data"
    );

    // 4. Aborting a multipart upload routes to the matching store.
    let abort_id = multipart.create_multipart(&vended_path).await.unwrap();
    multipart
        .abort_multipart(&vended_path, &abort_id)
        .await
        .unwrap();
    assert!(
        multipart
            .complete_multipart(&vended_path, &abort_id, vec![])
            .await
            .is_err()
    );

    // 5. `file:///` (which has no default multipart store) keeps `multipart_store == None`
    // when only a non-multipart route is installed.
    let file_url = Url::parse("file:///tmp/sail-vended-no-multipart").unwrap();
    let (plain_stores, _, _, _) = memory_stores();
    let plain_stores = plain_stores.with_dynamic_registry(Arc::clone(&session_registry));
    let (fetch2, _) = counting_fetch(None);
    plain_stores
        .install(
            session_registry.as_ref(),
            &file_url,
            "local",
            s3_credentials("k", None),
            fetch2,
        )
        .unwrap();
    assert!(
        session_registry
            .multipart_store(&file_url)
            .unwrap()
            .is_none()
    );
}

#[tokio::test]
async fn canonical_scheme_shares_routes_and_preserves_authority_case() {
    let session_registry = Arc::new(registry());
    let (stores, read, write, _) = memory_stores();
    let stores = stores.with_dynamic_registry(Arc::clone(&session_registry));
    let (fetch, _) = counting_fetch(None);

    let s3 = Url::parse("s3://my-bucket/warehouse/items").unwrap();
    let s3a = Url::parse("s3a://my-bucket/warehouse/items/").unwrap();
    let s3n = Url::parse("s3n://my-bucket/warehouse/items").unwrap();
    let s3_mixed = Url::parse("s3://My-Bucket/warehouse/items").unwrap();
    stores
        .install(
            session_registry.as_ref(),
            &s3a,
            "s3_table",
            s3_credentials("k", None),
            fetch.clone(),
        )
        .unwrap();
    assert!(stores.contains(&s3, "s3_table"));
    assert!(stores.contains(&s3a, "s3_table"));
    assert!(stores.contains(&s3n, "s3_table"));
    // S3 preserves exact bucket name case so distinct bucket names never collide.
    assert!(!stores.contains(&s3_mixed, "s3_table"));

    let store_s3 = session_registry.get_store(&s3).unwrap();
    let store_s3a = session_registry.get_store(&s3a).unwrap();
    let store_s3n = session_registry.get_store(&s3n).unwrap();
    let store_s3_mixed = session_registry.get_store(&s3_mixed).unwrap();
    assert!(Arc::ptr_eq(&store_s3, &store_s3a));
    assert!(Arc::ptr_eq(&store_s3, &store_s3n));
    assert!(!Arc::ptr_eq(&store_s3, &store_s3_mixed));
    assert!(session_registry.multipart_store(&s3).unwrap().is_some());
    assert!(session_registry.multipart_store(&s3a).unwrap().is_some());

    let path = Path::from("warehouse/items/data.parquet");
    store_s3.put(&path, "from-s3".into()).await.unwrap();
    assert_eq!(read_bytes(write.as_ref(), &path).await, b"from-s3");
    read.put(&path, "read-s3".into()).await.unwrap();
    assert_eq!(read_bytes(store_s3n.as_ref(), &path).await, b"read-s3");

    // `credentials` matches across `s3a://my-bucket` and `s3://my-bucket`,
    // and rejects a different bucket case `s3://My-Bucket`.
    let routes = stores.routes().unwrap();
    let request = StorageCredentialsRequest {
        token: Arc::from(routes.token.as_slice()),
        owner: "s3_table".to_string(),
        location: s3.to_string(),
        access: StorageAccess::Read,
    };
    assert!(stores.credentials(&request).await.is_ok());
    let wrong_case_request = StorageCredentialsRequest {
        token: Arc::from(routes.token.as_slice()),
        owner: "s3_table".to_string(),
        location: s3_mixed.to_string(),
        access: StorageAccess::Read,
    };
    assert!(stores.credentials(&wrong_case_request).await.is_err());

    // `abfs://` and `abfss://` share routes and negative cache entries for identical
    // authorities while keeping different authority case distinct.
    let abfs_other = Url::parse("abfs://container@other.dfs.core.windows.net/warehouse/t").unwrap();
    let abfss_lower =
        Url::parse("abfss://container@myaccount.dfs.core.windows.net/warehouse/t/").unwrap();
    let abfs_lower =
        Url::parse("abfs://container@myaccount.dfs.core.windows.net/warehouse/t").unwrap();
    let abfss_upper =
        Url::parse("abfss://container@MyAccount.dfs.core.windows.net/warehouse/t").unwrap();
    stores.set_not_issued(
        &abfss_lower,
        "az_table",
        StorageAccess::Read,
        Duration::from_secs(60),
    );
    assert!(stores.is_not_issued(&abfs_lower, "az_table", StorageAccess::Read));
    assert!(stores.is_not_issued(&abfss_lower, "az_table", StorageAccess::Read));
    assert!(!stores.is_not_issued(&abfss_upper, "az_table", StorageAccess::Read));
    assert!(!stores.is_not_issued(&abfs_other, "az_table", StorageAccess::Read));
    stores
        .install(
            session_registry.as_ref(),
            &abfss_lower,
            "az_table",
            TableStorageCredentials {
                credential: StorageCredential::AzureSas {
                    token: "?sv=2024-01-01&sig=abc".to_string(),
                },
                expires_at_ms: None,
                access: StorageAccess::Read,
            },
            fetch.clone(),
        )
        .unwrap();
    assert!(stores.contains(&abfs_lower, "az_table"));
    assert!(stores.contains(&abfss_lower, "az_table"));
    assert!(!stores.contains(&abfss_upper, "az_table"));
    assert!(Arc::ptr_eq(
        &session_registry.get_store(&abfs_lower).unwrap(),
        &session_registry.get_store(&abfss_lower).unwrap(),
    ));
    assert!(!Arc::ptr_eq(
        &session_registry.get_store(&abfs_lower).unwrap(),
        &session_registry.get_store(&abfss_upper).unwrap(),
    ));

    // `gcs://` and `gs://` share routes for matching bucket case while keeping
    // different bucket case distinct.
    let gcs_lower = Url::parse("gcs://mygcsbucket/warehouse/g").unwrap();
    let gs_lower = Url::parse("gs://mygcsbucket/warehouse/g/").unwrap();
    let gs_upper = Url::parse("gs://MyGcsBucket/warehouse/g").unwrap();
    stores
        .install(
            session_registry.as_ref(),
            &gcs_lower,
            "gcs_table",
            TableStorageCredentials {
                credential: StorageCredential::GcsOauth {
                    token: "tok".to_string(),
                },
                expires_at_ms: None,
                access: StorageAccess::Read,
            },
            fetch,
        )
        .unwrap();
    assert!(stores.contains(&gs_lower, "gcs_table"));
    assert!(!stores.contains(&gs_upper, "gcs_table"));
    assert!(Arc::ptr_eq(
        &session_registry.get_store(&gcs_lower).unwrap(),
        &session_registry.get_store(&gs_lower).unwrap(),
    ));
    assert!(!Arc::ptr_eq(
        &session_registry.get_store(&gs_lower).unwrap(),
        &session_registry.get_store(&gs_upper).unwrap(),
    ));
}

#[tokio::test]
async fn install_all_routes_multiple_prefixes_longest_match_and_cleans_on_remove() {
    let root = Url::parse("s3://bucket-a/warehouse/db/t1").unwrap();
    let sub = Url::parse("s3://bucket-a/warehouse/db/t1/data").unwrap();
    let ext = Url::parse("s3://bucket-b/external/imported").unwrap();

    let root_store = Arc::new(InMemory::new());
    let sub_store = Arc::new(InMemory::new());
    let ext_store = Arc::new(InMemory::new());
    let factory = key_routed_factory(
        vec![
            ("key-root", root_store.clone()),
            ("key-sub", sub_store.clone()),
            ("key-ext", ext_store.clone()),
        ],
        None,
    );

    let stores = Arc::new(VendedObjectStores::with_factory(factory));
    let session_registry = registry();
    let (fetch, _) = counting_fetch(None);
    let cred = |key: &str| TableStorageCredentials {
        access: StorageAccess::ReadWrite,
        ..s3_credentials(key, None)
    };

    stores
        .install_all(
            &session_registry,
            "t1",
            vec![
                (root.clone(), cred("key-root"), fetch.clone()),
                (sub.clone(), cred("key-sub"), fetch.clone()),
                (ext.clone(), cred("key-ext"), fetch.clone()),
            ],
        )
        .unwrap();

    assert_eq!(stores.routes_version(), 1);
    assert!(stores.contains(&root, "t1"));
    assert!(stores.contains(&sub, "t1"));
    assert!(stores.contains(&ext, "t1"));

    let store_a = session_registry.get_store(&root).unwrap();
    let store_b = session_registry.get_store(&ext).unwrap();
    let meta_path = Path::from("warehouse/db/t1/metadata/v1.json");
    let data_path = Path::from("warehouse/db/t1/data/part-0.parquet");
    let ext_path = Path::from("external/imported/part-1.parquet");
    store_a.put(&meta_path, "meta".into()).await.unwrap();
    store_a.put(&data_path, "data".into()).await.unwrap();
    store_b.put(&ext_path, "ext".into()).await.unwrap();

    assert_eq!(
        paths(root_store.as_ref(), None).await,
        vec![meta_path.to_string()]
    );
    assert_eq!(
        paths(sub_store.as_ref(), None).await,
        vec![data_path.to_string()]
    );
    assert_eq!(
        paths(ext_store.as_ref(), None).await,
        vec![ext_path.to_string()]
    );

    let routes = stores.routes().unwrap();
    assert_eq!(routes.routes.len(), 3);
    let token = Arc::from(routes.token.as_slice());
    for (loc, expected_key) in [
        ("s3://bucket-a/warehouse/db/t1", "key-root"),
        ("s3a://bucket-a/warehouse/db/t1/data/", "key-sub"),
        (
            "s3://bucket-a/warehouse/db/t1/data/part-0.parquet",
            "key-sub",
        ),
        ("s3://bucket-a/warehouse/db/t1/metadata/v1.json", "key-root"),
        ("s3://bucket-b/external/imported", "key-ext"),
        ("s3://bucket-b/external/imported/part-1.parquet", "key-ext"),
    ] {
        let got = stores
            .credentials(&StorageCredentialsRequest {
                token: Arc::clone(&token),
                owner: "t1".to_string(),
                location: loc.to_string(),
                access: StorageAccess::Read,
            })
            .await
            .unwrap();
        assert_eq!(got, s3_credentials(expected_key, None), "loc={loc}");
    }
    assert!(matches!(
        stores
            .credentials(&StorageCredentialsRequest {
                token: Arc::clone(&token),
                owner: "t1".to_string(),
                location: "s3://bucket-a/warehouse/db/t2/file".to_string(),
                access: StorageAccess::Read,
            })
            .await,
        Err(StorageCredentialsError::Unavailable(_))
    ));

    stores.remove("t1");
    assert_eq!(stores.routes_version(), 2);
    assert!(!stores.contains(&root, "t1"));
    assert!(!stores.contains(&sub, "t1"));
    assert!(!stores.contains(&ext, "t1"));
    assert!(stores.routes().unwrap().routes.is_empty());
}

#[tokio::test]
async fn install_all_refreshes_in_place_without_bumping_routes_version_or_rebuilding_stores() {
    let root = Url::parse("s3://bucket-a/warehouse/t1").unwrap();
    let sub = Url::parse("s3://bucket-a/warehouse/t1/data").unwrap();
    let created_count = Arc::new(Mutex::new(0usize));
    let factory: VendedStoreFactory = {
        let created_count = Arc::clone(&created_count);
        Arc::new(move |_| {
            *created_count.lock().unwrap() += 1;
            Ok(Arc::new(InMemory::new()) as Arc<dyn ObjectStore>)
        })
    };
    let stores = VendedObjectStores::with_factory(factory);
    let session_registry = registry();
    let (fetch, _) = counting_fetch(None);
    let now = now_ms();
    let cred = |key: &str, exp_offset_ms: i64, endpoint: Option<&str>| {
        let ep = endpoint.map(|url| S3Endpoint {
            url: url.to_string(),
            region: Some("us-east-1".to_string()),
            path_style_access: Some(true),
        });
        TableStorageCredentials {
            access: StorageAccess::ReadWrite,
            ..s3_credentials_with_endpoint(key, Some(now + exp_offset_ms), ep)
        }
    };

    stores
        .install_all(
            &session_registry,
            "t1",
            vec![
                (
                    root.clone(),
                    cred("root-v1", 600_000, Some("http://s3:9000")),
                    fetch.clone(),
                ),
                (
                    sub.clone(),
                    cred("sub-v1", 600_000, Some("http://s3:9000")),
                    fetch.clone(),
                ),
            ],
        )
        .unwrap();
    assert_eq!(stores.routes_version(), 1);
    assert_eq!(*created_count.lock().unwrap(), 2);

    let root_alias = Url::parse("s3a://bucket-a/warehouse/t1/").unwrap();
    stores
        .install_all(
            &session_registry,
            "t1",
            vec![
                (
                    root_alias,
                    cred("root-v2", 1_200_000, Some("http://s3:9000")),
                    fetch.clone(),
                ),
                (
                    sub.clone(),
                    cred("sub-v2", 1_200_000, Some("http://s3:9000")),
                    fetch.clone(),
                ),
            ],
        )
        .unwrap();
    assert_eq!(stores.routes_version(), 1);
    assert_eq!(*created_count.lock().unwrap(), 2);

    let token = Arc::from(stores.routes().unwrap().token.as_slice());
    let refreshed_root = stores
        .credentials(&StorageCredentialsRequest {
            token: Arc::clone(&token),
            owner: "t1".to_string(),
            location: root.to_string(),
            access: StorageAccess::ReadWrite,
        })
        .await
        .unwrap();
    assert_eq!(
        refreshed_root,
        cred("root-v2", 1_200_000, Some("http://s3:9000"))
    );

    // Changing storage endpoint forces a rebuild and bumps `routes_version`.
    stores
        .install_all(
            &session_registry,
            "t1",
            vec![
                (
                    root.clone(),
                    cred("root-v3", 1_200_000, Some("http://s3-other:9000")),
                    fetch.clone(),
                ),
                (
                    sub.clone(),
                    cred("sub-v3", 1_200_000, Some("http://s3-other:9000")),
                    fetch.clone(),
                ),
            ],
        )
        .unwrap();
    assert_eq!(stores.routes_version(), 2);
    assert_eq!(*created_count.lock().unwrap(), 4);

    // Changing the prefix set (removing `sub`) forces a rebuild and bumps `routes_version`.
    stores
        .install_all(
            &session_registry,
            "t1",
            vec![(
                root.clone(),
                cred("root-v4", 1_200_000, Some("http://s3-other:9000")),
                fetch,
            )],
        )
        .unwrap();
    assert_eq!(stores.routes_version(), 3);
    assert!(stores.contains(&root, "t1"));
    assert!(!stores.contains(&sub, "t1"));
}

#[tokio::test]
async fn install_clears_stale_not_issued_and_reported_refused_state() {
    let session = registry();
    let (stores, _, _, _) = memory_stores();
    let (fetch, _) = counting_fetch(None);
    let loc = Url::parse("memory:///warehouse/t").unwrap();

    assert!(stores.report_refused("t", "db.t", "403 Forbidden"));
    assert!(!stores.report_refused("t", "db.t", "403 Forbidden"));
    stores.set_not_issued(&loc, "t", StorageAccess::Read, Duration::from_secs(300));
    stores
        .install_not_issued(&session, &loc, "t", "403 Forbidden")
        .unwrap();
    assert!(stores.is_not_issued(&loc, "t", StorageAccess::Read));

    // Installing vended credentials must clear both `not_issued` and `reported_refused`.
    stores
        .install(&session, &loc, "t", s3_credentials("k1", None), fetch)
        .unwrap();
    assert!(stores.contains(&loc, "t"));
    assert!(!stores.is_not_issued(&loc, "t", StorageAccess::Read));
    assert!(stores.report_refused("t", "db.t", "new refusal"));
}

#[test]
fn vended_gcs_and_azure_builders_rewrite_gcs_scheme_and_disable_skip_signature() {
    use object_store::StaticCredentialProvider;
    use object_store::azure::{AzureConfigKey, AzureCredential, MicrosoftAzureBuilder};
    use object_store::gcp::{GcpCredential, GoogleCloudStorageBuilder, GoogleConfigKey};

    let gcs_url = Url::parse("gcs://my-gcs-bucket/warehouse/table").unwrap();
    let gcp_provider = Arc::new(StaticCredentialProvider::new(GcpCredential {
        bearer: "ya29.test-token".to_string(),
    }));
    let gcs_builder = crate::vended::apply_vended_gcs_builder(
        GoogleCloudStorageBuilder::new().with_skip_signature(true),
        &gcs_url,
        gcp_provider,
    );
    assert_eq!(
        gcs_builder
            .get_config_value(&GoogleConfigKey::SkipSignature)
            .as_deref(),
        Some("false")
    );
    // `gcs://` was rewritten to `gs://`, so `build()` succeeds instead of rejecting the scheme.
    gcs_builder.build().unwrap();

    let azure_provider = Arc::new(StaticCredentialProvider::new(AzureCredential::SASToken(
        vec![("sv".to_string(), "2024-01-01".to_string())],
    )));
    let azure_builder = crate::vended::apply_vended_azure_builder(
        MicrosoftAzureBuilder::new().with_skip_signature(true),
        "abfss://container@account.dfs.core.windows.net/warehouse/table".to_string(),
        azure_provider,
    );
    assert_eq!(
        azure_builder
            .get_config_value(&AzureConfigKey::SkipSignature)
            .as_deref(),
        Some("false")
    );
    azure_builder.build().unwrap();
}

#[tokio::test]
async fn invalidate_not_issued_from_error_matches_only_reporting_table() {
    let session = registry();
    let (stores, _, _, _) = memory_stores();
    let loc_a = Url::parse("memory:///warehouse/t_a").unwrap();
    let loc_b = Url::parse("memory:///warehouse/t_b").unwrap();
    let reason_a = "the catalog did not issue storage credentials for table uc.default.t_a, so the storage credentials of the environment were used: UC_REFUSED_WRITE_403";
    let reason_b = "the catalog did not issue storage credentials for table uc.default.t_b, so the storage credentials of the environment were used: UC_REFUSED_OTHER";

    stores.set_not_issued(
        &loc_a,
        "owner_a",
        StorageAccess::Read,
        Duration::from_secs(300),
    );
    stores.set_not_issued(
        &loc_a,
        "owner_a",
        StorageAccess::ReadWrite,
        Duration::from_secs(300),
    );
    stores
        .install_not_issued(&session, &loc_a, "owner_a", reason_a)
        .unwrap();

    stores.set_not_issued(
        &loc_b,
        "owner_b",
        StorageAccess::ReadWrite,
        Duration::from_secs(300),
    );
    stores
        .install_not_issued(&session, &loc_b, "owner_b", reason_b)
        .unwrap();

    // Unrelated worker failure does not invalidate any negative cache entry.
    assert!(!stores.invalidate_not_issued_from_error("task error: division by zero"));
    assert!(stores.is_not_issued(&loc_a, "owner_a", StorageAccess::Read));
    assert!(stores.is_not_issued(&loc_a, "owner_a", StorageAccess::ReadWrite));
    assert!(stores.is_not_issued(&loc_b, "owner_b", StorageAccess::ReadWrite));

    // Worker 403 containing `({reason_a})` invalidates `owner_a` (Read and ReadWrite) only.
    let worker_error = format!(
        "task error: External: PermissionDenied: Error performing PUT ... 403 Forbidden ({reason_a})"
    );
    assert!(stores.invalidate_not_issued_from_error(&worker_error));
    assert!(!stores.is_not_issued(&loc_a, "owner_a", StorageAccess::Read));
    assert!(!stores.is_not_issued(&loc_a, "owner_a", StorageAccess::ReadWrite));
    assert!(stores.is_not_issued(&loc_b, "owner_b", StorageAccess::ReadWrite));

    // Repeated call with the same error is a no-op once already invalidated.
    assert!(!stores.invalidate_not_issued_from_error(&worker_error));
}

#[tokio::test]
async fn prefix_routing_matches_percent_encoded_and_decoded_paths_for_spaces_and_utf8() {
    let default_store = Arc::new(InMemory::new());
    let ancestor_store = Arc::new(InMemory::new());
    let space_store = Arc::new(InMemory::new());
    let utf8_store = Arc::new(InMemory::new());
    let routing = PrefixRoutingObjectStore::new(Arc::clone(&default_store) as Arc<dyn ObjectStore>);

    let ancestor_url = Url::parse("s3://bucket/ice/db").unwrap();
    let space_url = Url::parse("s3://bucket/ice/db/sp4/my table").unwrap();
    let utf8_url = Url::parse("s3://bucket/ice/db/sp5/café").unwrap();

    routing.set_route(
        Path::from_url_path(ancestor_url.path()).unwrap(),
        "ancestor",
        Arc::clone(&ancestor_store) as Arc<dyn ObjectStore>,
        Arc::clone(&ancestor_store) as Arc<dyn ObjectStore>,
    );
    routing.set_route(
        Path::from_url_path(space_url.path()).unwrap(),
        "space_tbl",
        Arc::clone(&space_store) as Arc<dyn ObjectStore>,
        Arc::clone(&space_store) as Arc<dyn ObjectStore>,
    );
    routing.set_route(
        Path::from_url_path(utf8_url.path()).unwrap(),
        "utf8_tbl",
        Arc::clone(&utf8_store) as Arc<dyn ObjectStore>,
        Arc::clone(&utf8_store) as Arc<dyn ObjectStore>,
    );

    // 1. Delta-style decoded path (`Path::from_url_path`) routes to `space_store` / `utf8_store`.
    let delta_space = Path::from_url_path("/ice/db/sp4/my%20table/part-0.parquet").unwrap();
    routing
        .put(&delta_space, "delta-space".into())
        .await
        .unwrap();
    assert!(space_store.get(&delta_space).await.is_ok());
    assert!(ancestor_store.get(&delta_space).await.is_err());

    let delta_utf8 = Path::from_url_path("/ice/db/sp5/caf%C3%A9/part-0.parquet").unwrap();
    routing.put(&delta_utf8, "delta-utf8".into()).await.unwrap();
    assert!(utf8_store.get(&delta_utf8).await.is_ok());
    assert!(ancestor_store.get(&delta_utf8).await.is_err());

    // 2. Iceberg-style percent-preserved path (`Path::parse`) ALSO routes to the more-specific
    //    `space_store` / `utf8_store` rather than falling back to `ancestor_store` or `default_store`.
    let iceberg_space = Path::parse("ice/db/sp4/my%20table/metadata/v1.metadata.json").unwrap();
    routing
        .put(&iceberg_space, "ice-space".into())
        .await
        .unwrap();
    assert!(space_store.get(&iceberg_space).await.is_ok());
    assert!(ancestor_store.get(&iceberg_space).await.is_err());
    assert!(default_store.get(&iceberg_space).await.is_err());
    assert_eq!(read_bytes(&routing, &iceberg_space).await, b"ice-space");

    let iceberg_utf8 = Path::parse("ice/db/sp5/caf%C3%A9/metadata/v1.metadata.json").unwrap();
    routing.put(&iceberg_utf8, "ice-utf8".into()).await.unwrap();
    assert!(utf8_store.get(&iceberg_utf8).await.is_ok());
    assert!(ancestor_store.get(&iceberg_utf8).await.is_err());
    assert!(default_store.get(&iceberg_utf8).await.is_err());

    // 3. Encoded dot-traversal (`%2e%2e`) fails `Path::from_url_path` and never hijacks another route.
    let traversal = Path::parse("other/%2e%2e/ice/db/sp4/my%20table/x.parquet").unwrap();
    routing
        .put(&traversal, "default-only".into())
        .await
        .unwrap();
    assert!(default_store.get(&traversal).await.is_ok());
    assert!(space_store.get(&traversal).await.is_err());
}

#[tokio::test]
async fn invalidate_not_issued_from_error_handles_truncated_4kib_reason() {
    let session = registry();
    let (stores, _, _, _) = memory_stores();
    let loc_a = Url::parse("memory:///warehouse/t_long_a").unwrap();
    let loc_b = Url::parse("memory:///warehouse/t_long_b").unwrap();
    let loc_c = Url::parse("memory:///warehouse/t_long_c").unwrap();
    let body = "R".repeat(4096);
    let reason_a = format!(
        "the catalog did not issue storage credentials for table uc.default.t_long_a, so the storage credentials of the environment were used: {body}END_A"
    );
    // Same 4 KiB tail as `reason_a`, different table name in the leading prefix.
    let reason_b = format!(
        "the catalog did not issue storage credentials for table uc.default.t_long_b, so the storage credentials of the environment were used: {body}END_A"
    );
    // Same leading prefix as `reason_a`, different trailing suffix.
    let reason_c = format!(
        "the catalog did not issue storage credentials for table uc.default.t_long_a, so the storage credentials of the environment were used: {body}END_C"
    );

    for (loc, owner, reason) in [
        (&loc_a, "owner_a", &reason_a),
        (&loc_b, "owner_b", &reason_b),
        (&loc_c, "owner_c", &reason_c),
    ] {
        stores.set_not_issued(
            loc,
            owner,
            StorageAccess::ReadWrite,
            Duration::from_secs(300),
        );
        stores
            .install_not_issued(&session, loc, owner, reason)
            .unwrap();
    }

    // Simulate `TaskMonitor` head+tail truncation at 4096 bytes with `\n[truncated]\n`.
    let full_error = format!(
        "task error: External: PermissionDenied: Error performing PUT 403 Forbidden ({reason_a})"
    );
    let truncated_error = format!(
        "{}\n[truncated]\n{}",
        &full_error[..1360],
        &full_error[full_error.len() - 2720..]
    );
    assert!(truncated_error.len() <= 4096);
    assert!(!truncated_error.contains(&reason_a));

    assert!(stores.invalidate_not_issued_from_error(&truncated_error));
    assert!(!stores.is_not_issued(&loc_a, "owner_a", StorageAccess::ReadWrite));
    assert!(stores.is_not_issued(&loc_b, "owner_b", StorageAccess::ReadWrite));
    assert!(stores.is_not_issued(&loc_c, "owner_c", StorageAccess::ReadWrite));
}

#[tokio::test]
async fn prefix_routing_prefers_exact_literal_route_over_percent_decoded_fallback() {
    let default_store = Arc::new(InMemory::new());
    let literal_store = Arc::new(InMemory::new());
    let space_store = Arc::new(InMemory::new());
    let routing = PrefixRoutingObjectStore::new(Arc::clone(&default_store) as Arc<dyn ObjectStore>);

    // Literal `%20` prefix is registered FIRST (lower seq); decoded space prefix is registered
    // SECOND (higher seq).
    let literal_url = Url::parse("s3://bucket/ice/db/my%2520table").unwrap();
    let space_url = Url::parse("s3://bucket/ice/db/my table").unwrap();
    let literal_prefix = Path::from_url_path(literal_url.path()).unwrap();
    let space_prefix = Path::from_url_path(space_url.path()).unwrap();
    assert_eq!(literal_prefix.as_ref(), "ice/db/my%20table");
    assert_eq!(space_prefix.as_ref(), "ice/db/my table");

    routing.set_route(
        literal_prefix,
        "literal_owner",
        Arc::clone(&literal_store) as Arc<dyn ObjectStore>,
        Arc::clone(&literal_store) as Arc<dyn ObjectStore>,
    );
    routing.set_route(
        space_prefix.clone(),
        "space_owner",
        Arc::clone(&space_store) as Arc<dyn ObjectStore>,
        Arc::clone(&space_store) as Arc<dyn ObjectStore>,
    );

    // 1. Exact literal match wins over later-inserted percent-decoded route.
    let encoded_path = Path::parse("ice/db/my%20table/file.parquet").unwrap();
    routing
        .put(&encoded_path, "literal-wins".into())
        .await
        .unwrap();
    assert!(literal_store.get(&encoded_path).await.is_ok());
    assert!(space_store.get(&encoded_path).await.is_err());

    // 2. When ONLY `ice/db/my table` is registered, Iceberg's percent-preserved path still
    //    falls back to matching the decoded route.
    let space_only_routing =
        PrefixRoutingObjectStore::new(Arc::clone(&default_store) as Arc<dyn ObjectStore>);
    let space_only_store = Arc::new(InMemory::new());
    space_only_routing.set_route(
        space_prefix,
        "space_owner",
        Arc::clone(&space_only_store) as Arc<dyn ObjectStore>,
        Arc::clone(&space_only_store) as Arc<dyn ObjectStore>,
    );
    space_only_routing
        .put(&encoded_path, "decoded-fallback".into())
        .await
        .unwrap();
    assert!(space_only_store.get(&encoded_path).await.is_ok());
    assert!(default_store.get(&encoded_path).await.is_err());
}
