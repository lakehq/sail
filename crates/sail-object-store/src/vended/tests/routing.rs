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
    ObjectStoreExt, PutMultipartOptions, PutOptions, PutPayload, PutResult, Result, UploadPart,
};
use sail_common_datafusion::catalog::{
    S3Endpoint, StorageAccess, StorageCredential, TableStorageCredentials,
};
use url::Url;

use super::{
    counting_fetch, endpoint_url, key_routed_factory, memory_stores, now_ms, paths, read_bytes,
    registry, s3_credentials, s3_credentials_with_endpoint, session_fetch, upload_multipart,
};
use crate::vended::routing::{DELETE_GROUP_SIZE, PrefixRoutingObjectStore, explain_not_issued};
use crate::vended::{
    FailedNotIssuedRoute, StorageCredentialFetch, StorageCredentialsError,
    StorageCredentialsRequest, StorePairFactory, VendedObjectStores, VendedStoreFactory,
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
    assert!(!store.is_active_read_route(&Path::from("data/items"), "a"));
    assert!(store.is_active_read_route(&Path::from("data/items"), "c"));
    assert!(!store.is_active_write_route(&Path::from("data/items"), "a"));
    assert!(store.is_active_write_route(&Path::from("data/items"), "c"));
    assert!(store.get(&path).await.is_err());

    // Removing owner "c" restores owner "a"'s route cleanly.
    store.remove_routes("c");
    assert!(store.has_route(&Path::from("data/items"), "a"));
    assert!(store.is_active_read_route(&Path::from("data/items"), "a"));
    assert!(store.is_active_write_route(&Path::from("data/items"), "a"));
    assert!(!store.has_route(&Path::from("data/items"), "c"));
    assert!(!store.is_active_read_route(&Path::from("data/items"), "c"));
    assert!(!store.is_active_write_route(&Path::from("data/items"), "c"));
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
            StorageAccess::ReadWrite,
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
async fn install_all_reuses_compatible_routes_in_place_and_bumps_version_on_rotation() {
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

    // Reloading unchanged credentials (including via a scheme alias or with an extended
    // expiration) reuses routes in place without bumping `routes_version` or rebuilding stores.
    let root_alias = Url::parse("s3a://bucket-a/warehouse/t1/").unwrap();
    stores
        .install_all(
            &session_registry,
            "t1",
            vec![
                (
                    root_alias.clone(),
                    cred("root-v1", 900_000, Some("http://s3:9000")),
                    fetch.clone(),
                ),
                (
                    sub.clone(),
                    cred("sub-v1", 900_000, Some("http://s3:9000")),
                    fetch.clone(),
                ),
            ],
        )
        .unwrap();
    assert_eq!(stores.routes_version(), 1);
    assert_eq!(*created_count.lock().unwrap(), 2);

    // Reloading rotated credentials updates in place without rebuilding driver stores,
    // while bumping `routes_version` so workers drop stale cached credentials.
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
    assert_eq!(stores.routes_version(), 2);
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
    assert_eq!(stores.routes_version(), 3);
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
    assert_eq!(stores.routes_version(), 4);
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
        .install_not_issued(&session, &loc, "t", StorageAccess::Read, "403 Forbidden")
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
fn vended_gcs_and_azure_builders_isolate_ambient_creds_and_rewrite_schemes() {
    use object_store::azure::{AzureConfigKey, AzureCredential, AzureCredentialProvider};
    use object_store::gcp::{GcpCredential, GoogleConfigKey};
    use object_store::{ClientConfigKey, StaticCredentialProvider};

    // GCS: ignores bare `SERVICE_ACCOUNT` / `GOOGLE_SERVICE_ACCOUNT*`, keeps `GOOGLE_BASE_URL`
    // and `Client(_)` options, rewrites `gcs://` -> `gs://`, and disables `skip_signature`.
    let gcs_url = Url::parse("gcs://my-gcs-bucket/warehouse/table").unwrap();
    let gcp_provider = Arc::new(StaticCredentialProvider::new(GcpCredential {
        bearer: "ya29.test-token".to_string(),
    }));
    let gcs_builder = crate::vended::apply_vended_gcs_builder(
        crate::vended::vended_gcs_builder_from_vars([
            ("SERVICE_ACCOUNT", "/nonexistent/sa.json"),
            ("GOOGLE_SERVICE_ACCOUNT", "/nonexistent/sa.json"),
            ("GOOGLE_SERVICE_ACCOUNT_KEY", "{not-json}"),
            ("GOOGLE_BASE_URL", "https://storage.custom.example.com"),
            ("GOOGLE_ALLOW_HTTP", "true"),
            ("GOOGLE_SKIP_SIGNATURE", "true"),
        ]),
        &gcs_url,
        gcp_provider,
    );
    assert_eq!(
        gcs_builder.get_config_value(&GoogleConfigKey::ServiceAccount),
        None
    );
    assert_eq!(
        gcs_builder.get_config_value(&GoogleConfigKey::ServiceAccountKey),
        None
    );
    assert_eq!(
        gcs_builder
            .get_config_value(&GoogleConfigKey::BaseUrl)
            .as_deref(),
        Some("https://storage.custom.example.com")
    );
    assert_eq!(
        gcs_builder
            .get_config_value(&GoogleConfigKey::Client(ClientConfigKey::AllowHttp))
            .as_deref(),
        Some("true")
    );
    assert_eq!(
        gcs_builder
            .get_config_value(&GoogleConfigKey::SkipSignature)
            .as_deref(),
        Some("false")
    );
    gcs_builder.build().unwrap();

    // Azure: ignores `AZURE_STORAGE_USE_EMULATOR` and ambient keys, keeps non-credential
    // endpoint/client options, rewrites `wasbs://` -> `abfs://`, and disables `skip_signature`.
    let azure_provider: AzureCredentialProvider = Arc::new(StaticCredentialProvider::new(
        AzureCredential::SASToken(vec![("sv".to_string(), "2024-01-01".to_string())]),
    ));
    for raw in [
        "abfss://container@account.dfs.core.windows.net/warehouse/table",
        "wasbs://container@account.blob.core.windows.net/warehouse/table",
    ] {
        let azure_url = Url::parse(raw).unwrap();
        let azure_builder = crate::vended::apply_vended_azure_builder(
            crate::vended::vended_azure_builder_from_vars([
                ("AZURE_STORAGE_USE_EMULATOR", "true"),
                ("AZURE_STORAGE_ACCOUNT_KEY", "c2VjcmV0"),
                ("AZURE_SKIP_SIGNATURE", "true"),
                ("AZURE_ALLOW_HTTP", "true"),
                ("AZURE_DISABLE_TAGGING", "true"),
            ]),
            &azure_url,
            Arc::clone(&azure_provider),
        );
        assert_eq!(
            azure_builder
                .get_config_value(&AzureConfigKey::UseEmulator)
                .as_deref(),
            Some("false")
        );
        assert_eq!(
            azure_builder.get_config_value(&AzureConfigKey::AccessKey),
            None
        );
        assert_eq!(
            azure_builder
                .get_config_value(&AzureConfigKey::DisableTagging)
                .as_deref(),
            Some("true")
        );
        assert_eq!(
            azure_builder
                .get_config_value(&AzureConfigKey::SkipSignature)
                .as_deref(),
            Some("false")
        );
        azure_builder.build().unwrap();
    }
}

#[tokio::test]
async fn invalidate_not_issued_routes_isolates_owner_direction_and_warm_reads() {
    let session = registry();
    let (stores, _, _, _) = memory_stores();
    let loc_a = Url::parse("memory:///warehouse/t_a").unwrap();
    let loc_b = Url::parse("memory:///warehouse/t_b").unwrap();

    // Owner A in S5 (both Read and ReadWrite NotIssued); Owner B in S3 (Write NotIssued).
    stores
        .install_not_issued(&session, &loc_a, "owner_a", StorageAccess::Read, "read 403")
        .unwrap();
    stores.set_not_issued(
        &loc_a,
        "owner_a",
        StorageAccess::Read,
        Duration::from_secs(300),
    );
    stores
        .install_not_issued(
            &session,
            &loc_a,
            "owner_a",
            StorageAccess::ReadWrite,
            "write 403",
        )
        .unwrap();
    stores.set_not_issued(
        &loc_a,
        "owner_a",
        StorageAccess::ReadWrite,
        Duration::from_secs(300),
    );

    let v_owner_a_write = stores.routes_version();
    stores
        .install_not_issued(
            &session,
            &loc_b,
            "owner_b",
            StorageAccess::ReadWrite,
            "write 403 b",
        )
        .unwrap();
    stores.set_not_issued(
        &loc_b,
        "owner_b",
        StorageAccess::ReadWrite,
        Duration::from_secs(300),
    );
    let v_owner_b = stores.routes_version();

    // Stale worker report (version < write_not_issued_version) MUST be ignored.
    assert!(
        !stores.invalidate_not_issued_routes(&[FailedNotIssuedRoute {
            owner: "owner_a".to_string(),
            location: loc_a.to_string(),
            access: StorageAccess::ReadWrite,
            version: v_owner_a_write - 1,
        }])
    );
    assert!(stores.is_not_issued(&loc_a, "owner_a", StorageAccess::ReadWrite));

    // Invalidating `(owner_a, loc_a, ReadWrite)` at current version leaves `(owner_a, Read)`
    // and `owner_b` intact.
    assert!(stores.invalidate_not_issued_routes(&[FailedNotIssuedRoute {
        owner: "owner_a".to_string(),
        location: loc_a.to_string(),
        access: StorageAccess::ReadWrite,
        version: v_owner_a_write,
    }]));
    assert!(stores.is_not_issued(&loc_a, "owner_a", StorageAccess::Read));
    assert!(!stores.is_not_issued(&loc_a, "owner_a", StorageAccess::ReadWrite));
    assert!(stores.is_not_issued(&loc_b, "owner_b", StorageAccess::ReadWrite));

    // In cold S3 (`owner_b`), a worker Read failure maps back to `ReadWrite` invalidation.
    assert!(stores.invalidate_not_issued_routes(&[FailedNotIssuedRoute {
        owner: "owner_b".to_string(),
        location: loc_b.to_string(),
        access: StorageAccess::Read,
        version: v_owner_b,
    }]));
    assert!(!stores.is_not_issued(&loc_b, "owner_b", StorageAccess::ReadWrite));
    assert!(stores.is_not_issued(&loc_a, "owner_a", StorageAccess::Read));

    // Wipe-and-replace fallthrough (`S4 -> install_not_issued(Read) -> S2`) clears ghost
    // opposite-direction `ReadWrite` negative-cache entries so they cannot linger.
    let loc_c = Url::parse("memory:///warehouse/t_c").unwrap();
    let (fetch_c, _) = counting_fetch(None);
    stores
        .install_read_with_write_not_issued(
            &session,
            &loc_c,
            "owner_c",
            s3_credentials("K_C", None),
            fetch_c,
            "write 403 c",
        )
        .unwrap();
    stores.set_not_issued(
        &loc_c,
        "owner_c",
        StorageAccess::ReadWrite,
        Duration::from_secs(300),
    );
    assert!(stores.is_not_issued(&loc_c, "owner_c", StorageAccess::ReadWrite));
    stores
        .install_not_issued(
            &session,
            &loc_c,
            "owner_c",
            StorageAccess::Read,
            "read 403 c",
        )
        .unwrap();
    assert!(!stores.is_not_issued(&loc_c, "owner_c", StorageAccess::ReadWrite));
}

#[tokio::test]
async fn prefix_routing_matches_exact_prefixes_without_percent_decoding() {
    let default_store = Arc::new(InMemory::new());
    let ancestor_store = Arc::new(InMemory::new());
    let pct25_store = Arc::new(InMemory::new());
    let pct20_store = Arc::new(InMemory::new());
    let space_store = Arc::new(InMemory::new());
    let utf8_encoded_store = Arc::new(InMemory::new());
    let utf8_decoded_store = Arc::new(InMemory::new());
    let slash_encoded_store = Arc::new(InMemory::new());
    let slash_nested_store = Arc::new(InMemory::new());
    let routing = PrefixRoutingObjectStore::new(Arc::clone(&default_store) as Arc<dyn ObjectStore>);

    // Register exact prefixes in varying orders, including `%`-containing prefixes
    // registered before decoded prefixes, to verify pure exact prefix matching with
    // zero cross-prefix collisions.
    let routes: [(Path, &str, Arc<InMemory>); 8] = [
        (
            Path::parse("ice/db").unwrap(),
            "ancestor",
            Arc::clone(&ancestor_store),
        ),
        (
            Path::parse("ice/db/my%2520table").unwrap(),
            "pct25_tbl",
            Arc::clone(&pct25_store),
        ),
        (
            Path::parse("ice/db/my%20table").unwrap(),
            "pct20_tbl",
            Arc::clone(&pct20_store),
        ),
        (
            Path::parse("ice/db/my table").unwrap(),
            "space_tbl",
            Arc::clone(&space_store),
        ),
        (
            Path::parse("ice/db/caf%C3%A9").unwrap(),
            "utf8_encoded_tbl",
            Arc::clone(&utf8_encoded_store),
        ),
        (
            Path::parse("ice/db/café").unwrap(),
            "utf8_decoded_tbl",
            Arc::clone(&utf8_decoded_store),
        ),
        (
            Path::parse("ice/db/slash%2Ftable").unwrap(),
            "slash_encoded_tbl",
            Arc::clone(&slash_encoded_store),
        ),
        (
            Path::parse("ice/db/slash/table").unwrap(),
            "slash_nested_tbl",
            Arc::clone(&slash_nested_store),
        ),
    ];
    for (prefix, owner, store) in &routes {
        routing.set_route(
            prefix.clone(),
            owner,
            Arc::clone(store) as Arc<dyn ObjectStore>,
            Arc::clone(store) as Arc<dyn ObjectStore>,
        );
    }

    let checks: [(Path, &Arc<InMemory>); 7] = [
        (
            Path::parse("ice/db/my%2520table/metadata/v1.json").unwrap(),
            &pct25_store,
        ),
        (
            Path::parse("ice/db/my%20table/metadata/v1.json").unwrap(),
            &pct20_store,
        ),
        (
            Path::parse("ice/db/my table/part-0.parquet").unwrap(),
            &space_store,
        ),
        (
            Path::parse("ice/db/caf%C3%A9/metadata/v1.json").unwrap(),
            &utf8_encoded_store,
        ),
        (
            Path::parse("ice/db/café/part-0.parquet").unwrap(),
            &utf8_decoded_store,
        ),
        (
            Path::parse("ice/db/slash%2Ftable/metadata/v1.json").unwrap(),
            &slash_encoded_store,
        ),
        (
            Path::parse("ice/db/slash/table/part-0.parquet").unwrap(),
            &slash_nested_store,
        ),
    ];
    let all_specific = [
        &pct25_store,
        &pct20_store,
        &space_store,
        &utf8_encoded_store,
        &utf8_decoded_store,
        &slash_encoded_store,
        &slash_nested_store,
    ];
    for (path, expected_store) in &checks {
        routing.put(path, "payload".into()).await.unwrap();
        assert!(expected_store.get(path).await.is_ok(), "path={path}");
        assert!(ancestor_store.get(path).await.is_err(), "path={path}");
        assert!(default_store.get(path).await.is_err(), "path={path}");
        for other in &all_specific {
            if !Arc::ptr_eq(other, expected_store) {
                assert!(other.get(path).await.is_err(), "path={path}");
            }
        }
    }

    // Without a matching exact route, percent-encoded paths do not decode to match
    // a space-containing route; they fall through to the exact ancestor or default store.
    let space_only =
        PrefixRoutingObjectStore::new(Arc::clone(&default_store) as Arc<dyn ObjectStore>);
    let isolated_space_store = Arc::new(InMemory::new());
    space_only.set_route(
        Path::parse("ice/db/my table").unwrap(),
        "space_tbl",
        Arc::clone(&isolated_space_store) as Arc<dyn ObjectStore>,
        Arc::clone(&isolated_space_store) as Arc<dyn ObjectStore>,
    );
    let encoded_path = Path::parse("ice/db/my%20table/file.parquet").unwrap();
    space_only
        .put(&encoded_path, "default".into())
        .await
        .unwrap();
    assert!(default_store.get(&encoded_path).await.is_ok());
    assert!(isolated_space_store.get(&encoded_path).await.is_err());

    // Encoded dot-traversal never matches any route.
    let traversal = Path::parse("other/%2e%2e/ice/db/my%20table/x.parquet").unwrap();
    routing
        .put(&traversal, "default-only".into())
        .await
        .unwrap();
    assert!(default_store.get(&traversal).await.is_ok());
    assert!(pct20_store.get(&traversal).await.is_err());
    assert!(space_store.get(&traversal).await.is_err());
}

#[tokio::test]
async fn reloading_shadowed_owner_promotes_route_on_driver_and_worker() {
    let location = Url::parse("s3://bucket/shared/tbl").unwrap();
    let path = Path::parse("shared/tbl/metadata/v1.json").unwrap();

    let driver_store1 = Arc::new(InMemory::new());
    let driver_store2 = Arc::new(InMemory::new());
    driver_store1
        .put(&path, "from-owner1".into())
        .await
        .unwrap();
    driver_store2
        .put(&path, "from-owner2".into())
        .await
        .unwrap();

    let driver_factory = key_routed_factory(
        vec![
            ("key-owner1", Arc::clone(&driver_store1)),
            ("key-owner2", Arc::clone(&driver_store2)),
        ],
        None,
    );
    let driver = Arc::new(VendedObjectStores::with_factory(driver_factory));
    let driver_registry = registry();
    let (fetch, _) = counting_fetch(None);
    let cred = |key: &str| TableStorageCredentials {
        access: StorageAccess::ReadWrite,
        ..s3_credentials(key, None)
    };

    let worker_store1 = Arc::new(InMemory::new());
    let worker_store2 = Arc::new(InMemory::new());
    worker_store1
        .put(&path, "worker-owner1".into())
        .await
        .unwrap();
    worker_store2
        .put(&path, "worker-owner2".into())
        .await
        .unwrap();
    let worker_factory = key_routed_factory(
        vec![
            ("key-owner1", Arc::clone(&worker_store1)),
            ("key-owner2", Arc::clone(&worker_store2)),
        ],
        None,
    );
    let worker = VendedObjectStores::with_factory(worker_factory);
    let worker_registry = registry();
    let (worker_fetch, _) = session_fetch(&driver);

    // 1. owner1 installs first (version 1).
    driver
        .install_all(
            &driver_registry,
            "owner1",
            vec![(location.clone(), cred("key-owner1"), fetch.clone())],
        )
        .unwrap();
    assert_eq!(driver.routes_version(), 1);
    assert!(driver.contains(&location, "owner1"));
    assert_eq!(
        read_bytes(
            driver_registry.get_store(&location).unwrap().as_ref(),
            &path
        )
        .await,
        b"from-owner1"
    );

    // 2. owner2 installs on the exact same prefix, shadowing owner1 (version 2).
    driver
        .install_all(
            &driver_registry,
            "owner2",
            vec![(location.clone(), cred("key-owner2"), fetch.clone())],
        )
        .unwrap();
    assert_eq!(driver.routes_version(), 2);
    assert!(!driver.contains(&location, "owner1"));
    assert!(driver.contains(&location, "owner2"));
    assert_eq!(
        read_bytes(
            driver_registry.get_store(&location).unwrap().as_ref(),
            &path
        )
        .await,
        b"from-owner2"
    );

    worker
        .apply_routes(
            &worker_registry,
            driver.routes().unwrap().as_ref(),
            &worker_fetch,
        )
        .unwrap();
    assert_eq!(
        read_bytes(
            worker_registry.get_store(&location).unwrap().as_ref(),
            &path
        )
        .await,
        b"worker-owner2"
    );

    // 3. Reloading shadowed owner1 with compatible credentials must NOT reuse in place:
    //    it promotes owner1 back to active and bumps routes_version for workers.
    driver
        .install_all(
            &driver_registry,
            "owner1",
            vec![(location.clone(), cred("key-owner1"), fetch.clone())],
        )
        .unwrap();
    assert_eq!(driver.routes_version(), 3);
    assert!(driver.contains(&location, "owner1"));
    assert!(!driver.contains(&location, "owner2"));
    assert_eq!(
        read_bytes(
            driver_registry.get_store(&location).unwrap().as_ref(),
            &path
        )
        .await,
        b"from-owner1"
    );

    // Existing worker updates cleanly to route to owner1.
    worker
        .apply_routes(
            &worker_registry,
            driver.routes().unwrap().as_ref(),
            &worker_fetch,
        )
        .unwrap();
    assert_eq!(
        read_bytes(
            worker_registry.get_store(&location).unwrap().as_ref(),
            &path
        )
        .await,
        b"worker-owner1"
    );

    // A fresh worker applying the latest snapshot also sees owner1 as active.
    let fresh_worker_factory = key_routed_factory(
        vec![
            ("key-owner1", Arc::clone(&worker_store1)),
            ("key-owner2", Arc::clone(&worker_store2)),
        ],
        None,
    );
    let fresh_worker = VendedObjectStores::with_factory(fresh_worker_factory);
    let fresh_registry = registry();
    fresh_worker
        .apply_routes(
            &fresh_registry,
            driver.routes().unwrap().as_ref(),
            &worker_fetch,
        )
        .unwrap();
    assert_eq!(
        read_bytes(fresh_registry.get_store(&location).unwrap().as_ref(), &path).await,
        b"worker-owner1"
    );

    // 4. Reloading owner1 again while it is already active reuses in place without a version bump.
    driver
        .install_all(
            &driver_registry,
            "owner1",
            vec![(location.clone(), cred("key-owner1"), fetch)],
        )
        .unwrap();
    assert_eq!(driver.routes_version(), 3);
    assert!(driver.contains(&location, "owner1"));
}

#[derive(Debug, Clone, Copy)]
enum MultipartFailure {
    PutPartForbidden,
    CompleteForbidden,
    AbortUnauthenticated,
    PutPartNotFound,
}

#[derive(Debug)]
struct FailingMultipartUpload {
    path: String,
    fail_on: MultipartFailure,
}

#[async_trait::async_trait]
impl MultipartUpload for FailingMultipartUpload {
    fn put_part(&mut self, _data: PutPayload) -> UploadPart {
        let path = self.path.clone();
        let fail_on = self.fail_on;
        Box::pin(async move {
            match fail_on {
                MultipartFailure::PutPartForbidden => Err(object_store::Error::PermissionDenied {
                    path,
                    source: "403 Forbidden".into(),
                }),
                MultipartFailure::PutPartNotFound => Err(object_store::Error::NotFound {
                    path,
                    source: "404 Not Found".into(),
                }),
                MultipartFailure::CompleteForbidden | MultipartFailure::AbortUnauthenticated => {
                    Ok(())
                }
            }
        })
    }

    async fn complete(&mut self) -> Result<PutResult> {
        match self.fail_on {
            MultipartFailure::CompleteForbidden => Err(object_store::Error::PermissionDenied {
                path: self.path.clone(),
                source: "403 Forbidden".into(),
            }),
            _ => Ok(PutResult {
                extensions: Default::default(),
                e_tag: None,
                version: None,
            }),
        }
    }

    async fn abort(&mut self) -> Result<()> {
        match self.fail_on {
            MultipartFailure::AbortUnauthenticated => Err(object_store::Error::Unauthenticated {
                path: self.path.clone(),
                source: "401 Unauthorized".into(),
            }),
            _ => Ok(()),
        }
    }
}

#[derive(Debug)]
struct FailingMultipartObjectStore {
    inner: InMemory,
    fail_on: Arc<Mutex<MultipartFailure>>,
}

impl fmt::Display for FailingMultipartObjectStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "FailingMultipartObjectStore")
    }
}

#[async_trait::async_trait]
impl ObjectStore for FailingMultipartObjectStore {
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
        _opts: PutMultipartOptions,
    ) -> Result<Box<dyn MultipartUpload>> {
        let fail_on = *self.fail_on.lock().unwrap();
        Ok(Box::new(FailingMultipartUpload {
            path: location.to_string(),
            fail_on,
        }))
    }

    async fn get_opts(&self, location: &Path, options: GetOptions) -> Result<GetResult> {
        self.inner.get_opts(location, options).await
    }

    fn delete_stream(
        &self,
        locations: BoxStream<'static, Result<Path>>,
    ) -> BoxStream<'static, Result<Path>> {
        self.inner.delete_stream(locations)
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
async fn not_issued_multipart_upload_explains_errors_and_invalidates_cache() {
    let loc = Url::parse("s3://bucket/warehouse/tbl").unwrap();
    let path = Path::from("warehouse/tbl/part-0.parquet");
    let reason = "catalog refused vending credentials: missing MODIFY privilege";
    let fail_on = Arc::new(Mutex::new(MultipartFailure::PutPartForbidden));
    let default_store = Arc::new(FailingMultipartObjectStore {
        inner: InMemory::new(),
        fail_on: Arc::clone(&fail_on),
    });

    let session = registry();
    session.register_store(&loc, default_store);
    let (stores, _, _, _) = memory_stores();

    // 1. `put_part` returning 403 appends the refusal reason and invalidates `not_issued`.
    stores
        .install_not_issued(&session, &loc, "tbl", StorageAccess::ReadWrite, reason)
        .unwrap();
    stores.set_not_issued(
        &loc,
        "tbl",
        StorageAccess::ReadWrite,
        Duration::from_secs(300),
    );
    assert!(stores.is_not_issued(&loc, "tbl", StorageAccess::ReadWrite));
    let store = session.get_store(&loc).unwrap();
    let mut upload = store.put_multipart(&path).await.unwrap();
    let err = upload.put_part("chunk".into()).await.unwrap_err();
    assert!(matches!(err, object_store::Error::PermissionDenied { .. }));
    assert!(err.to_string().contains(reason), "{err}");
    assert!(!stores.is_not_issued(&loc, "tbl", StorageAccess::ReadWrite));

    // Structured worker failure reporting matches and drains the tripped route.
    let v1 = stores.routes_version();
    assert_eq!(
        stores.take_failed_not_issued_routes(),
        vec![FailedNotIssuedRoute {
            owner: "tbl".to_string(),
            location: loc.to_string(),
            access: StorageAccess::ReadWrite,
            version: v1,
        }]
    );
    assert!(stores.take_failed_not_issued_routes().is_empty());

    // 2. `complete` returning 403 appends the refusal reason and invalidates `not_issued`.
    *fail_on.lock().unwrap() = MultipartFailure::CompleteForbidden;
    stores
        .install_not_issued(&session, &loc, "tbl", StorageAccess::ReadWrite, reason)
        .unwrap();
    stores.set_not_issued(
        &loc,
        "tbl",
        StorageAccess::ReadWrite,
        Duration::from_secs(300),
    );
    assert!(stores.is_not_issued(&loc, "tbl", StorageAccess::ReadWrite));
    let mut upload = store.put_multipart(&path).await.unwrap();
    upload.put_part("chunk".into()).await.unwrap();
    let err = upload.complete().await.unwrap_err();
    assert!(matches!(err, object_store::Error::PermissionDenied { .. }));
    assert!(err.to_string().contains(reason), "{err}");
    assert!(!stores.is_not_issued(&loc, "tbl", StorageAccess::ReadWrite));

    // 3. `abort` returning 401 appends the refusal reason and invalidates `not_issued`.
    *fail_on.lock().unwrap() = MultipartFailure::AbortUnauthenticated;
    stores
        .install_not_issued(&session, &loc, "tbl", StorageAccess::ReadWrite, reason)
        .unwrap();
    stores.set_not_issued(
        &loc,
        "tbl",
        StorageAccess::ReadWrite,
        Duration::from_secs(300),
    );
    assert!(stores.is_not_issued(&loc, "tbl", StorageAccess::ReadWrite));
    let mut upload = store.put_multipart(&path).await.unwrap();
    let err = upload.abort().await.unwrap_err();
    assert!(matches!(err, object_store::Error::Unauthenticated { .. }));
    assert!(err.to_string().contains(reason), "{err}");
    assert!(!stores.is_not_issued(&loc, "tbl", StorageAccess::ReadWrite));

    // 4. Non-access errors (e.g. `NotFound`) are left unchanged and do not invalidate `not_issued`.
    *fail_on.lock().unwrap() = MultipartFailure::PutPartNotFound;
    stores
        .install_not_issued(&session, &loc, "tbl", StorageAccess::ReadWrite, reason)
        .unwrap();
    stores.set_not_issued(
        &loc,
        "tbl",
        StorageAccess::ReadWrite,
        Duration::from_secs(300),
    );
    let mut upload = store.put_multipart(&path).await.unwrap();
    let err = upload.put_part("chunk".into()).await.unwrap_err();
    assert!(matches!(err, object_store::Error::NotFound { .. }));
    assert!(!err.to_string().contains(reason), "{err}");
    assert!(stores.is_not_issued(&loc, "tbl", StorageAccess::ReadWrite));
}

#[tokio::test]
async fn remove_if_generation_only_evicts_matching_install_generation() {
    let session = registry();
    let (stores, _, _, _) = memory_stores();
    let loc = Url::parse("memory:///warehouse/gen_tbl").unwrap();
    let (fetch, _) = counting_fetch(None);
    let owner = "gen_owner";

    assert_eq!(stores.owner_generation(owner), None);
    assert!(!stores.remove_if_generation(owner, 1));

    // 1. Matching generation removes the installed routes.
    stores
        .install(
            &session,
            &loc,
            owner,
            s3_credentials("k1", None),
            fetch.clone(),
        )
        .unwrap();
    let gen1 = stores.owner_generation(owner).unwrap();
    assert!(stores.contains(&loc, owner));
    assert!(stores.remove_if_generation(owner, gen1));
    assert!(!stores.contains(&loc, owner));
    assert_eq!(stores.owner_generation(owner), None);
    assert!(!stores.remove_if_generation(owner, gen1));

    // 2. Subsequent `install` advances generation; stale removal is a no-op.
    stores
        .install(
            &session,
            &loc,
            owner,
            s3_credentials("k2", None),
            fetch.clone(),
        )
        .unwrap();
    let gen2 = stores.owner_generation(owner).unwrap();
    assert!(gen2 > gen1);
    stores
        .install(
            &session,
            &loc,
            owner,
            s3_credentials("k3", None),
            fetch.clone(),
        )
        .unwrap();
    let gen3 = stores.owner_generation(owner).unwrap();
    assert!(gen3 > gen2);
    assert!(!stores.remove_if_generation(owner, gen2));
    assert!(stores.contains(&loc, owner));

    // 3. Subsequent `install_all` with compatible credentials reuses routes in place
    //    AND still advances generation so stale removal cannot evict it.
    let version_before_reuse = stores.routes_version();
    stores
        .install_all(
            &session,
            owner,
            vec![(loc.clone(), s3_credentials("k3", None), fetch.clone())],
        )
        .unwrap();
    assert_eq!(stores.routes_version(), version_before_reuse);
    let gen4 = stores.owner_generation(owner).unwrap();
    assert!(gen4 > gen3);
    assert!(!stores.remove_if_generation(owner, gen3));
    assert!(stores.contains(&loc, owner));

    // 4. Subsequent `install_all` replacing routes also advances generation.
    let loc2 = Url::parse("memory:///warehouse/gen_tbl_v2").unwrap();
    stores
        .install_all(
            &session,
            owner,
            vec![(loc2.clone(), s3_credentials("k4", None), fetch)],
        )
        .unwrap();
    let gen5 = stores.owner_generation(owner).unwrap();
    assert!(gen5 > gen4);
    assert!(!stores.remove_if_generation(owner, gen4));
    assert!(stores.contains(&loc2, owner));

    // 5. Subsequent `install_not_issued` advances generation; stale removal is a no-op.
    stores
        .install_not_issued(&session, &loc2, owner, StorageAccess::Read, "refused")
        .unwrap();
    stores.set_not_issued(&loc2, owner, StorageAccess::Read, Duration::from_secs(300));
    let gen6 = stores.owner_generation(owner).unwrap();
    assert!(gen6 > gen5);
    assert!(!stores.remove_if_generation(owner, gen5));
    assert!(stores.is_not_issued(&loc2, owner, StorageAccess::Read));
    assert!(stores.remove_if_generation(owner, gen6));
    assert!(!stores.is_not_issued(&loc2, owner, StorageAccess::Read));
    assert_eq!(stores.owner_generation(owner), None);
}

#[tokio::test]
async fn contains_access_and_warm_read_to_read_write_upgrade_and_not_issued_transition() {
    let loc = Url::parse("s3://bucket-rw/warehouse/items").unwrap();
    let created_stores = Arc::new(Mutex::new(Vec::<(StorageAccess, Option<String>)>::new()));
    let factory: VendedStoreFactory = {
        let created_stores = Arc::clone(&created_stores);
        Arc::new(move |request| {
            let key = request.initial.as_ref().and_then(|c| match &c.credential {
                StorageCredential::S3 { access_key_id, .. } => Some(access_key_id.clone()),
                _ => None,
            });
            created_stores.lock().unwrap().push((request.access, key));
            Ok(Arc::new(InMemory::new()) as Arc<dyn ObjectStore>)
        })
    };
    let stores = VendedObjectStores::with_factory(factory);
    let session_registry = registry();
    let (fetch, catalog_fetches) = counting_fetch(None);
    let owner = "rw_owner";

    // 1. Install READ-only credential.
    let read_cred = TableStorageCredentials {
        access: StorageAccess::Read,
        ..s3_credentials("KEY_RO", None)
    };
    stores
        .install(&session_registry, &loc, owner, read_cred, fetch.clone())
        .unwrap();
    assert_eq!(stores.routes_version(), 1);
    assert!(stores.contains(&loc, owner));
    assert!(stores.contains_access(&loc, owner, StorageAccess::Read));
    assert!(!stores.contains_access(&loc, owner, StorageAccess::ReadWrite));
    assert_eq!(
        created_stores.lock().unwrap().as_slice(),
        &[(StorageAccess::Read, Some("KEY_RO".to_string()))]
    );

    // 2. Upgrade in place to READ_WRITE with the same key material: driver store is reused,
    //    `contains_access(ReadWrite)` flips true, `routes_version` bumps, and lazy write store
    //    receives the upgraded initial credential without calling the catalog fetch callback.
    let rw_cred = TableStorageCredentials {
        access: StorageAccess::ReadWrite,
        ..s3_credentials("KEY_RO", None)
    };
    stores
        .install_all(
            &session_registry,
            owner,
            vec![(loc.clone(), rw_cred, fetch.clone())],
        )
        .unwrap();
    assert_eq!(stores.routes_version(), 2);
    assert!(stores.contains_access(&loc, owner, StorageAccess::Read));
    assert!(stores.contains_access(&loc, owner, StorageAccess::ReadWrite));
    assert_eq!(created_stores.lock().unwrap().len(), 1);

    let store = session_registry.get_store(&loc).unwrap();
    store
        .put(&Path::from("warehouse/items/part-0.parquet"), "ok".into())
        .await
        .unwrap();
    assert_eq!(
        created_stores.lock().unwrap().as_slice(),
        &[
            (StorageAccess::Read, Some("KEY_RO".to_string())),
            (StorageAccess::ReadWrite, Some("KEY_RO".to_string())),
        ]
    );
    assert!(catalog_fetches.lock().unwrap().is_empty());

    // 3. `storage_changed` invalidates `contains_access`, and `install_not_issued` clears
    //    `storage_changed`, replaces the route, and bumps `routes_version`.
    stores
        .storage_changed
        .lock()
        .unwrap()
        .insert(owner.to_string());
    assert!(!stores.contains_access(&loc, owner, StorageAccess::Read));
    assert!(!stores.contains_access(&loc, owner, StorageAccess::ReadWrite));

    stores
        .install_not_issued(
            &session_registry,
            &loc,
            owner,
            StorageAccess::ReadWrite,
            "write refused",
        )
        .unwrap();
    assert_eq!(stores.routes_version(), 3);
    assert!(!stores.storage_changed.lock().unwrap().contains(owner));
    assert!(!stores.contains_access(&loc, owner, StorageAccess::Read));
    assert!(!stores.contains_access(&loc, owner, StorageAccess::ReadWrite));
}

#[tokio::test]
async fn s0_to_s5_directional_not_issued_state_machine_and_invariants() {
    let session = registry();
    let default_store = Arc::new(InMemory::new());
    let root_read = Arc::new(InMemory::new());
    let data_read = Arc::new(InMemory::new());
    let vended_write = Arc::new(InMemory::new());
    let loc_root = Url::parse("memory:///warehouse/s4_tbl").unwrap();
    let loc_data = Url::parse("memory:///warehouse/s4_tbl/data").unwrap();
    session.register_store(
        &loc_root,
        Arc::clone(&default_store) as Arc<dyn ObjectStore>,
    );

    let factory: VendedStoreFactory = {
        let root_read = Arc::clone(&root_read);
        let data_read = Arc::clone(&data_read);
        let vended_write = Arc::clone(&vended_write);
        Arc::new(move |req| match req.access {
            StorageAccess::Read if req.location.path().ends_with("/data") => {
                Ok(Arc::clone(&data_read) as Arc<dyn ObjectStore>)
            }
            StorageAccess::Read => Ok(Arc::clone(&root_read) as Arc<dyn ObjectStore>),
            StorageAccess::ReadWrite => Ok(Arc::clone(&vended_write) as Arc<dyn ObjectStore>),
        })
    };
    let stores = VendedObjectStores::with_factory(factory);
    let (fetch, _) = counting_fetch(None);
    let owner = "multi_s4";

    // 1. Multi-prefix S1(R) -> S4 preserves BOTH vended Read prefixes and overlays shared
    //    Write NotIssued atomic; generation cleanup at overlay generation reverts ONLY Write!
    let ro = |k: &str| TableStorageCredentials {
        access: StorageAccess::Read,
        ..s3_credentials(k, None)
    };
    stores
        .install_all(
            &session,
            owner,
            vec![
                (loc_root.clone(), ro("K_ROOT"), fetch.clone()),
                (loc_data.clone(), ro("K_DATA"), fetch.clone()),
            ],
        )
        .unwrap();
    let gen_s1 = stores.owner_generation(owner).unwrap();
    stores
        .install_not_issued(
            &session,
            &loc_root,
            owner,
            StorageAccess::ReadWrite,
            "write 403",
        )
        .unwrap();
    stores.set_not_issued(
        &loc_root,
        owner,
        StorageAccess::ReadWrite,
        Duration::from_secs(300),
    );
    let gen_s4 = stores.owner_generation(owner).unwrap();
    assert!(gen_s4 > gen_s1);
    assert!(stores.contains_access(&loc_root, owner, StorageAccess::Read));
    assert!(stores.contains_access(&loc_data, owner, StorageAccess::Read));
    assert!(!stores.contains_access(&loc_root, owner, StorageAccess::ReadWrite));
    assert!(stores.is_not_issued(&loc_root, owner, StorageAccess::ReadWrite));

    // Reads hit their respective vended read stores; writes hit ambient default store.
    let p_root = Path::from("warehouse/s4_tbl/meta.json");
    let p_data = Path::from("warehouse/s4_tbl/data/part-0.parquet");
    root_read.put(&p_root, "meta".into()).await.unwrap();
    data_read.put(&p_data, "data".into()).await.unwrap();
    let store = session.get_store(&loc_root).unwrap();
    assert_eq!(read_bytes(store.as_ref(), &p_root).await, b"meta");
    assert_eq!(read_bytes(store.as_ref(), &p_data).await, b"data");
    let p_write = Path::from("warehouse/s4_tbl/data/new.parquet");
    store.put(&p_write, "ambient".into()).await.unwrap();
    assert_eq!(
        read_bytes(default_store.as_ref(), &p_write).await,
        b"ambient"
    );
    assert!(vended_write.head(&p_write).await.is_err());

    // Overlay-only `remove_if_generation(gen_s4)` reverts ONLY Write NotIssued and keeps Read!
    assert!(stores.remove_if_generation(owner, gen_s4));
    assert!(stores.contains_access(&loc_root, owner, StorageAccess::Read));
    assert!(stores.contains_access(&loc_data, owner, StorageAccess::Read));
    assert!(!stores.is_not_issued(&loc_root, owner, StorageAccess::ReadWrite));

    // 2. Re-enter S4 then recover in place to S1(RW) with identical key material:
    //    `routes_version` MUST still bump so workers drop `write_not_issued`.
    stores
        .install_not_issued(
            &session,
            &loc_root,
            owner,
            StorageAccess::ReadWrite,
            "write 403 again",
        )
        .unwrap();
    let v_s4 = stores.routes_version();
    let rw = |k: &str| TableStorageCredentials {
        access: StorageAccess::ReadWrite,
        ..s3_credentials(k, None)
    };
    stores
        .install_all(
            &session,
            owner,
            vec![
                (loc_root.clone(), rw("K_ROOT"), fetch.clone()),
                (loc_data.clone(), rw("K_DATA"), fetch.clone()),
            ],
        )
        .unwrap();
    assert_eq!(stores.routes_version(), v_s4 + 1);
    assert!(stores.contains_access(&loc_root, owner, StorageAccess::ReadWrite));
    let p_vended_write = Path::from("warehouse/s4_tbl/data/vended_after_s4.parquet");
    store.put(&p_vended_write, "vended".into()).await.unwrap();
    assert_eq!(
        read_bytes(vended_write.as_ref(), &p_vended_write).await,
        b"vended"
    );

    // 3. Multi-owner shared prefix: overlaying Write NotIssued on owner B must NOT jump B
    //    ahead of owner A on reads (`read_seq` preserved) and keeps A active on writes.
    let shared_loc = Url::parse("memory:///warehouse/shared_prefix").unwrap();
    let read_a = Arc::new(InMemory::new());
    let read_b = Arc::new(InMemory::new());
    let write_a = Arc::new(InMemory::new());
    let multi_factory: VendedStoreFactory = {
        let read_a = Arc::clone(&read_a);
        let read_b = Arc::clone(&read_b);
        let write_a = Arc::clone(&write_a);
        Arc::new(move |req| match req.access {
            StorageAccess::Read => match &req.kind {
                StorageCredential::S3 { access_key_id, .. } if access_key_id == "A" => {
                    Ok(Arc::clone(&read_a) as Arc<dyn ObjectStore>)
                }
                _ => Ok(Arc::clone(&read_b) as Arc<dyn ObjectStore>),
            },
            StorageAccess::ReadWrite => Ok(Arc::clone(&write_a) as Arc<dyn ObjectStore>),
        })
    };
    let multi_stores = VendedObjectStores::with_factory(multi_factory);
    let multi_reg = registry();
    // Install B first, then A (so A has higher read_seq and write_seq).
    multi_stores
        .install(&multi_reg, &shared_loc, "B", ro("B"), fetch.clone())
        .unwrap();
    multi_stores
        .install(&multi_reg, &shared_loc, "A", rw("A"), fetch)
        .unwrap();
    // Overlay Write NotIssued on B: A MUST still win both reads AND writes!
    multi_stores
        .install_not_issued(
            &multi_reg,
            &shared_loc,
            "B",
            StorageAccess::ReadWrite,
            "B write denied",
        )
        .unwrap();
    let p_shared = Path::from("warehouse/shared_prefix/f.txt");
    read_a.put(&p_shared, "from-A".into()).await.unwrap();
    read_b.put(&p_shared, "from-B".into()).await.unwrap();
    let multi_store = multi_reg.get_store(&shared_loc).unwrap();
    assert_eq!(read_bytes(multi_store.as_ref(), &p_shared).await, b"from-A");
    multi_store.put(&p_shared, "written".into()).await.unwrap();
    assert_eq!(read_bytes(write_a.as_ref(), &p_shared).await, b"written");
}

#[tokio::test]
async fn root_prefix_list_none_routes_through_vended_and_not_issued_routes() {
    let default_store = Arc::new(InMemory::new());
    let vended_store = Arc::new(InMemory::new());
    let routing = PrefixRoutingObjectStore::new(Arc::clone(&default_store) as Arc<dyn ObjectStore>);

    default_store
        .put(&Path::from("default_only.txt"), "d".into())
        .await
        .unwrap();
    vended_store
        .put(&Path::from("vended_only.txt"), "v".into())
        .await
        .unwrap();

    // Non-root route: `list(None)` still uses default store.
    routing.set_route(
        Path::from("sub"),
        "sub_owner",
        Arc::clone(&vended_store) as Arc<dyn ObjectStore>,
        Arc::clone(&vended_store) as Arc<dyn ObjectStore>,
    );
    assert_eq!(paths(&routing, None).await, vec!["default_only.txt"]);

    // Root route (`Path::ROOT`): `list(None)`, `list_with_offset(None, ...)`, and
    // `list_with_delimiter(None)` all route through the root vended store.
    routing.set_route(
        Path::ROOT,
        "root_owner",
        Arc::clone(&vended_store) as Arc<dyn ObjectStore>,
        Arc::clone(&vended_store) as Arc<dyn ObjectStore>,
    );
    assert_eq!(paths(&routing, None).await, vec!["vended_only.txt"]);
    let offset_paths = routing
        .list_with_offset(None, &Path::from("a"))
        .map_ok(|meta| meta.location.to_string())
        .try_collect::<Vec<_>>()
        .await
        .unwrap();
    assert_eq!(offset_paths, vec!["vended_only.txt"]);
    let listed = routing.list_with_delimiter(None).await.unwrap();
    assert_eq!(listed.objects.len(), 1);
    assert_eq!(listed.objects[0].location.as_ref(), "vended_only.txt");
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

#[tokio::test]
async fn try_reuse_compatible_routes_updates_refresh_fetch_callback() {
    let session = registry();
    let (stores, _, _, _) = memory_stores();
    let loc = Url::parse("memory:///warehouse/fetch_update").unwrap();
    let owner = "fetch_owner";

    let stale_calls = Arc::new(Mutex::new(0usize));
    let fresh_calls = Arc::new(Mutex::new(0usize));
    let stale_fetch: StorageCredentialFetch = {
        let stale_calls = Arc::clone(&stale_calls);
        Arc::new(move |_| {
            *stale_calls.lock().unwrap() += 1;
            Box::pin(async move { Err("stale staging_table_id".to_string()) })
        })
    };
    let fresh_fetch: StorageCredentialFetch = {
        let fresh_calls = Arc::clone(&fresh_calls);
        Arc::new(move |_| {
            *fresh_calls.lock().unwrap() += 1;
            Box::pin(async move { Ok(s3_credentials("KEY_FRESH", Some(now_ms() + 3_600_000))) })
        })
    };

    // 1. Initial install with `stale_fetch` (e.g. staged create).
    stores
        .install_all(
            &session,
            owner,
            vec![(
                loc.clone(),
                TableStorageCredentials {
                    access: StorageAccess::Read,
                    ..s3_credentials("KEY_1", Some(now_ms() + 3_600_000))
                },
                stale_fetch,
            )],
        )
        .unwrap();

    // 2. Compatible in-place reuse supplies `fresh_fetch` (e.g. post-commit table).
    stores
        .install_all(
            &session,
            owner,
            vec![(
                loc.clone(),
                TableStorageCredentials {
                    access: StorageAccess::Read,
                    ..s3_credentials("KEY_1", Some(now_ms() + 3_600_000))
                },
                fresh_fetch,
            )],
        )
        .unwrap();

    // 3. Requesting `ReadWrite` (cold on write provider) triggers a fetch: MUST call `fresh_fetch`,
    //    never `stale_fetch`.
    let token = Arc::from(stores.routes().unwrap().token.as_slice());
    let refreshed = stores
        .credentials(&StorageCredentialsRequest {
            token,
            owner: owner.to_string(),
            location: loc.to_string(),
            access: StorageAccess::ReadWrite,
        })
        .await
        .unwrap();
    assert_eq!(
        refreshed.credential,
        s3_credentials("KEY_FRESH", None).credential
    );
    assert_eq!(*stale_calls.lock().unwrap(), 0);
    assert_eq!(*fresh_calls.lock().unwrap(), 1);
}
