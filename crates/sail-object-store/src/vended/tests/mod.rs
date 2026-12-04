// SPDX-License-Identifier: Apache-2.0

#[expect(clippy::unwrap_used)]
mod credentials;
#[expect(clippy::unwrap_used)]
mod routing;
#[expect(clippy::unwrap_used)]
mod worker;

use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use futures::TryStreamExt;
use object_store::aws::AwsCredential;
use object_store::memory::InMemory;
use object_store::multipart::MultipartStore;
use object_store::path::Path;
use object_store::{CredentialProvider, ObjectStore, ObjectStoreExt};
use sail_common::runtime::RuntimeHandle;
use sail_common_datafusion::catalog::{
    S3Endpoint, StorageAccess, StorageCredential, TableStorageCredentials,
};
use tokio::runtime::Handle;

use super::credentials::VendedCredentialProvider;
use super::{
    SessionStorageCredentialFetch, StorageCredentialFetch, VendedObjectStores, VendedStoreFactory,
};
use crate::DynamicObjectStoreRegistry;

#[expect(clippy::unwrap_used)]
pub(super) fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_millis() as i64
}

pub(super) fn s3_credentials(key: &str, expires_at_ms: Option<i64>) -> TableStorageCredentials {
    s3_credentials_with_endpoint(key, expires_at_ms, None)
}

pub(super) fn s3_credentials_with_endpoint(
    key: &str,
    expires_at_ms: Option<i64>,
    endpoint: Option<S3Endpoint>,
) -> TableStorageCredentials {
    TableStorageCredentials {
        credential: StorageCredential::S3 {
            access_key_id: key.to_string(),
            secret_access_key: "secret-value".to_string(),
            session_token: Some("token-value".to_string()),
            endpoint,
        },
        expires_at_ms,
        access: StorageAccess::Read,
    }
}

pub(super) fn endpoint_url(url: &str) -> S3Endpoint {
    S3Endpoint {
        url: url.to_string(),
        region: None,
        path_style_access: None,
    }
}

/// Returns a fetch function that issues credentials named after the access level and
/// the number of the request, and the access levels requested so far.
#[expect(clippy::unwrap_used)]
pub(super) fn counting_fetch(
    expires_at_ms: Option<i64>,
) -> (StorageCredentialFetch, Arc<Mutex<Vec<StorageAccess>>>) {
    let requests = Arc::new(Mutex::new(Vec::new()));
    let fetch: StorageCredentialFetch = {
        let requests = Arc::clone(&requests);
        Arc::new(move |access| {
            let mut requests = requests.lock().unwrap();
            requests.push(access);
            let key = format!("{access:?}-{}", requests.len());
            Box::pin(async move { Ok(s3_credentials(&key, expires_at_ms)) })
        })
    };
    (fetch, requests)
}

/// Returns a fetch function that counts calls and never completes.
#[expect(clippy::unwrap_used)]
pub(super) fn stalled_fetch() -> (StorageCredentialFetch, Arc<Mutex<usize>>) {
    let requests = Arc::new(Mutex::new(0));
    let fetch: StorageCredentialFetch = {
        let requests = Arc::clone(&requests);
        Arc::new(move |_| {
            *requests.lock().unwrap() += 1;
            Box::pin(futures::future::pending())
        })
    };
    (fetch, requests)
}

#[expect(clippy::unwrap_used)]
pub(super) async fn key_id(provider: &VendedCredentialProvider<AwsCredential>) -> String {
    provider.get_credential().await.unwrap().key_id.clone()
}

/// Lets the given time pass for the credentials fetched so far.
/// The tests that call this run with the time paused.
pub(super) async fn age(by: Duration) {
    tokio::time::advance(by).await;
}

/// Waits until the provider no longer fetches a credential in the background.
pub(super) async fn wait_for_refresh(provider: &VendedCredentialProvider<AwsCredential>) {
    drop(provider.source.refresh.lock().await);
}

#[expect(clippy::unwrap_used)]
pub(super) async fn paths(store: &dyn ObjectStore, prefix: Option<&str>) -> Vec<String> {
    let prefix = prefix.map(Path::from);
    let mut paths = store
        .list(prefix.as_ref())
        .map_ok(|x| x.location.to_string())
        .try_collect::<Vec<_>>()
        .await
        .unwrap();
    paths.sort();
    paths
}

#[expect(clippy::unwrap_used)]
pub(super) async fn read_bytes(store: &dyn ObjectStore, path: &Path) -> Vec<u8> {
    store
        .get(path)
        .await
        .unwrap()
        .bytes()
        .await
        .unwrap()
        .to_vec()
}

#[expect(clippy::unwrap_used)]
pub(super) async fn upload_multipart(multipart: &dyn MultipartStore, path: &Path, parts: &[&str]) {
    let id = multipart.create_multipart(path).await.unwrap();
    let mut uploaded = Vec::with_capacity(parts.len());
    for (idx, data) in parts.iter().enumerate() {
        let part = multipart
            .put_part(path, &id, idx, data.as_bytes().to_vec().into())
            .await
            .unwrap();
        uploaded.push(part);
    }
    multipart
        .complete_multipart(path, &id, uploaded)
        .await
        .unwrap();
}

/// Returns the object stores of a session that keep the data of each access level
/// in memory, and the requests for object stores.
#[expect(clippy::type_complexity, clippy::unwrap_used)]
pub(super) fn memory_stores() -> (
    VendedObjectStores,
    Arc<InMemory>,
    Arc<InMemory>,
    Arc<Mutex<Vec<(String, StorageAccess, bool)>>>,
) {
    let read = Arc::new(InMemory::new());
    let write = Arc::new(InMemory::new());
    let requests = Arc::new(Mutex::new(Vec::new()));
    let factory: VendedStoreFactory = {
        let (read, write, requests) = (read.clone(), write.clone(), requests.clone());
        Arc::new(move |request| {
            requests.lock().unwrap().push((
                request.location.to_string(),
                request.access,
                request.initial.is_some(),
            ));
            Ok(match request.access {
                StorageAccess::Read => read.clone() as Arc<dyn ObjectStore>,
                StorageAccess::ReadWrite => write.clone(),
            })
        })
    };
    (
        VendedObjectStores::with_factory(factory),
        read,
        write,
        requests,
    )
}

pub(super) fn registry() -> DynamicObjectStoreRegistry {
    let handle = Handle::current();
    DynamicObjectStoreRegistry::new(RuntimeHandle::new(handle.clone(), handle))
}

pub(super) type Providers =
    Arc<Mutex<Vec<(StorageAccess, Arc<VendedCredentialProvider<AwsCredential>>)>>>;

/// Returns object stores in memory, and the credential provider of each object store
/// that is created.
#[expect(clippy::unwrap_used)]
pub(super) fn provider_stores() -> (Arc<VendedObjectStores>, Providers) {
    let providers = Providers::default();
    let factory: VendedStoreFactory = {
        let providers = providers.clone();
        Arc::new(move |request| {
            let provider = Arc::new(VendedCredentialProvider::try_new(
                request.access,
                request.initial,
                request.fetch,
            )?);
            providers.lock().unwrap().push((request.access, provider));
            Ok(Arc::new(InMemory::new()) as Arc<dyn ObjectStore>)
        })
    };
    (
        Arc::new(VendedObjectStores::with_factory(factory)),
        providers,
    )
}

#[expect(clippy::unwrap_used)]
pub(super) fn provider(
    providers: &Providers,
    access: StorageAccess,
) -> Arc<VendedCredentialProvider<AwsCredential>> {
    let providers = providers.lock().unwrap();
    let (_, provider) = providers.iter().rfind(|(x, _)| *x == access).unwrap();
    Arc::clone(provider)
}

/// Returns how a worker fetches the storage credentials of the session, and the
/// requests of the worker so far.
#[expect(clippy::unwrap_used)]
pub(super) fn session_fetch(
    session: &Arc<VendedObjectStores>,
) -> (
    SessionStorageCredentialFetch,
    Arc<Mutex<Vec<StorageAccess>>>,
) {
    let requests = Arc::new(Mutex::new(Vec::new()));
    let fetch: SessionStorageCredentialFetch = {
        let (session, requests) = (Arc::clone(session), Arc::clone(&requests));
        Arc::new(move |request| {
            requests.lock().unwrap().push(request.access);
            let session = Arc::clone(&session);
            Box::pin(async move {
                session
                    .credentials(&request)
                    .await
                    .map_err(|e| format!("{e:?}"))
            })
        })
    };
    (fetch, requests)
}

/// Builds a [`VendedStoreFactory`] that dispatches to a distinct [`InMemory`] store
/// per S3 `access_key_id`, optionally recording every created key.
#[expect(clippy::unwrap_used)]
pub(super) fn key_routed_factory(
    stores_by_key: Vec<(&'static str, Arc<InMemory>)>,
    created_keys: Option<Arc<Mutex<Vec<String>>>>,
) -> VendedStoreFactory {
    Arc::new(move |request| match request.kind {
        StorageCredential::S3 { access_key_id, .. } => {
            if let Some(log) = &created_keys {
                log.lock().unwrap().push(access_key_id.clone());
            }
            stores_by_key
                .iter()
                .find(|(key, _)| *key == access_key_id.as_str())
                .map(|(_, store)| Arc::clone(store) as Arc<dyn ObjectStore>)
                .ok_or_else(|| object_store::Error::Generic {
                    store: "test",
                    source: "unexpected key".into(),
                })
        }
        _ => Err(object_store::Error::Generic {
            store: "test",
            source: "unexpected cred".into(),
        }),
    })
}
