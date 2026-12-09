// SPDX-License-Identifier: Apache-2.0

#[expect(clippy::unwrap_used)]
mod credentials;
#[expect(clippy::unwrap_used)]
mod routing;
#[expect(clippy::unwrap_used)]
mod worker;

use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use object_store::aws::AwsCredential;
use object_store::memory::InMemory;
use object_store::path::Path;
use object_store::{CredentialProvider, ObjectStore, ObjectStoreExt};
use sail_common::runtime::RuntimeHandle;
use sail_common_datafusion::catalog::{StorageAccess, StorageCredential, TableStorageCredentials};
use tokio::runtime::Handle;

use super::VendedObjectStores;
use super::credentials::{VendedCredentialAdapter, VendedCredentialProvider};
use super::types::{
    SessionStorageCredentialFetch, StorageCredentialFetch, TableOwnerKey, VendedRegistryTarget,
    VendedStoreFactory,
};
use crate::DynamicObjectStoreRegistry;

#[expect(clippy::unwrap_used)]
pub(super) fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_millis() as i64
}

pub(super) fn owner(name: &str) -> TableOwnerKey {
    TableOwnerKey::new("catalog", ["db"], name, false)
}

pub(super) fn s3_credentials(key: &str, expires_at_ms: Option<i64>) -> TableStorageCredentials {
    TableStorageCredentials {
        credential: StorageCredential::S3 {
            access_key_id: key.to_string(),
            secret_access_key: "secret-value".to_string(),
            session_token: Some("token-value".to_string()),
            endpoint: None,
        },
        expires_at_ms,
        access: StorageAccess::Read,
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
pub(super) async fn key_id(provider: &VendedCredentialProvider) -> String {
    VendedCredentialAdapter::<AwsCredential>::new(provider.clone())
        .get_credential()
        .await
        .unwrap()
        .key_id
        .clone()
}

/// Lets the given time pass for the credentials fetched so far.
/// The tests that call this run with the time paused.
pub(super) async fn age(by: Duration) {
    tokio::time::advance(by).await;
}

/// Waits until the provider no longer fetches a credential in the background.
pub(super) async fn wait_for_refresh(provider: &VendedCredentialProvider) {
    drop(provider.source.refresh.lock().await);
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

pub(super) fn registry() -> DynamicObjectStoreRegistry {
    let handle = Handle::current();
    DynamicObjectStoreRegistry::new(RuntimeHandle::new(handle.clone(), handle))
}

/// Returns a [`VendedObjectStores`] bound to a fresh [`DynamicObjectStoreRegistry`]
/// using the supplied custom store factory.
pub(super) fn provider_stores_with_factory(
    factory: VendedStoreFactory,
) -> (Arc<VendedObjectStores>, Arc<DynamicObjectStoreRegistry>) {
    let reg = Arc::new(registry());
    let stores = Arc::new(VendedObjectStores::with_factory(
        VendedRegistryTarget::Dynamic(Arc::clone(&reg)),
        factory,
    ));
    (stores, reg)
}

/// Returns a [`VendedObjectStores`] backed by in-memory object stores and its bound
/// [`DynamicObjectStoreRegistry`].
pub(super) fn provider_stores() -> (Arc<VendedObjectStores>, Arc<DynamicObjectStoreRegistry>) {
    let factory: VendedStoreFactory =
        Arc::new(move |_| Ok(Arc::new(InMemory::new()) as Arc<dyn ObjectStore>));
    provider_stores_with_factory(factory)
}

/// Returns how a worker fetches the storage credentials of the session.
pub(super) fn session_fetch(session: &Arc<VendedObjectStores>) -> SessionStorageCredentialFetch {
    let session = Arc::clone(session);
    Arc::new(move |request| {
        let session = Arc::clone(&session);
        Box::pin(async move {
            session
                .credentials(&request)
                .await
                .map_err(|e| format!("{e:?}"))
        })
    })
}
