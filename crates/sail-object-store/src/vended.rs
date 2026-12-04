// SPDX-License-Identifier: Apache-2.0

use std::collections::{HashMap, HashSet};
use std::fmt;
use std::future::Future;
use std::marker::PhantomData;
use std::ops::Range;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, RwLock};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use datafusion::execution::object_store::ObjectStoreRegistry;
use datafusion_common::{Result as DataFusionResult, plan_datafusion_err};
use futures::StreamExt;
use futures::future::BoxFuture;
use futures::stream::BoxStream;
use log::warn;
use object_store::aws::{AwsCredential, AwsCredentialProvider};
use object_store::azure::{AzureCredential, AzureCredentialProvider, MicrosoftAzureBuilder};
use object_store::gcp::{GcpCredential, GcpCredentialProvider, GoogleCloudStorageBuilder};
use object_store::multipart::{MultipartStore, PartId};
use object_store::path::Path;
use object_store::{
    CopyOptions, CredentialProvider, GetOptions, GetResult, ListResult, MultipartId,
    MultipartUpload, ObjectMeta, ObjectStore, PutMultipartOptions, PutOptions, PutPayload,
    PutResult, RenameOptions, Result,
};
use percent_encoding::percent_decode_str;
use sail_common::runtime::RuntimeHandle;
use sail_common_datafusion::catalog::{StorageAccess, StorageCredential, TableStorageCredentials};
use sail_common_datafusion::extension::SessionExtension;
use tokio::sync::OnceCell;
use tonic::codegen::Bytes;
use url::Url;

use crate::layers::lazy::LazyObjectStore;
use crate::layers::logging::LoggingObjectStore;
use crate::layers::multipart::RuntimeAwareMultipartStore;
use crate::layers::runtime::RuntimeAwareObjectStore;
use crate::registry::{
    canonical_scheme, get_store_with_multipart, register_store_preserving_multipart,
};
use crate::s3::{BucketRegions, get_s3_object_store_with_credentials};

/// A credential is replaced when it expires within this time.
const REFRESH_MARGIN: Duration = Duration::from_secs(300);
/// A credential that is not expired yet is replaced at most once within this time,
/// and a failed replacement is repeated after this time.
const REFRESH_INTERVAL: Duration = Duration::from_secs(30);
/// A credential without an expiration time is replaced after this time.
const DEFAULT_LIFETIME: Duration = Duration::from_secs(1800);
/// When no credential is valid and the credential cannot be fetched,
/// the requests within this time fail without another fetch.
const FAILURE_BACKOFF: Duration = Duration::from_secs(5);
/// A fetch of the credential that does not finish within this time fails.
const FETCH_TIMEOUT: Duration = Duration::from_secs(60);
/// The number of locations that are grouped by object store when they are deleted.
const DELETE_GROUP_SIZE: usize = 1000;

/// Gets the storage credentials for an access level from where they are issued.
/// The error message must not contain secret values.
pub type StorageCredentialFetch = Arc<
    dyn Fn(
            StorageAccess,
        ) -> BoxFuture<'static, std::result::Result<TableStorageCredentials, String>>
        + Send
        + Sync,
>;

fn credential_error(message: String) -> object_store::Error {
    object_store::Error::Generic {
        store: "vended credentials",
        source: message.into(),
    }
}

/// Returns the message of an error that says why a credential cannot be fetched.
fn credential_error_message(error: object_store::Error) -> String {
    match error {
        object_store::Error::Generic {
            store: "vended credentials",
            source,
        } => source.to_string(),
        error => error.to_string(),
    }
}

/// A credential of an object store that is created from a storage credential.
pub trait VendedCredential: Sized + Send + Sync + 'static {
    fn try_from_credential(credential: StorageCredential) -> Option<Self>;
}

impl VendedCredential for AwsCredential {
    fn try_from_credential(credential: StorageCredential) -> Option<Self> {
        match credential {
            StorageCredential::S3 {
                access_key_id,
                secret_access_key,
                session_token,
                endpoint: _,
            } => Some(AwsCredential {
                key_id: access_key_id,
                secret_key: secret_access_key,
                token: session_token,
            }),
            _ => None,
        }
    }
}

impl VendedCredential for AzureCredential {
    fn try_from_credential(credential: StorageCredential) -> Option<Self> {
        let StorageCredential::AzureSas { token } = credential else {
            return None;
        };
        // Split query parameters on `&` and `=` before percent-decoding each
        // key and value so that percent-encoded `&` (`%26`) or `=` (`%3D`)
        // inside a parameter value does not corrupt splitting.
        let pairs = token
            .trim()
            .trim_start_matches('?')
            .split('&')
            .filter(|x| !x.trim().is_empty())
            .map(|x| {
                let (key, value) = x.trim().split_once('=')?;
                let key = percent_decode_str(key).decode_utf8().ok()?.into_owned();
                let value = percent_decode_str(value).decode_utf8().ok()?.into_owned();
                Some((key, value))
            })
            .collect::<Option<Vec<_>>>()?;
        if pairs.is_empty() {
            return None;
        }
        Some(AzureCredential::SASToken(pairs))
    }
}

impl VendedCredential for GcpCredential {
    fn try_from_credential(credential: StorageCredential) -> Option<Self> {
        match credential {
            StorageCredential::GcsOauth { token } => Some(GcpCredential { bearer: token }),
            _ => None,
        }
    }
}

impl VendedCredential for StorageCredential {
    fn try_from_credential(credential: StorageCredential) -> Option<Self> {
        Some(credential)
    }
}

struct CurrentCredential<C> {
    credential: Arc<C>,
    expires_at_ms: Option<i64>,
    fetched_at: tokio::time::Instant,
}

impl<C> CurrentCredential<C> {
    /// Returns the time until the credential expires, or nothing if it does not expire.
    fn remaining(&self) -> Option<Duration> {
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|x| x.as_millis() as i64)
            .unwrap_or(i64::MAX);
        self.expires_at_ms.map(|expires_at_ms| {
            Duration::from_millis(expires_at_ms.saturating_sub(now).max(0) as u64)
        })
    }

    fn is_expired(&self) -> bool {
        self.remaining().is_some_and(|x| x.is_zero())
    }

    /// Whether the credential is valid but should be replaced.
    /// A credential without an expiration time is replaced regularly,
    /// since the storage may stop accepting it at a time that is not known.
    fn needs_refresh(&self) -> bool {
        let age = self.fetched_at.elapsed();
        age >= REFRESH_INTERVAL
            && self
                .remaining()
                .map_or(age >= DEFAULT_LIFETIME, |x| x <= REFRESH_MARGIN)
    }
}

struct CredentialState<C> {
    current: Option<CurrentCredential<C>>,
    /// The time and the error of the last fetch, if it failed.
    failure: Option<(tokio::time::Instant, String)>,
}

impl<C> CredentialState<C> {
    /// Whether a valid credential may be replaced now, which is not the case right
    /// after a failure to replace it.
    fn may_refresh(&self) -> bool {
        self.failure
            .as_ref()
            .is_none_or(|(at, _)| at.elapsed() >= REFRESH_INTERVAL)
    }
}

struct CredentialSource<C> {
    access: StorageAccess,
    fetch: StorageCredentialFetch,
    state: Mutex<CredentialState<C>>,
    /// Held while the credential is fetched, so that it is fetched once at a time.
    refresh: Arc<tokio::sync::Mutex<()>>,
}

impl<C: VendedCredential> CredentialSource<C> {
    fn state(&self) -> MutexGuard<'_, CredentialState<C>> {
        self.state.lock().unwrap_or_else(|e| e.into_inner())
    }

    fn current(
        credentials: TableStorageCredentials,
    ) -> std::result::Result<CurrentCredential<C>, String> {
        let credential = C::try_from_credential(credentials.credential)
            .ok_or_else(|| "the storage credential cannot be used for the storage".to_string())?;
        Ok(CurrentCredential {
            credential: Arc::new(credential),
            expires_at_ms: credentials.expires_at_ms,
            fetched_at: tokio::time::Instant::now(),
        })
    }

    /// Fetches the credential. The state is not locked while the credential is fetched.
    /// A fetch that times out or returns an expired credential fails.
    async fn fetch(&self) -> Result<(Arc<C>, Option<i64>)> {
        let fetched = match tokio::time::timeout(FETCH_TIMEOUT, (self.fetch)(self.access)).await {
            Ok(Ok(credentials)) => Self::current(credentials).and_then(|current| {
                if current.is_expired() {
                    Err("the storage credential has expired when it is issued".to_string())
                } else {
                    Ok(current)
                }
            }),
            Ok(Err(message)) => Err(message),
            Err(_) => Err(format!(
                "the storage credential is not issued within {} seconds",
                FETCH_TIMEOUT.as_secs()
            )),
        };
        let mut state = self.state();
        match fetched {
            Ok(fetched) => {
                let credential = (Arc::clone(&fetched.credential), fetched.expires_at_ms);
                state.current = Some(fetched);
                state.failure = None;
                Ok(credential)
            }
            Err(message) => {
                state.failure = Some((tokio::time::Instant::now(), message.clone()));
                Err(credential_error(message))
            }
        }
    }
}

/// Provides the storage credential issued for an access level to an object store.
/// The credential is fetched when it is first used and before it expires.
pub struct VendedCredentialProvider<C> {
    source: Arc<CredentialSource<C>>,
}

impl<C> Clone for VendedCredentialProvider<C> {
    fn clone(&self) -> Self {
        Self {
            source: Arc::clone(&self.source),
        }
    }
}

impl<C: VendedCredential> VendedCredentialProvider<C> {
    pub fn try_new(
        access: StorageAccess,
        initial: Option<TableStorageCredentials>,
        fetch: StorageCredentialFetch,
    ) -> Result<Self> {
        let current = initial
            .map(CredentialSource::current)
            .transpose()
            .map_err(credential_error)?;
        Ok(Self {
            source: Arc::new(CredentialSource {
                access,
                fetch,
                state: Mutex::new(CredentialState {
                    current,
                    failure: None,
                }),
                refresh: Arc::new(tokio::sync::Mutex::new(())),
            }),
        })
    }
}

impl<C> fmt::Debug for VendedCredentialProvider<C> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("VendedCredentialProvider")
            .field("access", &self.source.access)
            .finish_non_exhaustive()
    }
}

impl<C: VendedCredential> VendedCredentialProvider<C> {
    /// Returns the credential and the time when it expires, in milliseconds since
    /// the Unix epoch.
    async fn get(&self) -> Result<(Arc<C>, Option<i64>)> {
        let source = &self.source;
        {
            let state = source.state();
            if let Some(current) = state.current.as_ref()
                && !current.is_expired()
            {
                // A valid credential is replaced in the background, so that the requests
                // to the storage do not wait for the catalog.
                let refresh = current.needs_refresh() && state.may_refresh();
                let credential = (Arc::clone(&current.credential), current.expires_at_ms);
                drop(state);
                if refresh && let Ok(guard) = Arc::clone(&source.refresh).try_lock_owned() {
                    let source = Arc::clone(source);
                    tokio::spawn(async move {
                        let _guard = guard;
                        if let Err(e) = source.fetch().await {
                            warn!("failed to replace a storage credential before it expires: {e}");
                        }
                    });
                }
                return Ok(credential);
            }
        }
        // No credential is valid, so the requests wait for the one that fetches it.
        let _guard = source.refresh.lock().await;
        {
            let state = source.state();
            if let Some(current) = state.current.as_ref()
                && !current.is_expired()
            {
                return Ok((Arc::clone(&current.credential), current.expires_at_ms));
            }
            if let Some((at, message)) = state.failure.as_ref()
                && at.elapsed() < FAILURE_BACKOFF
            {
                return Err(credential_error(message.clone()));
            }
        }
        source.fetch().await
    }

    /// Returns the credential for one who keeps it and asks again before it expires.
    /// A valid credential that should be replaced is replaced first, and is returned
    /// if it cannot be replaced.
    async fn get_fresh(&self) -> Result<(Arc<C>, Option<i64>)> {
        let source = &self.source;
        let stale = |state: &CredentialState<C>| {
            state
                .current
                .as_ref()
                .is_some_and(|x| !x.is_expired() && x.needs_refresh())
                && state.may_refresh()
        };
        if stale(&source.state()) {
            let _guard = source.refresh.lock().await;
            if stale(&source.state())
                && let Err(e) = source.fetch().await
            {
                warn!("failed to replace a storage credential before it expires: {e}");
            }
        }
        self.get().await
    }

    /// Updates the cached credential in place when `credentials` is valid and at least
    /// as fresh as the currently cached credential.
    fn update_if_newer(&self, credentials: TableStorageCredentials) {
        let Ok(new_current) = CredentialSource::<C>::current(credentials) else {
            return;
        };
        if new_current.is_expired() {
            return;
        }
        let mut state = self.source.state();
        let should_replace = match state.current.as_ref() {
            None => true,
            Some(existing) if existing.is_expired() => true,
            Some(existing) => match (new_current.expires_at_ms, existing.expires_at_ms) {
                (Some(new_exp), Some(old_exp)) => new_exp >= old_exp,
                _ => true,
            },
        };
        if should_replace {
            state.current = Some(new_current);
            state.failure = None;
        }
    }
}

#[async_trait::async_trait]
impl<C: VendedCredential> CredentialProvider for VendedCredentialProvider<C> {
    type Credential = C;

    async fn get_credential(&self) -> Result<Arc<C>> {
        Ok(self.get().await?.0)
    }
}

/// Thin stateless adapter that converts credentials from a shared
/// [`VendedCredentialProvider<StorageCredential>`] into a backend-specific
/// object-store credential without adding a second refresh loop or lock layer.
struct VendedCredentialAdapter<C> {
    inner: VendedCredentialProvider<StorageCredential>,
    expected_kind: Option<StorageCredential>,
    _marker: PhantomData<fn() -> C>,
}

impl<C> VendedCredentialAdapter<C> {
    fn new(
        inner: VendedCredentialProvider<StorageCredential>,
        expected_kind: Option<StorageCredential>,
    ) -> Self {
        Self {
            inner,
            expected_kind,
            _marker: PhantomData,
        }
    }
}

impl<C> fmt::Debug for VendedCredentialAdapter<C> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("VendedCredentialAdapter")
            .field("inner", &self.inner)
            .finish_non_exhaustive()
    }
}

#[async_trait::async_trait]
impl<C: VendedCredential> CredentialProvider for VendedCredentialAdapter<C> {
    type Credential = C;

    async fn get_credential(&self) -> Result<Arc<C>> {
        let (credential, _) = self.inner.get().await?;
        if let Some(expected) = &self.expected_kind
            && !credential.is_for_storage_of(expected)
        {
            return Err(credential_error(
                "the storage credential is for another storage than before".to_string(),
            ));
        }
        let converted = C::try_from_credential(credential.as_ref().clone()).ok_or_else(|| {
            credential_error("the storage credential cannot be used for the storage".to_string())
        })?;
        Ok(Arc::new(converted))
    }
}

/// The storage credentials issued for an owner in a session.
///
/// The object stores of the session and the workers of the session get the credentials
/// from here, so that the catalog is asked once for all of them. A worker has the
/// credentials that it fetched from the session here, so that the session is asked once
/// for the object stores of the worker.
struct SessionCredentials {
    read: VendedCredentialProvider<StorageCredential>,
    write: VendedCredentialProvider<StorageCredential>,
}

impl SessionCredentials {
    fn provider(&self, access: StorageAccess) -> VendedCredentialProvider<StorageCredential> {
        match access {
            StorageAccess::Read => self.read.clone(),
            StorageAccess::ReadWrite => self.write.clone(),
        }
    }

    async fn get(
        &self,
        access: StorageAccess,
    ) -> std::result::Result<TableStorageCredentials, String> {
        let provider = match access {
            StorageAccess::Read => &self.read,
            StorageAccess::ReadWrite => &self.write,
        };
        let (credential, expires_at_ms) = provider
            .get_fresh()
            .await
            .map_err(credential_error_message)?;
        Ok(TableStorageCredentials {
            credential: credential.as_ref().clone(),
            expires_at_ms,
            access,
        })
    }

    async fn get_for_store(
        &self,
        access: StorageAccess,
    ) -> std::result::Result<TableStorageCredentials, String> {
        let provider = match access {
            StorageAccess::Read => &self.read,
            StorageAccess::ReadWrite => &self.write,
        };
        let (credential, expires_at_ms) = provider.get().await.map_err(credential_error_message)?;
        Ok(TableStorageCredentials {
            credential: credential.as_ref().clone(),
            expires_at_ms,
            access,
        })
    }

    fn update_initial(&self, initial: TableStorageCredentials) {
        self.read.update_if_newer(initial.clone());
        if initial.access == StorageAccess::ReadWrite {
            self.write.update_if_newer(initial);
        }
    }
}

/// A storage location that the workers of a session access in the same way as
/// the session. It has no storage credentials.
#[derive(Debug, Clone, Eq, PartialEq)]
pub struct StorageRoute {
    pub location: String,
    pub owner: String,
    /// The version of the storage locations of the session in which the session started
    /// to access the location in this way. The workers replace the object stores of a
    /// location that the session accesses anew, e.g. for another storage.
    pub version: u64,
    /// The reason why the catalog issued no storage credentials for the owner, in which
    /// case the location is accessed with the storage credentials of the environment.
    pub not_issued: Option<String>,
}

/// The storage locations that the workers of a session access in the same way as
/// the session, with the storage credentials that they request from the session.
#[derive(Clone, Eq, PartialEq)]
pub struct StorageRoutes {
    /// The number of changes to the storage locations in the session.
    pub version: u64,
    /// The value that a request for storage credentials of the session must have.
    pub token: Vec<u8>,
    pub routes: Vec<StorageRoute>,
}

impl fmt::Debug for StorageRoutes {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("StorageRoutes")
            .field("version", &self.version)
            .field("token", &"<redacted>")
            .field("routes", &self.routes)
            .finish()
    }
}

/// A request of a worker for the storage credentials of its session.
#[derive(Clone)]
pub struct StorageCredentialsRequest {
    pub token: Arc<[u8]>,
    pub owner: String,
    pub location: String,
    pub access: StorageAccess,
}

/// Gets the storage credentials for a worker from its session.
/// The error message must not contain secret values.
pub type SessionStorageCredentialFetch = Arc<
    dyn Fn(
            StorageCredentialsRequest,
        ) -> BoxFuture<'static, std::result::Result<TableStorageCredentials, String>>
        + Send
        + Sync,
>;

/// The reason why a session does not give storage credentials to a worker.
#[derive(Debug, Clone, Eq, PartialEq)]
pub enum StorageCredentialsError {
    /// The request is not from a worker of the session.
    Denied,
    /// The session has no credentials for the request, with a message without
    /// secret values.
    Unavailable(String),
}

type CanonicalPlace = (String, String, String);
type SessionRouteKey = (String, CanonicalPlace);

#[derive(Clone)]
struct SessionRoute {
    location: Url,
    /// The version of the routes of the session in which the route was added.
    version: u64,
    not_issued: Option<String>,
    /// The storage credential kind this route's object stores were created for,
    /// used to refresh credentials in place without rebuilding object stores.
    kind: Option<StorageCredential>,
    /// The credentials issued for the owner, which a worker does not have.
    credentials: Option<Arc<SessionCredentials>>,
}

impl SessionRoute {
    fn is(&self, route: &StorageRoute) -> bool {
        self.location.as_str() == route.location
            && self.version == route.version
            && self.not_issued == route.not_issued
    }
}

#[derive(Default)]
struct SessionRoutes {
    /// The number of changes to the routes in the session, or for a worker, the version
    /// of the routes that it has from its session.
    version: u64,
    /// The routes by `(owner, canonical_place)`. A single owner may have multiple
    /// prefix routes, and multiple owners may share the same canonical storage location.
    routes: HashMap<SessionRouteKey, SessionRoute>,
    /// The routes for the workers of the session, until the routes change.
    snapshot: Option<Arc<StorageRoutes>>,
    /// For a worker, the token of the session whose routes it has. The worker only
    /// follows the routes that come with this token.
    token: Option<Arc<[u8]>>,
}

fn same_token(a: &[u8], b: &[u8]) -> bool {
    if a.len() != b.len() {
        return false;
    }
    // The time of the comparison does not depend on where the values differ.
    let diff = a
        .iter()
        .zip(b)
        .fold(0u8, |acc, (&x, &y)| acc | std::hint::black_box(x ^ y));
    std::hint::black_box(diff) == 0
}

fn canonical_url(location: &Url) -> Option<Url> {
    let scheme = location.scheme();
    let canonical = canonical_scheme(scheme);
    if scheme == canonical {
        return None;
    }
    let rest = location.as_str().strip_prefix(scheme)?;
    Url::parse(&format!("{canonical}{rest}")).ok()
}

/// The description of an object store that accesses a storage location
/// with the credentials issued for an access level.
pub struct VendedStoreRequest<'a> {
    pub location: &'a Url,
    pub access: StorageAccess,
    /// A credential of the kind that is issued for the storage location.
    pub kind: &'a StorageCredential,
    /// The credentials to start with, if they are fetched already.
    pub initial: Option<TableStorageCredentials>,
    pub fetch: StorageCredentialFetch,
}

type StorePair = (Arc<dyn ObjectStore>, Option<Arc<dyn MultipartStore>>);

pub type VendedStoreFactory =
    Arc<dyn Fn(VendedStoreRequest<'_>) -> Result<Arc<dyn ObjectStore>> + Send + Sync>;

pub type VendedMultipartStoreFactory =
    Arc<dyn Fn(VendedStoreRequest<'_>) -> Result<StorePair> + Send + Sync>;

enum StoreFactory {
    Default {
        runtime: RuntimeHandle,
        regions: Arc<BucketRegions>,
    },
    Custom(VendedStoreFactory),
    CustomMultipart(VendedMultipartStoreFactory),
}

impl StoreFactory {
    fn supports_multipart(&self) -> bool {
        matches!(self, Self::Default { .. } | Self::CustomMultipart(_))
    }
}

struct LazyStorePairCell<F> {
    cell: OnceCell<StorePair>,
    initializer: F,
}

impl<F> LazyStorePairCell<F> {
    fn get(&self) -> Option<&StorePair> {
        self.cell.get()
    }
}

impl<F, Fut> LazyStorePairCell<F>
where
    F: Fn() -> Fut,
    Fut: Future<Output = Result<StorePair>>,
{
    async fn get_or_try_init(&self) -> Result<&StorePair> {
        self.cell
            .get_or_try_init(async || (self.initializer)().await)
            .await
    }
}

struct LazyStorePair<F> {
    inner: Arc<LazyStorePairCell<F>>,
}

impl<F> LazyStorePair<F> {
    fn new(initializer: F) -> Self {
        Self {
            inner: Arc::new(LazyStorePairCell {
                cell: OnceCell::new(),
                initializer,
            }),
        }
    }
}

impl<F> fmt::Display for LazyStorePair<F> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self.inner.get() {
            Some((store, _)) => write!(f, "LazyStorePair({store})"),
            None => write!(f, "LazyStorePair(uninitialized)"),
        }
    }
}

impl<F> fmt::Debug for LazyStorePair<F> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self.inner.get() {
            Some((store, multipart)) => f
                .debug_struct("LazyStorePair")
                .field("store", store)
                .field("multipart", &multipart.is_some())
                .finish(),
            None => write!(f, "LazyStorePair(uninitialized)"),
        }
    }
}

#[async_trait::async_trait]
#[warn(clippy::missing_trait_methods)]
impl<F, Fut> ObjectStore for LazyStorePair<F>
where
    F: Fn() -> Fut + Send + Sync + 'static,
    Fut: Future<Output = Result<StorePair>> + Send,
{
    async fn put_opts(
        &self,
        location: &Path,
        payload: PutPayload,
        opts: PutOptions,
    ) -> Result<PutResult> {
        self.inner
            .get_or_try_init()
            .await?
            .0
            .put_opts(location, payload, opts)
            .await
    }

    async fn put_multipart_opts(
        &self,
        location: &Path,
        opts: PutMultipartOptions,
    ) -> Result<Box<dyn MultipartUpload>> {
        self.inner
            .get_or_try_init()
            .await?
            .0
            .put_multipart_opts(location, opts)
            .await
    }

    async fn get_opts(&self, location: &Path, options: GetOptions) -> Result<GetResult> {
        self.inner
            .get_or_try_init()
            .await?
            .0
            .get_opts(location, options)
            .await
    }

    async fn get_ranges(&self, location: &Path, ranges: &[Range<u64>]) -> Result<Vec<Bytes>> {
        self.inner
            .get_or_try_init()
            .await?
            .0
            .get_ranges(location, ranges)
            .await
    }

    fn delete_stream(
        &self,
        locations: BoxStream<'static, Result<Path>>,
    ) -> BoxStream<'static, Result<Path>> {
        let inner = Arc::clone(&self.inner);
        futures::stream::once(async move {
            match inner.get_or_try_init().await {
                Ok((store, _)) => store.delete_stream(locations),
                Err(e) => futures::stream::once(async { Err(e) }).boxed(),
            }
        })
        .flatten()
        .boxed()
    }

    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, Result<ObjectMeta>> {
        let prefix = prefix.cloned();
        let inner = Arc::clone(&self.inner);
        futures::stream::once(async move {
            match inner.get_or_try_init().await {
                Ok((store, _)) => store.list(prefix.as_ref()),
                Err(e) => futures::stream::once(async { Err(e) }).boxed(),
            }
        })
        .flatten()
        .boxed()
    }

    fn list_with_offset(
        &self,
        prefix: Option<&Path>,
        offset: &Path,
    ) -> BoxStream<'static, Result<ObjectMeta>> {
        let prefix = prefix.cloned();
        let offset = offset.clone();
        let inner = Arc::clone(&self.inner);
        futures::stream::once(async move {
            match inner.get_or_try_init().await {
                Ok((store, _)) => store.list_with_offset(prefix.as_ref(), &offset),
                Err(e) => futures::stream::once(async { Err(e) }).boxed(),
            }
        })
        .flatten()
        .boxed()
    }

    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> Result<ListResult> {
        self.inner
            .get_or_try_init()
            .await?
            .0
            .list_with_delimiter(prefix)
            .await
    }

    async fn copy_opts(&self, from: &Path, to: &Path, options: CopyOptions) -> Result<()> {
        self.inner
            .get_or_try_init()
            .await?
            .0
            .copy_opts(from, to, options)
            .await
    }

    async fn rename_opts(&self, from: &Path, to: &Path, options: RenameOptions) -> Result<()> {
        self.inner
            .get_or_try_init()
            .await?
            .0
            .rename_opts(from, to, options)
            .await
    }
}

#[async_trait::async_trait]
#[warn(clippy::missing_trait_methods)]
impl<F, Fut> MultipartStore for LazyStorePair<F>
where
    F: Fn() -> Fut + Send + Sync + 'static,
    Fut: Future<Output = Result<StorePair>> + Send,
{
    async fn create_multipart(&self, path: &Path) -> Result<MultipartId> {
        let (_, multipart) = self.inner.get_or_try_init().await?;
        let Some(multipart) = multipart else {
            return Err(object_store::Error::NotSupported {
                source: "multipart upload is not supported for this storage route".into(),
            });
        };
        multipart.create_multipart(path).await
    }

    async fn create_multipart_opts(
        &self,
        path: &Path,
        opts: PutMultipartOptions,
    ) -> Result<MultipartId> {
        let (_, multipart) = self.inner.get_or_try_init().await?;
        let Some(multipart) = multipart else {
            return Err(object_store::Error::NotSupported {
                source: "multipart upload is not supported for this storage route".into(),
            });
        };
        multipart.create_multipart_opts(path, opts).await
    }

    async fn put_part(
        &self,
        path: &Path,
        id: &MultipartId,
        part_idx: usize,
        data: PutPayload,
    ) -> Result<PartId> {
        let (_, multipart) = self.inner.get_or_try_init().await?;
        let Some(multipart) = multipart else {
            return Err(object_store::Error::NotSupported {
                source: "multipart upload is not supported for this storage route".into(),
            });
        };
        multipart.put_part(path, id, part_idx, data).await
    }

    async fn complete_multipart(
        &self,
        path: &Path,
        id: &MultipartId,
        parts: Vec<PartId>,
    ) -> Result<PutResult> {
        let (_, multipart) = self.inner.get_or_try_init().await?;
        let Some(multipart) = multipart else {
            return Err(object_store::Error::NotSupported {
                source: "multipart upload is not supported for this storage route".into(),
            });
        };
        multipart.complete_multipart(path, id, parts).await
    }

    async fn abort_multipart(&self, path: &Path, id: &MultipartId) -> Result<()> {
        let (_, multipart) = self.inner.get_or_try_init().await?;
        let Some(multipart) = multipart else {
            return Err(object_store::Error::NotSupported {
                source: "multipart upload is not supported for this storage route".into(),
            });
        };
        multipart.abort_multipart(path, id).await
    }
}

fn lazy_store_pair(store: impl ObjectStore + MultipartStore) -> StorePair {
    let store = Arc::new(store);
    (store.clone(), Some(store))
}

/// Creates the object store and its multipart upload interface in the same way as
/// the object store that uses the credentials of the environment, except for the
/// credentials. All cloud backends (S3, Azure, GCS) are initialized lazily on first
/// I/O and share a single credential cache via [`VendedCredentialAdapter`].
fn create_vended_store(
    runtime: &RuntimeHandle,
    regions: &Arc<BucketRegions>,
    location: &Url,
    kind: &StorageCredential,
    provider: VendedCredentialProvider<StorageCredential>,
    expected_kind: Option<StorageCredential>,
) -> Result<StorePair> {
    let io = runtime.io();
    let mut multipart = None;
    let store = RuntimeAwareObjectStore::try_new(
        || {
            let (store, store_multipart) = match kind {
                StorageCredential::S3 { .. } | StorageCredential::S3Environment { .. } => {
                    // The storage is accessed with the credentials of the environment
                    // if the catalog only names the storage.
                    let aws_provider: Option<AwsCredentialProvider> = match kind {
                        StorageCredential::S3 { .. } => Some(Arc::new(VendedCredentialAdapter::<
                            AwsCredential,
                        >::new(
                            provider, expected_kind
                        ))),
                        _ => None,
                    };
                    let url = location.clone();
                    let regions = Arc::clone(regions);
                    let endpoint = kind.s3_endpoint().cloned();
                    lazy_store_pair(LazyObjectStore::new(move || {
                        let url = url.clone();
                        let aws_provider = aws_provider.clone();
                        let regions = Arc::clone(&regions);
                        let endpoint = endpoint.clone();
                        async move {
                            get_s3_object_store_with_credentials(
                                &url,
                                aws_provider,
                                Some(regions.as_ref()),
                                endpoint.as_ref(),
                            )
                            .await
                        }
                    }))
                }
                StorageCredential::AzureSas { .. } => {
                    let azure_provider: AzureCredentialProvider = Arc::new(
                        VendedCredentialAdapter::<AzureCredential>::new(provider, expected_kind),
                    );
                    let url = location.to_string();
                    lazy_store_pair(LazyObjectStore::new(move || {
                        let url = url.clone();
                        let azure_provider = Arc::clone(&azure_provider);
                        async move {
                            MicrosoftAzureBuilder::from_env()
                                .with_url(url)
                                .with_credentials(azure_provider)
                                .build()
                        }
                    }))
                }
                StorageCredential::GcsOauth { .. } => {
                    let gcp_provider: GcpCredentialProvider = Arc::new(VendedCredentialAdapter::<
                        GcpCredential,
                    >::new(
                        provider, expected_kind
                    ));
                    let url = location.to_string();
                    lazy_store_pair(LazyObjectStore::new(move || {
                        let url = url.clone();
                        let gcp_provider = Arc::clone(&gcp_provider);
                        async move {
                            GoogleCloudStorageBuilder::from_env()
                                .with_url(url)
                                .with_credentials(gcp_provider)
                                .build()
                        }
                    }))
                }
            };
            multipart = store_multipart;
            Ok(Arc::new(LoggingObjectStore::new(store)) as Arc<dyn ObjectStore>)
        },
        io.clone(),
    )?;
    let multipart = multipart.map(|x| {
        Arc::new(RuntimeAwareMultipartStore::new(x, io.clone())) as Arc<dyn MultipartStore>
    });
    Ok((Arc::new(store), multipart))
}

#[derive(Clone)]
struct Route {
    prefix: Path,
    prefix_len: usize,
    owner: String,
    seq: u64,
    /// For object stores that do not use credentials issued for the owner, whether an
    /// access to the storage failed in a way that missing access can cause.
    not_issued_failed: Option<Arc<AtomicBool>>,
    read: Arc<dyn ObjectStore>,
    write: Arc<dyn ObjectStore>,
    write_multipart: Option<Arc<dyn MultipartStore>>,
}

impl fmt::Debug for Route {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Route")
            .field("prefix", &self.prefix)
            .field("prefix_len", &self.prefix_len)
            .field("owner", &self.owner)
            .field("seq", &self.seq)
            .field("not_issued_failed", &self.not_issued_failed)
            .field("read", &self.read)
            .field("write", &self.write)
            .field("write_multipart", &self.write_multipart.is_some())
            .finish()
    }
}

/// Returns the error of an object store as a message with the reason why the catalog
/// issued no storage credentials for the location.
///
/// The message has the causes of the error and is the innermost error, since the error
/// that a client gets for a failed statement can be the innermost error only.
fn not_issued_error(
    source: Box<dyn std::error::Error + Send + Sync>,
    reason: &str,
) -> Box<dyn std::error::Error + Send + Sync> {
    let mut message = source.to_string();
    let mut cause = source.source();
    while let Some(error) = cause {
        let text = error.to_string();
        if !message.contains(&text) {
            message.push_str(": ");
            message.push_str(&text);
        }
        cause = error.source();
    }
    format!("{message} ({reason})").into()
}

/// An object store that accesses a location for which the catalog issued no storage
/// credentials with the object store of the environment, and adds the reason of the
/// catalog to the errors that can be caused by missing access to the storage.
/// The kind of the error is kept. Other errors, such as an object that is not found,
/// are returned as they are.
#[derive(Debug)]
struct NotIssuedObjectStore {
    inner: Arc<dyn ObjectStore>,
    reason: Arc<str>,
    /// Whether such an error occurred, after which the catalog is asked for credentials
    /// again when the table is next used, since the environment may have no access.
    failed: Arc<AtomicBool>,
}

impl NotIssuedObjectStore {
    fn explain(
        reason: &Arc<str>,
        failed: &AtomicBool,
        error: object_store::Error,
    ) -> object_store::Error {
        use object_store::Error;

        let explain = |source| {
            failed.store(true, Ordering::Relaxed);
            not_issued_error(source, reason)
        };
        match error {
            Error::Generic { store, source } => Error::Generic {
                store,
                source: explain(source),
            },
            Error::Unauthenticated { path, source } => Error::Unauthenticated {
                path,
                source: explain(source),
            },
            Error::PermissionDenied { path, source } => Error::PermissionDenied {
                path,
                source: explain(source),
            },
            error => error,
        }
    }

    fn explained<T>(&self, result: Result<T>) -> Result<T> {
        result.map_err(|e| Self::explain(&self.reason, &self.failed, e))
    }

    fn explained_stream<T: 'static>(
        &self,
        stream: BoxStream<'static, Result<T>>,
    ) -> BoxStream<'static, Result<T>> {
        let reason = Arc::clone(&self.reason);
        let failed = Arc::clone(&self.failed);
        stream
            .map(move |result| result.map_err(|e| Self::explain(&reason, &failed, e)))
            .boxed()
    }
}

impl fmt::Display for NotIssuedObjectStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.inner.fmt(f)
    }
}

#[async_trait::async_trait]
#[warn(clippy::missing_trait_methods)]
impl ObjectStore for NotIssuedObjectStore {
    async fn put_opts(
        &self,
        location: &Path,
        payload: PutPayload,
        opts: PutOptions,
    ) -> Result<PutResult> {
        self.explained(self.inner.put_opts(location, payload, opts).await)
    }

    async fn put_multipart_opts(
        &self,
        location: &Path,
        opts: PutMultipartOptions,
    ) -> Result<Box<dyn MultipartUpload>> {
        self.explained(self.inner.put_multipart_opts(location, opts).await)
    }

    async fn get_opts(&self, location: &Path, options: GetOptions) -> Result<GetResult> {
        self.explained(self.inner.get_opts(location, options).await)
    }

    async fn get_ranges(&self, location: &Path, ranges: &[Range<u64>]) -> Result<Vec<Bytes>> {
        self.explained(self.inner.get_ranges(location, ranges).await)
    }

    fn delete_stream(
        &self,
        locations: BoxStream<'static, Result<Path>>,
    ) -> BoxStream<'static, Result<Path>> {
        self.explained_stream(self.inner.delete_stream(locations))
    }

    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, Result<ObjectMeta>> {
        self.explained_stream(self.inner.list(prefix))
    }

    fn list_with_offset(
        &self,
        prefix: Option<&Path>,
        offset: &Path,
    ) -> BoxStream<'static, Result<ObjectMeta>> {
        self.explained_stream(self.inner.list_with_offset(prefix, offset))
    }

    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> Result<ListResult> {
        self.explained(self.inner.list_with_delimiter(prefix).await)
    }

    async fn copy_opts(&self, from: &Path, to: &Path, options: CopyOptions) -> Result<()> {
        self.explained(self.inner.copy_opts(from, to, options).await)
    }

    async fn rename_opts(&self, from: &Path, to: &Path, options: RenameOptions) -> Result<()> {
        self.explained(self.inner.rename_opts(from, to, options).await)
    }
}

/// Multipart upload counterpart to [`NotIssuedObjectStore`] that delegates to the
/// bucket's default multipart store while annotating access-related errors with the
/// catalog refusal reason and invalidating the negative cache on such failures.
struct NotIssuedMultipartStore {
    inner: Arc<dyn MultipartStore>,
    reason: Arc<str>,
    failed: Arc<AtomicBool>,
}

impl NotIssuedMultipartStore {
    fn explained<T>(&self, result: Result<T>) -> Result<T> {
        result.map_err(|e| NotIssuedObjectStore::explain(&self.reason, &self.failed, e))
    }
}

#[async_trait::async_trait]
#[warn(clippy::missing_trait_methods)]
impl MultipartStore for NotIssuedMultipartStore {
    async fn create_multipart(&self, path: &Path) -> Result<MultipartId> {
        self.explained(self.inner.create_multipart(path).await)
    }

    async fn create_multipart_opts(
        &self,
        path: &Path,
        opts: PutMultipartOptions,
    ) -> Result<MultipartId> {
        self.explained(self.inner.create_multipart_opts(path, opts).await)
    }

    async fn put_part(
        &self,
        path: &Path,
        id: &MultipartId,
        part_idx: usize,
        data: PutPayload,
    ) -> Result<PartId> {
        self.explained(self.inner.put_part(path, id, part_idx, data).await)
    }

    async fn complete_multipart(
        &self,
        path: &Path,
        id: &MultipartId,
        parts: Vec<PartId>,
    ) -> Result<PutResult> {
        self.explained(self.inner.complete_multipart(path, id, parts).await)
    }

    async fn abort_multipart(&self, path: &Path, id: &MultipartId) -> Result<()> {
        self.explained(self.inner.abort_multipart(path, id).await)
    }
}

/// Selects the highest-priority route matching `location`.
///
/// `routes` is pre-sorted by descending `prefix_len`, then vended routes before
/// `not_issued` routes, then descending insertion sequence, so the first match
/// is guaranteed to be the longest matching prefix.
fn select_route<'a>(routes: &'a [Route], location: &Path) -> Option<&'a Route> {
    routes
        .iter()
        .find(|route| location.prefix_matches(&route.prefix))
}

fn sort_routes(routes: &mut [Route]) {
    routes.sort_by(|a, b| {
        b.prefix_len
            .cmp(&a.prefix_len)
            .then_with(|| {
                a.not_issued_failed
                    .is_some()
                    .cmp(&b.not_issued_failed.is_some())
            })
            .then_with(|| b.seq.cmp(&a.seq))
    });
}

/// An object store that accesses the locations under registered path prefixes
/// with the object stores registered for the prefix, and all other locations with
/// the default object store.
///
/// Each prefix has an object store for reading and an object store (plus optional
/// [`MultipartStore`]) for writing, so that write credentials are only needed when
/// the location is written, while preserving multipart uploads for both vended and
/// non-vended paths in the same bucket.
pub struct PrefixRoutingObjectStore {
    default: Arc<dyn ObjectStore>,
    default_multipart: Option<Arc<dyn MultipartStore>>,
    /// Pre-sorted by descending prefix segment length for O(1)-per-route lookup
    /// and lock-free snapshot sharing in `delete_stream`.
    routes: RwLock<Arc<[Route]>>,
    next_seq: AtomicU64,
    multipart_registered: AtomicBool,
}

impl fmt::Debug for PrefixRoutingObjectStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PrefixRoutingObjectStore")
            .field("default", &self.default)
            .field("default_multipart", &self.default_multipart.is_some())
            .field("routes", &self.routes())
            .finish()
    }
}

impl PrefixRoutingObjectStore {
    pub fn new(default: Arc<dyn ObjectStore>) -> Self {
        Self::with_multipart(default, None)
    }

    pub fn with_multipart(
        default: Arc<dyn ObjectStore>,
        default_multipart: Option<Arc<dyn MultipartStore>>,
    ) -> Self {
        Self {
            default,
            default_multipart,
            routes: RwLock::new(Arc::from([])),
            next_seq: AtomicU64::new(1),
            multipart_registered: AtomicBool::new(false),
        }
    }

    fn has_default_multipart(&self) -> bool {
        self.default_multipart.is_some()
    }

    fn multipart_registered(&self) -> bool {
        self.multipart_registered.load(Ordering::Acquire)
    }

    fn mark_multipart_registered(&self) {
        self.multipart_registered.store(true, Ordering::Release);
    }

    fn routes(&self) -> Arc<[Route]> {
        Arc::clone(&self.routes.read().unwrap_or_else(|e| e.into_inner()))
    }

    /// Registers the object stores for a path prefix and owner, replacing any
    /// prior route for the same `(prefix, owner)` without evicting other owners
    /// sharing the prefix.
    pub fn set_route(
        &self,
        prefix: Path,
        owner: &str,
        read: Arc<dyn ObjectStore>,
        write: Arc<dyn ObjectStore>,
    ) {
        self.set_route_with_multipart(prefix, owner, read, write, None);
    }

    /// Registers the object stores and optional [`MultipartStore`] for a path
    /// prefix and owner, replacing any prior route for the same `(prefix, owner)`
    /// without evicting other owners sharing the prefix.
    pub fn set_route_with_multipart(
        &self,
        prefix: Path,
        owner: &str,
        read: Arc<dyn ObjectStore>,
        write: Arc<dyn ObjectStore>,
        write_multipart: Option<Arc<dyn MultipartStore>>,
    ) {
        let prefix_len = prefix.parts().count();
        let seq = self.next_seq.fetch_add(1, Ordering::Relaxed);
        self.push_route(Route {
            prefix,
            prefix_len,
            owner: owner.to_string(),
            seq,
            not_issued_failed: None,
            read,
            write,
            write_multipart,
        });
    }

    /// Accesses the path prefix with the default object store (and default multipart
    /// store if available), adding the reason why the catalog issued no storage
    /// credentials for the owner to access-related errors.
    fn set_not_issued_route(&self, prefix: Path, owner: &str, reason: &str) {
        let failed = Arc::new(AtomicBool::new(false));
        let reason: Arc<str> = Arc::from(reason);
        let store: Arc<dyn ObjectStore> = Arc::new(NotIssuedObjectStore {
            inner: Arc::clone(&self.default),
            reason: Arc::clone(&reason),
            failed: Arc::clone(&failed),
        });
        let write_multipart = self.default_multipart.as_ref().map(|inner| {
            Arc::new(NotIssuedMultipartStore {
                inner: Arc::clone(inner),
                reason,
                failed: Arc::clone(&failed),
            }) as Arc<dyn MultipartStore>
        });
        let prefix_len = prefix.parts().count();
        let seq = self.next_seq.fetch_add(1, Ordering::Relaxed);
        self.push_route(Route {
            prefix,
            prefix_len,
            owner: owner.to_string(),
            seq,
            not_issued_failed: Some(failed),
            read: Arc::clone(&store),
            write: store,
            write_multipart,
        });
    }

    fn push_route(&self, route: Route) {
        let mut guard = self.routes.write().unwrap_or_else(|e| e.into_inner());
        let mut updated: Vec<Route> = guard
            .iter()
            .filter(|x| !(x.prefix == route.prefix && x.owner == route.owner))
            .cloned()
            .collect();
        updated.push(route);
        sort_routes(&mut updated);
        *guard = Arc::from(updated);
    }

    /// Removes the object stores registered for the owner.
    pub fn remove_routes(&self, owner: &str) {
        let mut guard = self.routes.write().unwrap_or_else(|e| e.into_inner());
        if !guard.iter().any(|route| route.owner == owner) {
            return;
        }
        let updated: Vec<Route> = guard
            .iter()
            .filter(|route| route.owner != owner)
            .cloned()
            .collect();
        *guard = Arc::from(updated);
    }

    /// Removes the object stores registered for a specific `(prefix, owner)`.
    pub fn remove_route(&self, prefix: &Path, owner: &str) {
        let mut guard = self.routes.write().unwrap_or_else(|e| e.into_inner());
        if !guard
            .iter()
            .any(|route| &route.prefix == prefix && route.owner == owner)
        {
            return;
        }
        let updated: Vec<Route> = guard
            .iter()
            .filter(|route| !(&route.prefix == prefix && route.owner == owner))
            .cloned()
            .collect();
        *guard = Arc::from(updated);
    }

    /// Whether the path prefix is accessed with credentials issued for the owner.
    fn has_route(&self, prefix: &Path, owner: &str) -> bool {
        self.routes().iter().any(|route| {
            route.not_issued_failed.is_none() && &route.prefix == prefix && route.owner == owner
        })
    }

    /// Whether an access to the path prefix failed without credentials issued for the
    /// owner, in a way that missing access can cause.
    fn not_issued_failed(&self, prefix: &Path, owner: &str) -> bool {
        self.routes().iter().any(|route| {
            &route.prefix == prefix
                && route.owner == owner
                && route
                    .not_issued_failed
                    .as_ref()
                    .is_some_and(|failed| failed.load(Ordering::Relaxed))
        })
    }

    fn reader(&self, location: Option<&Path>) -> Arc<dyn ObjectStore> {
        let routes = self.routes();
        location
            .and_then(|location| select_route(&routes, location))
            .map_or_else(
                || Arc::clone(&self.default),
                |route| Arc::clone(&route.read),
            )
    }

    fn writer(&self, location: &Path) -> Arc<dyn ObjectStore> {
        let routes = self.routes();
        select_route(&routes, location).map_or_else(
            || Arc::clone(&self.default),
            |route| Arc::clone(&route.write),
        )
    }

    fn multipart_writer(&self, location: &Path) -> Result<Arc<dyn MultipartStore>> {
        let routes = self.routes();
        match select_route(&routes, location) {
            Some(route) => {
                route
                    .write_multipart
                    .clone()
                    .ok_or_else(|| object_store::Error::NotSupported {
                        source: "multipart upload is not supported for this storage route".into(),
                    })
            }
            None => {
                self.default_multipart
                    .clone()
                    .ok_or_else(|| object_store::Error::NotSupported {
                        source: "multipart upload is not supported for this object store".into(),
                    })
            }
        }
    }
}

impl fmt::Display for PrefixRoutingObjectStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "PrefixRoutingObjectStore({})", self.default)
    }
}

#[async_trait::async_trait]
#[warn(clippy::missing_trait_methods)]
impl ObjectStore for PrefixRoutingObjectStore {
    async fn put_opts(
        &self,
        location: &Path,
        payload: PutPayload,
        opts: PutOptions,
    ) -> Result<PutResult> {
        self.writer(location)
            .put_opts(location, payload, opts)
            .await
    }

    async fn put_multipart_opts(
        &self,
        location: &Path,
        opts: PutMultipartOptions,
    ) -> Result<Box<dyn MultipartUpload>> {
        self.writer(location)
            .put_multipart_opts(location, opts)
            .await
    }

    async fn get_opts(&self, location: &Path, options: GetOptions) -> Result<GetResult> {
        self.reader(Some(location))
            .get_opts(location, options)
            .await
    }

    async fn get_ranges(&self, location: &Path, ranges: &[Range<u64>]) -> Result<Vec<Bytes>> {
        self.reader(Some(location))
            .get_ranges(location, ranges)
            .await
    }

    fn delete_stream(
        &self,
        locations: BoxStream<'static, Result<Path>>,
    ) -> BoxStream<'static, Result<Path>> {
        let routes = self.routes();
        if routes.is_empty() {
            return self.default.delete_stream(locations);
        }
        // The locations are deleted in groups, each with the batched deletion
        // of the store for writing the locations.
        let default = Arc::clone(&self.default);
        locations
            .chunks(DELETE_GROUP_SIZE)
            .flat_map(move |locations| {
                let mut errors = Vec::new();
                let mut groups: Vec<(Arc<dyn ObjectStore>, Vec<Path>)> = Vec::new();
                for location in locations {
                    let location = match location {
                        Ok(location) => location,
                        Err(e) => {
                            errors.push(Err(e));
                            continue;
                        }
                    };
                    let store =
                        select_route(&routes, &location).map_or(&default, |route| &route.write);
                    match groups.iter_mut().find(|(x, _)| Arc::ptr_eq(x, store)) {
                        Some((_, group)) => group.push(location),
                        None => groups.push((Arc::clone(store), vec![location])),
                    }
                }
                let deleted = groups.into_iter().map(|(store, group)| {
                    store.delete_stream(futures::stream::iter(group.into_iter().map(Ok)).boxed())
                });
                futures::stream::iter(errors).chain(futures::stream::iter(deleted).flatten())
            })
            .boxed()
    }

    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, Result<ObjectMeta>> {
        self.reader(prefix).list(prefix)
    }

    fn list_with_offset(
        &self,
        prefix: Option<&Path>,
        offset: &Path,
    ) -> BoxStream<'static, Result<ObjectMeta>> {
        self.reader(prefix).list_with_offset(prefix, offset)
    }

    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> Result<ListResult> {
        self.reader(prefix).list_with_delimiter(prefix).await
    }

    async fn copy_opts(&self, from: &Path, to: &Path, options: CopyOptions) -> Result<()> {
        self.writer(to).copy_opts(from, to, options).await
    }

    async fn rename_opts(&self, from: &Path, to: &Path, options: RenameOptions) -> Result<()> {
        self.writer(to).rename_opts(from, to, options).await
    }
}

#[async_trait::async_trait]
#[warn(clippy::missing_trait_methods)]
impl MultipartStore for PrefixRoutingObjectStore {
    async fn create_multipart(&self, path: &Path) -> Result<MultipartId> {
        self.multipart_writer(path)?.create_multipart(path).await
    }

    async fn create_multipart_opts(
        &self,
        path: &Path,
        opts: PutMultipartOptions,
    ) -> Result<MultipartId> {
        self.multipart_writer(path)?
            .create_multipart_opts(path, opts)
            .await
    }

    async fn put_part(
        &self,
        path: &Path,
        id: &MultipartId,
        part_idx: usize,
        data: PutPayload,
    ) -> Result<PartId> {
        self.multipart_writer(path)?
            .put_part(path, id, part_idx, data)
            .await
    }

    async fn complete_multipart(
        &self,
        path: &Path,
        id: &MultipartId,
        parts: Vec<PartId>,
    ) -> Result<PutResult> {
        self.multipart_writer(path)?
            .complete_multipart(path, id, parts)
            .await
    }

    async fn abort_multipart(&self, path: &Path, id: &MultipartId) -> Result<()> {
        self.multipart_writer(path)?.abort_multipart(path, id).await
    }
}

type NotIssuedKey = (String, (String, String), String);

/// The object stores of a session that access table locations with the storage
/// credentials issued by catalogs.
///
/// The object stores are registered in the object store registry of the session,
/// so the credentials are not visible to other sessions.
pub struct VendedObjectStores {
    factory: Arc<StoreFactory>,
    /// The object stores registered in the object store registry of the session,
    /// by canonical URL scheme and authority.
    stores: Mutex<HashMap<(String, String), Arc<PrefixRoutingObjectStore>>>,
    /// The owners for which a refusal to issue credentials is reported.
    reported_refused: Mutex<HashSet<String>>,
    /// The time until which no credentials are requested for a storage location
    /// and an owner, since they were not issued when they were last requested.
    not_issued: Mutex<HashMap<NotIssuedKey, tokio::time::Instant>>,
    /// The owners for which the catalog issued a credential for another storage than
    /// the storage of the object stores of the owner, which are replaced when the
    /// table is next used.
    storage_changed: Arc<Mutex<HashSet<String>>>,
    /// What the workers of the session need to access the storage locations in the
    /// same way as the session.
    session: Mutex<SessionRoutes>,
    /// Lock-free mirror of `session.version` so hot paths avoid locking `session`
    /// when no routes exist or no newer version is available.
    routes_version: AtomicU64,
    /// A random value that the workers of the session get with the routes.
    token: Arc<[u8]>,
}

impl SessionExtension for VendedObjectStores {
    fn name() -> &'static str {
        "vended object stores"
    }
}

impl VendedObjectStores {
    /// Creates the object stores of a session, or of a worker of a session.
    pub fn new(runtime: RuntimeHandle) -> Self {
        // The region of a bucket is discovered once for all tables in the bucket.
        let regions = Arc::new(BucketRegions::default());
        Self::with_store_factory(StoreFactory::Default { runtime, regions })
    }

    pub fn with_factory(factory: VendedStoreFactory) -> Self {
        Self::with_store_factory(StoreFactory::Custom(factory))
    }

    pub fn with_multipart_factory(factory: VendedMultipartStoreFactory) -> Self {
        Self::with_store_factory(StoreFactory::CustomMultipart(factory))
    }

    /// Creates an empty [`VendedObjectStores`] reusing this instance's store factory
    /// without sharing routes, session token, or object store registry bindings.
    pub fn new_with_same_factory(&self) -> Self {
        Self {
            factory: Arc::clone(&self.factory),
            stores: Mutex::new(HashMap::new()),
            reported_refused: Mutex::new(HashSet::new()),
            not_issued: Mutex::new(HashMap::new()),
            storage_changed: Arc::default(),
            session: Mutex::new(SessionRoutes::default()),
            routes_version: AtomicU64::new(0),
            token: Arc::from(rand::random::<[u8; 32]>()),
        }
    }

    fn with_store_factory(factory: StoreFactory) -> Self {
        Self {
            factory: Arc::new(factory),
            stores: Mutex::new(HashMap::new()),
            reported_refused: Mutex::new(HashSet::new()),
            not_issued: Mutex::new(HashMap::new()),
            storage_changed: Arc::default(),
            session: Mutex::new(SessionRoutes::default()),
            routes_version: AtomicU64::new(0),
            token: Arc::from(rand::random::<[u8; 32]>()),
        }
    }

    /// Reports once for the owner that the catalog refuses to issue storage credentials.
    /// Returns whether this is the first report for the owner.
    pub fn report_refused(&self, owner: &str, table: &str, message: &str) -> bool {
        let first = self
            .reported_refused
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert(owner.to_string());
        if first {
            warn!(
                "the catalog does not issue storage credentials for table {table}, \
                 so the table is accessed with the storage credentials of the environment: \
                 {message}"
            );
        }
        first
    }

    fn key(location: &Url) -> (String, String) {
        (
            canonical_scheme(location.scheme()).to_string(),
            location.authority().to_string(),
        )
    }

    fn prefix(location: &Url) -> DataFusionResult<Path> {
        Path::from_url_path(location.path())
            .map_err(|e| plan_datafusion_err!("invalid storage location {location}: {e}"))
    }

    /// Returns what identifies the canonical `(scheme, authority, path)` of a storage
    /// location among the object stores of the session.
    fn canonical_place(location: &Url) -> CanonicalPlace {
        let (scheme, authority) = Self::key(location);
        let path = Self::prefix(location)
            .map(|prefix| prefix.to_string())
            .unwrap_or_else(|_| location.path().to_string());
        (scheme, authority, path)
    }

    fn not_issued_key(location: &Url, owner: &str) -> NotIssuedKey {
        let (scheme, authority, path) = Self::canonical_place(location);
        (owner.to_string(), (scheme, authority), path)
    }

    /// Whether the storage location is accessed with the credentials issued for the owner.
    pub fn contains(&self, location: &Url, owner: &str) -> bool {
        let Ok(prefix) = Self::prefix(location) else {
            return false;
        };
        let changed = self
            .storage_changed
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        if changed.contains(owner) {
            return false;
        }
        drop(changed);
        self.stores
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(&Self::key(location))
            .is_some_and(|store| store.has_route(&prefix, owner))
    }

    /// Remembers for the given time that no credentials are issued for the storage
    /// location and the owner.
    pub fn set_not_issued(&self, location: &Url, owner: &str, duration: Duration) {
        let now = tokio::time::Instant::now();
        let mut not_issued = self.not_issued.lock().unwrap_or_else(|e| e.into_inner());
        not_issued.retain(|_, until| *until > now);
        not_issued.insert(Self::not_issued_key(location, owner), now + duration);
    }

    /// Whether it is remembered that no credentials are issued for the storage
    /// location and the owner.
    ///
    /// It is forgotten once an access to the storage location with the credentials of
    /// the environment fails in a way that missing access can cause, so that the catalog
    /// is asked again when the table is next used.
    pub fn is_not_issued(&self, location: &Url, owner: &str) -> bool {
        let remembered = self
            .not_issued
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(&Self::not_issued_key(location, owner))
            .is_some_and(|until| *until > tokio::time::Instant::now());
        if !remembered {
            return false;
        }
        let Ok(prefix) = Self::prefix(location) else {
            return true;
        };
        !self
            .stores
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(&Self::key(location))
            .is_some_and(|store| store.not_issued_failed(&prefix, owner))
    }

    /// Stops accessing storage locations with the credentials issued for the owner,
    /// and forgets what is remembered about the owner.
    pub fn remove(&self, owner: &str) {
        let stores = self.stores.lock().unwrap_or_else(|e| e.into_inner());
        for store in stores.values() {
            store.remove_routes(owner);
        }
        drop(stores);
        self.record_owner_routes(owner, Vec::new());
        self.not_issued
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .retain(|(x, _, _), _| x != owner);
        self.reported_refused
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(owner);
        let mut changed = self
            .storage_changed
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        changed.remove(owner);
    }

    /// Accesses the storage location with the credentials issued for the owner
    /// in this session from now on, instead of the locations registered for the owner
    /// before. The credentials for reading are given, and the credentials for writing
    /// are fetched when the location is first written.
    pub fn install(
        &self,
        registry: &dyn ObjectStoreRegistry,
        location: &Url,
        owner: &str,
        initial: TableStorageCredentials,
        fetch: StorageCredentialFetch,
    ) -> DataFusionResult<()> {
        self.install_entries(
            registry,
            owner,
            vec![(location.clone(), initial, fetch)],
            false,
        )
    }

    /// Accesses all given storage locations with the credentials issued for `owner`.
    ///
    /// When `owner` already has active vended routes for the exact same canonical
    /// prefixes and compatible storage kinds, cached credentials are updated in place
    /// without rebuilding object stores or incrementing [`Self::routes_version`].
    /// Otherwise all prior routes for `owner` are replaced atomically in a single
    /// version bump.
    pub fn install_all(
        &self,
        registry: &dyn ObjectStoreRegistry,
        owner: &str,
        entries: Vec<(Url, TableStorageCredentials, StorageCredentialFetch)>,
    ) -> DataFusionResult<()> {
        self.install_entries(registry, owner, entries, true)
    }

    fn install_entries(
        &self,
        registry: &dyn ObjectStoreRegistry,
        owner: &str,
        entries: Vec<(Url, TableStorageCredentials, StorageCredentialFetch)>,
        reuse_if_compatible: bool,
    ) -> DataFusionResult<()> {
        if entries.is_empty() {
            return Ok(());
        }
        // Validate every URL and deduplicate identical canonical places (last wins)
        // before mutating any state.
        let mut prepared = Vec::with_capacity(entries.len());
        let mut place_indices: HashMap<CanonicalPlace, usize> = HashMap::new();
        for (location, initial, fetch) in entries {
            let prefix = Self::prefix(&location)?;
            let place = Self::canonical_place(&location);
            if let Some(&idx) = place_indices.get(&place) {
                if let Some(slot) = prepared.get_mut(idx) {
                    *slot = (location, prefix, place, initial, fetch);
                }
            } else {
                place_indices.insert(place.clone(), prepared.len());
                prepared.push((location, prefix, place, initial, fetch));
            }
        }

        if reuse_if_compatible {
            let storage_changed = self
                .storage_changed
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .contains(owner);
            if !storage_changed {
                let session = self.session();
                let existing_count = session
                    .routes
                    .keys()
                    .filter(|(route_owner, _)| route_owner == owner)
                    .count();
                let compatible = existing_count == prepared.len()
                    && prepared.iter().all(|(_, _, place, initial, _)| {
                        session
                            .routes
                            .get(&(owner.to_string(), place.clone()))
                            .is_some_and(|route| {
                                route.not_issued.is_none()
                                    && route.credentials.is_some()
                                    && route
                                        .kind
                                        .as_ref()
                                        .is_some_and(|k| k.is_for_storage_of(&initial.credential))
                            })
                    });
                if compatible {
                    for (_, _, place, initial, _) in prepared {
                        if let Some(credentials) = session
                            .routes
                            .get(&(owner.to_string(), place))
                            .and_then(|route| route.credentials.as_ref())
                        {
                            credentials.update_initial(initial);
                        }
                    }
                    return Ok(());
                }
            }
        }

        // Build all stores and resolve all routing stores before mutating existing routes
        // so that an error leaves prior routes untouched.
        struct PreparedRoute {
            location: Url,
            prefix: Path,
            kind: StorageCredential,
            credentials: Arc<SessionCredentials>,
            read: Arc<dyn ObjectStore>,
            write: Arc<dyn ObjectStore>,
            write_multipart: Option<Arc<dyn MultipartStore>>,
            routing_store: Arc<PrefixRoutingObjectStore>,
        }

        let mut built = Vec::with_capacity(prepared.len());
        for (location, prefix, _place, initial, fetch) in prepared {
            let kind = initial.credential.clone();
            // An object store keeps sending its requests to the storage that it is created
            // for, so a credential for another storage (e.g. after the endpoint of the
            // storage changed in the catalog) is not given to it.
            let fetch: StorageCredentialFetch = {
                let (kind, owner) = (kind.clone(), owner.to_string());
                let changed = Arc::clone(&self.storage_changed);
                Arc::new(move |access| {
                    let fetched = fetch(access);
                    let (kind, owner, changed) =
                        (kind.clone(), owner.clone(), Arc::clone(&changed));
                    Box::pin(async move {
                        let credentials = fetched.await?;
                        if credentials.credential.is_for_storage_of(&kind) {
                            return Ok(credentials);
                        }
                        let mut changed = changed.lock().unwrap_or_else(|e| e.into_inner());
                        changed.insert(owner);
                        Err(
                            "the catalog issued a storage credential for another storage than \
                             before, which is used when the table is next used"
                                .to_string(),
                        )
                    })
                })
            };
            // A credential that the catalog issued for writing is also the first credential
            // for writing, so that the catalog is not asked again before it expires.
            let initial_write =
                (initial.access == StorageAccess::ReadWrite).then(|| initial.clone());
            // The object stores and the workers of the session share this single driver-side
            // credential cache, which asks the catalog.
            let credentials = Arc::new(SessionCredentials {
                read: VendedCredentialProvider::try_new(
                    StorageAccess::Read,
                    Some(initial.clone()),
                    Arc::clone(&fetch),
                )?,
                write: VendedCredentialProvider::try_new(
                    StorageAccess::ReadWrite,
                    initial_write.clone(),
                    fetch,
                )?,
            });
            let (read, write, write_multipart) = match self.factory.as_ref() {
                StoreFactory::Default { runtime, regions } => {
                    // Production cloud stores are constructed lazily and adapt credentials
                    // directly from `SessionCredentials` without a second refresh layer.
                    let (read, _) = create_vended_store(
                        runtime,
                        regions,
                        &location,
                        &kind,
                        credentials.provider(StorageAccess::Read),
                        None,
                    )?;
                    let (write, write_multipart) = create_vended_store(
                        runtime,
                        regions,
                        &location,
                        &kind,
                        credentials.provider(StorageAccess::ReadWrite),
                        None,
                    )?;
                    (read, write, write_multipart)
                }
                StoreFactory::Custom(factory) => {
                    let fetch: StorageCredentialFetch = {
                        let credentials = Arc::clone(&credentials);
                        Arc::new(move |access| {
                            let credentials = Arc::clone(&credentials);
                            Box::pin(async move { credentials.get(access).await })
                        })
                    };
                    let read = factory(VendedStoreRequest {
                        location: &location,
                        access: StorageAccess::Read,
                        kind: &kind,
                        initial: Some(initial),
                        fetch: Arc::clone(&fetch),
                    })?;
                    // The object store for writing is created when the location is first written.
                    let write: Arc<dyn ObjectStore> = {
                        let factory = Arc::clone(factory);
                        let location = location.clone();
                        let kind = kind.clone();
                        Arc::new(LazyObjectStore::new(move || {
                            let store = factory(VendedStoreRequest {
                                location: &location,
                                access: StorageAccess::ReadWrite,
                                kind: &kind,
                                initial: initial_write.clone(),
                                fetch: Arc::clone(&fetch),
                            });
                            async move { store }
                        }))
                    };
                    (read, write, None)
                }
                StoreFactory::CustomMultipart(factory) => {
                    let fetch: StorageCredentialFetch = {
                        let credentials = Arc::clone(&credentials);
                        Arc::new(move |access| {
                            let credentials = Arc::clone(&credentials);
                            Box::pin(async move { credentials.get(access).await })
                        })
                    };
                    let (read, _) = factory(VendedStoreRequest {
                        location: &location,
                        access: StorageAccess::Read,
                        kind: &kind,
                        initial: Some(initial),
                        fetch: Arc::clone(&fetch),
                    })?;
                    let write_lazy = {
                        let factory = Arc::clone(factory);
                        let location = location.clone();
                        let kind = kind.clone();
                        Arc::new(LazyStorePair::new(move || {
                            let pair = factory(VendedStoreRequest {
                                location: &location,
                                access: StorageAccess::ReadWrite,
                                kind: &kind,
                                initial: initial_write.clone(),
                                fetch: Arc::clone(&fetch),
                            });
                            async move { pair }
                        }))
                    };
                    (
                        read,
                        Arc::clone(&write_lazy) as Arc<dyn ObjectStore>,
                        Some(write_lazy as Arc<dyn MultipartStore>),
                    )
                }
            };
            let needs_multipart = write_multipart.is_some();
            let routing_store =
                self.get_or_create_routing_store(registry, &location, needs_multipart)?;
            built.push(PreparedRoute {
                location,
                prefix,
                kind,
                credentials,
                read,
                write,
                write_multipart,
                routing_store,
            });
        }

        self.storage_changed
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(owner);

        let mut session_routes = Vec::with_capacity(built.len());
        {
            let stores = self.stores.lock().unwrap_or_else(|e| e.into_inner());
            for store in stores.values() {
                store.remove_routes(owner);
            }
            for item in built {
                item.routing_store.set_route_with_multipart(
                    item.prefix,
                    owner,
                    item.read,
                    item.write,
                    item.write_multipart,
                );
                session_routes.push(SessionRoute {
                    location: item.location,
                    version: 0,
                    not_issued: None,
                    kind: Some(item.kind),
                    credentials: Some(item.credentials),
                });
            }
        }
        self.record_owner_routes(owner, session_routes);
        Ok(())
    }

    /// Keeps accessing the storage location with the object store of the environment
    /// after the catalog refused or failed to issue credentials for the owner, and adds
    /// the reason to the errors of the storage that missing access can cause, so that
    /// the reason of the catalog is not lost when the environment has no access either.
    pub fn install_not_issued(
        &self,
        registry: &dyn ObjectStoreRegistry,
        location: &Url,
        owner: &str,
        reason: &str,
    ) -> DataFusionResult<()> {
        let prefix = Self::prefix(location)?;
        let routing_store = self.get_or_create_routing_store(registry, location, false)?;
        {
            let stores = self.stores.lock().unwrap_or_else(|e| e.into_inner());
            for store in stores.values() {
                store.remove_routes(owner);
            }
            routing_store.set_not_issued_route(prefix, owner, reason);
        }
        self.record_owner_routes(
            owner,
            vec![SessionRoute {
                location: location.clone(),
                version: 0,
                not_issued: Some(reason.to_string()),
                kind: None,
                credentials: None,
            }],
        );
        Ok(())
    }

    fn session(&self) -> MutexGuard<'_, SessionRoutes> {
        self.session.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// Replaces all routes of `owner` for the workers of the session in a single
    /// version bump, without evicting other owners that share the same canonical
    /// storage location.
    fn record_owner_routes(&self, owner: &str, routes: Vec<SessionRoute>) {
        let mut session = self.session();
        let mut removed_any = false;
        session.routes.retain(|(route_owner, _), _| {
            if route_owner == owner {
                removed_any = true;
                false
            } else {
                true
            }
        });
        let version = session.version + 1;
        let changed = if routes.is_empty() {
            removed_any
        } else {
            for route in routes {
                let key = (owner.to_string(), Self::canonical_place(&route.location));
                session
                    .routes
                    .insert(key, SessionRoute { version, ..route });
            }
            true
        };
        if changed {
            session.version = version;
            session.snapshot = None;
            self.routes_version.store(version, Ordering::Release);
        }
    }

    /// Returns the monotonically increasing version of the storage routes in this
    /// session (`0` when no routes have ever been recorded), without acquiring a lock.
    pub fn routes_version(&self) -> u64 {
        self.routes_version.load(Ordering::Acquire)
    }

    /// Returns what the workers of the session need to access the storage locations
    /// in the same way as the session, or nothing if the session never accessed a
    /// storage location in a way that differs from the environment.
    pub fn routes(&self) -> Option<Arc<StorageRoutes>> {
        if self.routes_version.load(Ordering::Acquire) == 0 {
            return None;
        }
        let mut session = self.session();
        if session.version == 0 {
            return None;
        }
        if session.snapshot.is_none() {
            let mut routes = session
                .routes
                .iter()
                .map(|((owner, _), route)| StorageRoute {
                    location: route.location.to_string(),
                    owner: owner.clone(),
                    version: route.version,
                    not_issued: route.not_issued.clone(),
                })
                .collect::<Vec<_>>();
            // Deterministic order: by version added, then owner name, then location.
            routes.sort_by(|a, b| {
                a.version
                    .cmp(&b.version)
                    .then_with(|| a.owner.cmp(&b.owner))
                    .then_with(|| a.location.cmp(&b.location))
            });
            session.snapshot = Some(Arc::new(StorageRoutes {
                version: session.version,
                token: self.token.to_vec(),
                routes,
            }));
        }
        session.snapshot.clone()
    }

    /// Returns the current storage routes only when they are newer than `known_version`.
    /// Uses a lock-free version check on the common unchanged path.
    pub fn routes_if_newer(&self, known_version: u64) -> Option<Arc<StorageRoutes>> {
        let current = self.routes_version();
        if current == 0 || current <= known_version {
            return None;
        }
        self.routes()
    }

    /// Returns the storage credentials issued for the owner in the session, for a
    /// worker of the session that accesses the storage location of the owner.
    ///
    /// A worker gets the credentials for reading or for writing every location that
    /// the session accesses with such credentials, like the object stores of the session,
    /// which fetch the credentials for writing when a location is first written. The
    /// session does not know which tables its statements write: a statement resolves its
    /// tables for reading, and the plan that writes a table is created later. The catalog
    /// decides whether it issues credentials for writing to the user of the session.
    pub async fn credentials(
        &self,
        request: &StorageCredentialsRequest,
    ) -> std::result::Result<TableStorageCredentials, StorageCredentialsError> {
        if !same_token(&request.token, &self.token) {
            return Err(StorageCredentialsError::Denied);
        }
        let parsed = Url::parse(&request.location).ok();
        let credentials = {
            let session = self.session();
            let exact = parsed.as_ref().and_then(|url| {
                session
                    .routes
                    .get(&(request.owner.clone(), Self::canonical_place(url)))
                    .and_then(|route| route.credentials.clone())
            });
            exact.or_else(|| {
                let req_url = parsed.as_ref()?;
                let req_key = Self::key(req_url);
                let req_path = Self::prefix(req_url).ok()?;
                session
                    .routes
                    .iter()
                    .filter(|((owner, _), route)| {
                        owner == &request.owner && route.credentials.is_some()
                    })
                    .filter_map(|(_, route)| {
                        if Self::key(&route.location) != req_key {
                            return None;
                        }
                        let route_prefix = Self::prefix(&route.location).ok()?;
                        if !req_path.prefix_matches(&route_prefix) {
                            return None;
                        }
                        let len = route_prefix.parts().count();
                        route
                            .credentials
                            .clone()
                            .map(|creds| (len, route.version, creds))
                    })
                    .max_by_key(|(len, version, _)| (*len, *version))
                    .map(|(_, _, creds)| creds)
            })
        }
        .ok_or_else(|| {
            StorageCredentialsError::Unavailable(format!(
                "the session has no storage credentials for {}",
                request.location
            ))
        })?;
        credentials
            .get(request.access)
            .await
            .map_err(StorageCredentialsError::Unavailable)
    }

    /// Accesses the storage locations in the same way as the session of the worker
    /// from now on, with the storage credentials that are fetched from the session
    /// when a location is first read or written, and before they expire.
    ///
    /// The worker follows the session whose routes it gets first. The routes with
    /// the token of another session are rejected, so that they cannot stop the worker
    /// from following its session, and nothing changes if the worker has the routes of
    /// this or a later version. Rejected routes change nothing.
    pub fn apply_routes(
        &self,
        registry: &dyn ObjectStoreRegistry,
        routes: &StorageRoutes,
        fetch: &SessionStorageCredentialFetch,
    ) -> DataFusionResult<()> {
        // The lock is held, so that the routes of one version are applied at a time.
        let mut session = self.session();
        let token = match &session.token {
            Some(token) if !same_token(token, &routes.token) => {
                return Err(plan_datafusion_err!(
                    "the storage routes are not from the session of the worker"
                ));
            }
            Some(_) if routes.version <= session.version => return Ok(()),
            Some(token) => Arc::clone(token),
            None => Arc::from(routes.token.as_slice()),
        };
        let prepared = routes
            .routes
            .iter()
            .map(|route| {
                let location = Url::parse(&route.location).map_err(|e| {
                    plan_datafusion_err!("invalid storage location {}: {e}", route.location)
                })?;
                let prefix = Self::prefix(&location)?;
                let place = Self::canonical_place(&location);
                Ok((route, location, prefix, place))
            })
            .collect::<DataFusionResult<Vec<_>>>()?;
        let removed = session
            .routes
            .extract_if(|(owner, place), route| {
                !prepared
                    .iter()
                    .any(|(x, _, _, x_place)| &x.owner == owner && x_place == place && route.is(x))
            })
            .map(|((owner, _), route)| (owner, route.location))
            .collect::<Vec<_>>();
        if !removed.is_empty() {
            let stores = self.stores.lock().unwrap_or_else(|e| e.into_inner());
            for (owner, location) in &removed {
                if let (Some(store), Ok(prefix)) =
                    (stores.get(&Self::key(location)), Self::prefix(location))
                {
                    store.remove_route(&prefix, owner);
                }
            }
        }
        let factory_supports_multipart = self.factory.supports_multipart();
        for (route, location, prefix, place) in prepared {
            let key = (route.owner.clone(), place);
            if session.routes.contains_key(&key) {
                continue;
            }
            let needs_multipart = route.not_issued.is_none() && factory_supports_multipart;
            let store = self.get_or_create_routing_store(registry, &location, needs_multipart)?;
            match &route.not_issued {
                Some(reason) => store.set_not_issued_route(prefix, &route.owner, reason),
                None => {
                    let fetch: StorageCredentialFetch = {
                        let fetch = Arc::clone(fetch);
                        let request = StorageCredentialsRequest {
                            token: Arc::clone(&token),
                            owner: route.owner.clone(),
                            location: route.location.clone(),
                            access: StorageAccess::Read,
                        };
                        Arc::new(move |access| {
                            fetch(StorageCredentialsRequest {
                                access,
                                ..request.clone()
                            })
                        })
                    };
                    // Single worker-side credential cache: one request at a time with
                    // timeout, background refresh, and failure backoff.
                    let credentials = Arc::new(SessionCredentials {
                        read: VendedCredentialProvider::try_new(
                            StorageAccess::Read,
                            None,
                            Arc::clone(&fetch),
                        )?,
                        write: VendedCredentialProvider::try_new(
                            StorageAccess::ReadWrite,
                            None,
                            fetch,
                        )?,
                    });
                    // An object store is created when the location is first read or
                    // written, for the storage that the first credential is for.
                    let make_lazy = |access: StorageAccess| {
                        let factory = Arc::clone(&self.factory);
                        let location = location.clone();
                        let credentials = Arc::clone(&credentials);
                        Arc::new(LazyStorePair::new(move || {
                            let factory = Arc::clone(&factory);
                            let location = location.clone();
                            let credentials = Arc::clone(&credentials);
                            async move {
                                let initial = credentials
                                    .get_for_store(access)
                                    .await
                                    .map_err(credential_error)?;
                                let kind = initial.credential.clone();
                                match factory.as_ref() {
                                    StoreFactory::Default { runtime, regions } => {
                                        // Adapt directly from the worker's single cache without
                                        // adding another refresh wrapper layer.
                                        create_vended_store(
                                            runtime,
                                            regions,
                                            &location,
                                            &kind,
                                            credentials.provider(access),
                                            Some(kind.clone()),
                                        )
                                    }
                                    StoreFactory::Custom(custom) => {
                                        let fetch = worker_checked_fetch(
                                            Arc::clone(&credentials),
                                            kind.clone(),
                                        );
                                        let store = custom(VendedStoreRequest {
                                            location: &location,
                                            access,
                                            kind: &kind,
                                            initial: Some(initial),
                                            fetch,
                                        })?;
                                        Ok((store, None))
                                    }
                                    StoreFactory::CustomMultipart(custom) => {
                                        let fetch = worker_checked_fetch(
                                            Arc::clone(&credentials),
                                            kind.clone(),
                                        );
                                        custom(VendedStoreRequest {
                                            location: &location,
                                            access,
                                            kind: &kind,
                                            initial: Some(initial),
                                            fetch,
                                        })
                                    }
                                }
                            }
                        }))
                    };
                    let read_lazy = make_lazy(StorageAccess::Read);
                    let write_lazy = make_lazy(StorageAccess::ReadWrite);
                    let write_multipart = factory_supports_multipart
                        .then(|| Arc::clone(&write_lazy) as Arc<dyn MultipartStore>);
                    store.set_route_with_multipart(
                        prefix,
                        &route.owner,
                        read_lazy as Arc<dyn ObjectStore>,
                        write_lazy as Arc<dyn ObjectStore>,
                        write_multipart,
                    );
                }
            }
            session.routes.insert(
                key,
                SessionRoute {
                    location,
                    version: route.version,
                    not_issued: route.not_issued.clone(),
                    kind: None,
                    credentials: None,
                },
            );
        }
        session.version = routes.version;
        session.token = Some(token);
        self.routes_version.store(routes.version, Ordering::Release);
        Ok(())
    }

    /// Returns the object store that is registered for the storage location in the
    /// session, creating and registering one if needed while preserving the bucket's
    /// multipart upload support in [`crate::DynamicObjectStoreRegistry`].
    fn get_or_create_routing_store(
        &self,
        registry: &dyn ObjectStoreRegistry,
        location: &Url,
        needs_multipart: bool,
    ) -> DataFusionResult<Arc<PrefixRoutingObjectStore>> {
        let mut stores = self.stores.lock().unwrap_or_else(|e| e.into_inner());
        let key = Self::key(location);
        if let Some(store) = stores.get(&key) {
            if needs_multipart && !store.multipart_registered() {
                let multipart = Some(Arc::clone(store) as Arc<dyn MultipartStore>);
                register_store_preserving_multipart(
                    registry,
                    location,
                    Arc::clone(store) as Arc<dyn ObjectStore>,
                    multipart.clone(),
                );
                if let Some(canonical) = canonical_url(location) {
                    register_store_preserving_multipart(
                        registry,
                        &canonical,
                        Arc::clone(store) as Arc<dyn ObjectStore>,
                        multipart,
                    );
                }
                store.mark_multipart_registered();
            }
            return Ok(Arc::clone(store));
        }
        let canonical = canonical_url(location);
        let (default_store, default_multipart) = match get_store_with_multipart(registry, location)
        {
            Ok(pair) => pair,
            Err(err) => {
                if let Some(canonical) = &canonical {
                    get_store_with_multipart(registry, canonical)?
                } else {
                    return Err(err);
                }
            }
        };
        let store = Arc::new(PrefixRoutingObjectStore::with_multipart(
            default_store,
            default_multipart,
        ));
        let register_multipart = store.has_default_multipart() || needs_multipart;
        let multipart = register_multipart.then(|| Arc::clone(&store) as Arc<dyn MultipartStore>);
        register_store_preserving_multipart(
            registry,
            location,
            Arc::clone(&store) as Arc<dyn ObjectStore>,
            multipart.clone(),
        );
        if let Some(canonical) = canonical {
            register_store_preserving_multipart(
                registry,
                &canonical,
                Arc::clone(&store) as Arc<dyn ObjectStore>,
                multipart,
            );
        }
        if register_multipart {
            store.mark_multipart_registered();
        }
        stores.insert(key, Arc::clone(&store));
        Ok(store)
    }
}

/// Wraps worker-side credential fetching for custom factories so that a store created
/// for one storage endpoint never receives credentials issued for another storage.
fn worker_checked_fetch(
    credentials: Arc<SessionCredentials>,
    kind: StorageCredential,
) -> StorageCredentialFetch {
    Arc::new(move |access| {
        let credentials = Arc::clone(&credentials);
        let kind = kind.clone();
        Box::pin(async move {
            let fetched = credentials.get(access).await?;
            if fetched.credential.is_for_storage_of(&kind) {
                Ok(fetched)
            } else {
                Err("the storage credential is for another storage than before".to_string())
            }
        })
    })
}

#[cfg(test)]
#[expect(clippy::unwrap_used)]
mod tests {
    use futures::{TryFutureExt, TryStreamExt};
    use object_store::ObjectStoreExt;
    use object_store::memory::InMemory;
    use tokio::runtime::Handle;

    use super::*;
    use crate::DynamicObjectStoreRegistry;

    fn now_ms() -> i64 {
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_millis() as i64
    }

    fn s3_credentials(key: &str, expires_at_ms: Option<i64>) -> TableStorageCredentials {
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
    fn counting_fetch(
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

    async fn key_id(provider: &VendedCredentialProvider<AwsCredential>) -> String {
        provider.get_credential().await.unwrap().key_id.clone()
    }

    /// Lets the given time pass for the credentials fetched so far.
    /// The tests that call this run with the time paused.
    async fn age(by: Duration) {
        tokio::time::advance(by).await;
    }

    /// Waits until the provider no longer fetches a credential in the background.
    async fn wait_for_refresh(provider: &VendedCredentialProvider<AwsCredential>) {
        drop(provider.source.refresh.lock().await);
    }

    #[tokio::test(start_paused = true)]
    async fn credential_provider_fetches_missing_and_expiring_credentials() {
        // A credential that does not expire soon is kept.
        for expires_at_ms in [None, Some(now_ms() + 3_600_000)] {
            let (fetch, requests) = counting_fetch(None);
            let provider = VendedCredentialProvider::<AwsCredential>::try_new(
                StorageAccess::Read,
                Some(s3_credentials("initial", expires_at_ms)),
                fetch,
            )
            .unwrap();
            age(REFRESH_INTERVAL).await;
            assert_eq!(key_id(&provider).await, "initial");
            wait_for_refresh(&provider).await;
            assert!(requests.lock().unwrap().is_empty());
        }

        // A missing credential is fetched once for the access level of the provider.
        let (fetch, requests) = counting_fetch(Some(now_ms() + 3_600_000));
        let provider = VendedCredentialProvider::<AwsCredential>::try_new(
            StorageAccess::ReadWrite,
            None,
            fetch,
        )
        .unwrap();
        assert_eq!(key_id(&provider).await, "ReadWrite-1");
        assert_eq!(key_id(&provider).await, "ReadWrite-1");
        assert_eq!(*requests.lock().unwrap(), vec![StorageAccess::ReadWrite]);

        // An expired credential is replaced before it is used.
        let (fetch, requests) = counting_fetch(Some(now_ms() + 3_600_000));
        let provider = VendedCredentialProvider::<AwsCredential>::try_new(
            StorageAccess::Read,
            Some(s3_credentials("initial", Some(now_ms() - 1))),
            fetch,
        )
        .unwrap();
        assert_eq!(key_id(&provider).await, "Read-1");
        assert_eq!(key_id(&provider).await, "Read-1");
        assert_eq!(requests.lock().unwrap().len(), 1);

        // A credential that expires soon is replaced once it is not fetched just now,
        // and is used until it is replaced.
        let (fetch, requests) = counting_fetch(Some(now_ms() + 3_600_000));
        let provider = VendedCredentialProvider::<AwsCredential>::try_new(
            StorageAccess::Read,
            Some(s3_credentials("initial", Some(now_ms() + 60_000))),
            fetch,
        )
        .unwrap();
        assert_eq!(key_id(&provider).await, "initial");
        wait_for_refresh(&provider).await;
        assert!(requests.lock().unwrap().is_empty());
        age(REFRESH_INTERVAL).await;
        assert_eq!(key_id(&provider).await, "initial");
        wait_for_refresh(&provider).await;
        assert_eq!(key_id(&provider).await, "Read-1");
        assert_eq!(*requests.lock().unwrap(), vec![StorageAccess::Read]);

        // A credential without an expiration time is replaced after a while.
        let (fetch, requests) = counting_fetch(None);
        let provider = VendedCredentialProvider::<AwsCredential>::try_new(
            StorageAccess::Read,
            Some(s3_credentials("initial", None)),
            fetch,
        )
        .unwrap();
        age(DEFAULT_LIFETIME).await;
        assert_eq!(key_id(&provider).await, "initial");
        wait_for_refresh(&provider).await;
        assert_eq!(key_id(&provider).await, "Read-1");
        assert_eq!(requests.lock().unwrap().len(), 1);
    }

    #[tokio::test(start_paused = true)]
    async fn credential_provider_does_not_wait_for_a_stalled_catalog() {
        // The catalog accepts the request for a new credential but does not answer.
        let requests = Arc::new(Mutex::new(0));
        let fetch: StorageCredentialFetch = {
            let requests = Arc::clone(&requests);
            Arc::new(move |_| {
                *requests.lock().unwrap() += 1;
                Box::pin(futures::future::pending())
            })
        };
        let provider = VendedCredentialProvider::<AwsCredential>::try_new(
            StorageAccess::Read,
            Some(s3_credentials("initial", Some(now_ms() + 60_000))),
            fetch,
        )
        .unwrap();
        age(REFRESH_INTERVAL).await;
        // The valid credential is used while the new one is fetched once.
        for _ in 0..3 {
            let key = tokio::time::timeout(Duration::from_secs(5), key_id(&provider))
                .await
                .unwrap();
            assert_eq!(key, "initial");
            tokio::task::yield_now().await;
        }
        assert_eq!(*requests.lock().unwrap(), 1);
    }

    #[tokio::test(start_paused = true)]
    async fn credential_provider_fails_when_the_catalog_stalls_without_a_valid_credential() {
        // The catalog accepts the request for a new credential but does not answer,
        // and the current credential has expired.
        let requests = Arc::new(Mutex::new(0));
        let fetch: StorageCredentialFetch = {
            let requests = Arc::clone(&requests);
            Arc::new(move |_| {
                *requests.lock().unwrap() += 1;
                Box::pin(futures::future::pending())
            })
        };
        let provider = VendedCredentialProvider::<AwsCredential>::try_new(
            StorageAccess::Read,
            Some(s3_credentials("initial", Some(now_ms() - 1))),
            fetch,
        )
        .unwrap();
        // The request fails once the fetch times out, and the requests right after
        // the failure do not wait for the catalog again.
        for _ in 0..2 {
            let error = provider.get_credential().await.unwrap_err();
            assert!(error.to_string().contains("not issued within"), "{error}");
        }
        assert_eq!(*requests.lock().unwrap(), 1);
    }

    #[tokio::test(start_paused = true)]
    async fn credential_provider_fails_when_the_catalog_issues_an_expired_credential() {
        let (fetch, requests) = counting_fetch(Some(now_ms() - 1));
        let provider =
            VendedCredentialProvider::<AwsCredential>::try_new(StorageAccess::Read, None, fetch)
                .unwrap();
        // The requests right after the failure do not ask the catalog again.
        for _ in 0..3 {
            let error = provider.get_credential().await.unwrap_err();
            assert!(error.to_string().contains("expired"), "{error}");
        }
        assert_eq!(requests.lock().unwrap().len(), 1);
        age(FAILURE_BACKOFF).await;
        assert!(provider.get_credential().await.is_err());
        assert_eq!(requests.lock().unwrap().len(), 2);
    }

    #[tokio::test(start_paused = true)]
    async fn credential_provider_reports_fetch_errors_without_secrets() {
        // The current credential is used while it is valid, and the failed fetch
        // is not repeated right away.
        let requests = Arc::new(Mutex::new(0));
        let fetch: StorageCredentialFetch = {
            let requests = Arc::clone(&requests);
            Arc::new(move |_| {
                *requests.lock().unwrap() += 1;
                Box::pin(async { Err("the catalog refused the request".to_string()) })
            })
        };
        let provider = VendedCredentialProvider::<AwsCredential>::try_new(
            StorageAccess::Read,
            Some(s3_credentials("initial", Some(now_ms() + 60_000))),
            fetch.clone(),
        )
        .unwrap();
        age(REFRESH_INTERVAL).await;
        assert_eq!(key_id(&provider).await, "initial");
        wait_for_refresh(&provider).await;
        assert_eq!(key_id(&provider).await, "initial");
        wait_for_refresh(&provider).await;
        assert_eq!(*requests.lock().unwrap(), 1);

        // Without a valid credential, the requests fail with the error of the catalog,
        // and the requests right after a failure do not ask the catalog again.
        *requests.lock().unwrap() = 0;
        let provider = VendedCredentialProvider::<AwsCredential>::try_new(
            StorageAccess::Read,
            Some(s3_credentials("initial", Some(now_ms() - 1))),
            fetch,
        )
        .unwrap();
        for _ in 0..2 {
            let error = provider.get_credential().await.unwrap_err();
            let message = format!("{error} {error:?} {provider:?}");
            assert!(
                message.contains("the catalog refused the request"),
                "{message}"
            );
            for secret in ["initial", "secret-value", "token-value"] {
                assert!(!message.contains(secret), "{message}");
            }
        }
        assert_eq!(*requests.lock().unwrap(), 1);
        age(FAILURE_BACKOFF).await;
        assert!(provider.get_credential().await.is_err());
        assert_eq!(*requests.lock().unwrap(), 2);

        // A credential for another storage is not used.
        let (fetch, _) = counting_fetch(None);
        let provider =
            VendedCredentialProvider::<GcpCredential>::try_new(StorageAccess::Read, None, fetch)
                .unwrap();
        let error = provider.get_credential().await.unwrap_err();
        let message = format!("{error} {error:?}");
        assert!(
            !message.contains("secret-value") && !message.contains("Read-1"),
            "{message}"
        );
    }

    #[test]
    fn storage_credentials_are_converted_and_redacted() {
        let sas = StorageCredential::AzureSas {
            token: "?sv=2024-01-01&sig=a%2Bb%3D&se=2030".to_string(),
        };
        assert_eq!(
            format!("{sas:?}"),
            "StorageCredential::AzureSas(<redacted>)"
        );
        let pairs = match AzureCredential::try_from_credential(sas) {
            Some(AzureCredential::SASToken(pairs)) => pairs,
            _ => vec![],
        };
        assert_eq!(
            pairs,
            vec![
                ("sv".to_string(), "2024-01-01".to_string()),
                ("sig".to_string(), "a+b=".to_string()),
                ("se".to_string(), "2030".to_string()),
            ]
        );
        let credentials = s3_credentials("key-value", None);
        let debug = format!("{credentials:?}");
        for secret in ["key-value", "secret-value", "token-value"] {
            assert!(!debug.contains(secret), "{debug}");
        }
        assert!(AwsCredential::try_from_credential(credentials.credential).is_some());
        let gcs = StorageCredential::GcsOauth {
            token: "token".to_string(),
        };
        assert!(AwsCredential::try_from_credential(gcs.clone()).is_none());
        assert_eq!(
            GcpCredential::try_from_credential(gcs).unwrap().bearer,
            "token"
        );
    }

    async fn paths(store: &dyn ObjectStore, prefix: Option<&str>) -> Vec<String> {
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

    #[test]
    fn not_issued_errors_keep_the_kind_and_are_the_innermost_error() {
        let reason: Arc<str> = Arc::from("the catalog refused: no access");
        let source = std::io::Error::other(std::io::Error::other("invalid token"));
        let failed = AtomicBool::new(false);
        let error = NotIssuedObjectStore::explain(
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
            message.contains("invalid token")
                && message.ends_with("(the catalog refused: no access)"),
            "{message}"
        );

        assert!(failed.swap(false, Ordering::Relaxed));
        let error = NotIssuedObjectStore::explain(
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
        assert_eq!(
            store.get(&path).await.unwrap().bytes().await.unwrap(),
            "read"
        );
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
        assert_eq!(
            store.get(&path).await.unwrap().bytes().await.unwrap(),
            "read"
        );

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
                    inner
                        .delete_stream(futures::stream::iter(locations.into_iter().map(Ok)).boxed())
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
        let locations =
            |names: &[&str]| names.iter().map(|x| Ok(Path::from(*x))).collect::<Vec<_>>();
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

    /// Returns the object stores of a session that keep the data of each access level
    /// in memory, and the requests for object stores.
    #[expect(clippy::type_complexity)]
    fn memory_stores() -> (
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

    fn registry() -> DynamicObjectStoreRegistry {
        let handle = Handle::current();
        DynamicObjectStoreRegistry::new(RuntimeHandle::new(handle.clone(), handle))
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
        assert_eq!(
            store.get(&path).await.unwrap().bytes().await.unwrap(),
            "commit"
        );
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
        stores.set_not_issued(&tab, "t", Duration::from_secs(60));
        stores.set_not_issued(&tab, "u", Duration::from_secs(60));
        assert!(stores.is_not_issued(&tab, "t"));
        assert!(!stores.is_not_issued(&table, "t"));
        stores.remove("t");
        assert!(!stores.contains(&table, "t"));
        assert!(!stores.is_not_issued(&tab, "t"));
        assert!(stores.is_not_issued(&tab, "u"));
        store
            .put(&Path::from("b/table/y"), "y".into())
            .await
            .unwrap();
        assert_eq!(
            paths(default.as_ref(), None).await,
            vec!["b/table/x", "b/table/y"]
        );

        // What is remembered expires.
        stores.set_not_issued(&tab, "u", Duration::ZERO);
        assert!(!stores.is_not_issued(&tab, "u"));
    }

    /// The object stores of a table are for the storage that the catalog names for the
    /// table, and are not given a credential for another storage.
    #[tokio::test]
    async fn vended_object_stores_keep_the_storage_of_the_credential() {
        use sail_common_datafusion::catalog::S3Endpoint;

        let credentials = |endpoint: Option<&str>| {
            let mut credentials = s3_credentials("key-value", None);
            if let StorageCredential::S3 { endpoint: x, .. } = &mut credentials.credential {
                *x = endpoint.map(|url| S3Endpoint {
                    url: url.to_string(),
                    region: None,
                    path_style_access: None,
                });
            }
            credentials
        };
        // The endpoints of the object stores that are created, and the function that
        // the last object store fetches its credential with.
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
        // The storage that the catalog issues credentials for.
        let issued = Arc::new(Mutex::new(Some("http://a:9000")));
        let fetch: StorageCredentialFetch = {
            let issued = issued.clone();
            Arc::new(move |_| {
                let credentials = credentials(*issued.lock().unwrap());
                Box::pin(async move { Ok(credentials) })
            })
        };
        let session = registry();
        // Two tables in buckets of the same name are in different storages.
        let a = Url::parse("s3://bucket/a").unwrap();
        let b = Url::parse("s3://bucket/b").unwrap();
        let initial = credentials(Some("http://b:9000"));
        stores
            .install(&session, &b, "b", initial, fetch.clone())
            .unwrap();
        let initial = credentials(Some("http://a:9000"));
        stores
            .install(&session, &a, "a", initial, fetch.clone())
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

        // The catalog issues a credential for another storage, or for AWS S3. The object
        // store does not get it, and the table gets other object stores when it is
        // next used.
        for (changed, endpoint) in [(Some("http://c:9000"), Some("http://c:9000")), (None, None)] {
            *issued.lock().unwrap() = changed;
            // The session has no credential for writing yet, so the catalog is asked
            // for the object stores that the table has now.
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

    type Providers = Arc<Mutex<Vec<(StorageAccess, Arc<VendedCredentialProvider<AwsCredential>>)>>>;

    /// Returns object stores in memory, and the credential provider of each object store
    /// that is created.
    fn provider_stores() -> (Arc<VendedObjectStores>, Providers) {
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

    fn provider(
        providers: &Providers,
        access: StorageAccess,
    ) -> Arc<VendedCredentialProvider<AwsCredential>> {
        let providers = providers.lock().unwrap();
        let (_, provider) = providers.iter().rfind(|(x, _)| *x == access).unwrap();
        Arc::clone(provider)
    }

    /// Returns how a worker fetches the storage credentials of the session, and the
    /// requests of the worker so far.
    fn session_fetch(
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

    #[tokio::test(start_paused = true)]
    async fn workers_use_the_storage_credentials_of_their_session() {
        let location = Url::parse("memory:///warehouse/items").unwrap();
        let path = Path::from("warehouse/items/part-0");
        let (catalog, catalog_requests) = counting_fetch(Some(now_ms() + 3_600_000));
        let (session, session_providers) = provider_stores();
        let session_registry = registry();
        // Nothing is sent to the workers of a session without such storage locations.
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
            }]
        );
        let debug = format!("{routes:?}");
        assert!(debug.contains("<redacted>"), "{debug}");
        assert!(!debug.contains(&format!("{:?}", routes.token)), "{debug}");

        // The worker requests the credentials when the location is first read or written.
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

        // The table is created again at another location, and the catalog does not
        // issue credentials for another table.
        let second = install(&moved);
        session
            .install_not_issued(&session_registry, &refused, "refused", "no privilege")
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
        // The object stores of a location that the session accesses anew are replaced,
        // since they can be for another storage.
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
        // The credentials are requested when a location is read or written only.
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
            let owners = routes.routes.iter().map(|x| x.owner.clone());
            owners.collect::<Vec<_>>()
        };
        // A worker that gets the routes of each version, and a worker that only gets
        // the last routes.
        let (early, _) = provider_stores();
        let (late, _) = provider_stores();
        let (early_registry, late_registry) = (registry(), registry());
        let (fetch, _) = session_fetch(&session);

        // Two table aliases sharing the same canonical storage prefix coexist without
        // evicting each other's routes or credentials.
        let first = install("b", &location);
        early.apply_routes(&early_registry, &first, &fetch).unwrap();
        assert!(early.contains(&location, "b"));
        let second = install("a", &same);
        assert_eq!(owners(&second), ["b", "a"]);
        early
            .apply_routes(&early_registry, &second, &fetch)
            .unwrap();
        late.apply_routes(&late_registry, &second, &fetch).unwrap();
        for stores in [&session, &early, &late] {
            assert!(stores.contains(&location, "a"));
            assert!(stores.contains(&location, "b"));
            assert_eq!(stores.session().routes.len(), 2);
        }
        // Both owners can fetch credentials from the session concurrently.
        let request = |owner: &str, loc: &Url| StorageCredentialsRequest {
            token: Arc::from(second.token.as_slice()),
            owner: owner.to_string(),
            location: loc.to_string(),
            access: StorageAccess::Read,
        };
        assert!(session.credentials(&request("b", &location)).await.is_ok());
        assert!(session.credentials(&request("a", &same)).await.is_ok());
        assert!(session.credentials(&request("a", &location)).await.is_ok());

        // Adding a `not_issued` route for "b" does not evict "a"'s vended route, and
        // other locations are kept.
        install("c", &other);
        session
            .install_not_issued(&session_registry, &location, "b", "no privilege")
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

        // Removing "b" leaves "a" intact on both driver and workers.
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

        // The tasks that read the location together fail once one request times out,
        // and the tasks right after the failure do not wait for the session again.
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

        // The session is asked again later, and the location is read once it answers.
        age(FAILURE_BACKOFF).await;
        assert!(store.get(&path).await.is_err());
        assert_eq!(*requests.lock().unwrap(), 2);
        answers.store(true, Ordering::Relaxed);
        age(FAILURE_BACKOFF).await;
        let error = store.get(&path).await.unwrap_err();
        assert!(matches!(error, object_store::Error::NotFound { .. }));
        assert_eq!(*requests.lock().unwrap(), 3);
    }

    /// The session starts to access a location in another storage, and a worker that
    /// does not have the route for it yet asks for the credentials of the location.
    #[tokio::test(start_paused = true)]
    async fn workers_do_not_use_a_storage_credential_for_another_storage() {
        use sail_common_datafusion::catalog::S3Endpoint;

        let location = Url::parse("s3://bucket/items").unwrap();
        let path = Path::from("items/part-0");
        let credentials = |endpoint: &str| {
            let mut credentials = s3_credentials("key-value", Some(now_ms() + 60_000));
            if let StorageCredential::S3 { endpoint: x, .. } = &mut credentials.credential {
                *x = Some(S3Endpoint {
                    url: endpoint.to_string(),
                    region: None,
                    path_style_access: None,
                });
            }
            credentials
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
        // The endpoints of the object stores that the worker creates, and the function
        // that the last object store fetches its credential with.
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

        // The object store of the worker asks for a new credential before the worker
        // has the new route, and does not get the credential for the other storage.
        let routes = install("http://b:9000");
        age(REFRESH_INTERVAL).await;
        let error = fetch_of_a(StorageAccess::Read).await.unwrap_err();
        assert!(error.contains("another storage"), "{error}");
        assert!(!error.contains("key-value"), "{error}");

        // The worker creates an object store for the other storage with the new route.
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

    #[test]
    fn azure_sas_token_handles_percent_encoded_ampersand_and_equals() {
        let sas = StorageCredential::AzureSas {
            token: "?sv=2024-01-01&rscd=attachment%3Bfilename%3Da%26b.csv&sig=a%2Bb%3D&se=2030"
                .to_string(),
        };
        let pairs = match AzureCredential::try_from_credential(sas) {
            Some(AzureCredential::SASToken(pairs)) => pairs,
            _ => vec![],
        };
        assert_eq!(
            pairs,
            vec![
                ("sv".to_string(), "2024-01-01".to_string()),
                (
                    "rscd".to_string(),
                    "attachment;filename=a&b.csv".to_string()
                ),
                ("sig".to_string(), "a+b=".to_string()),
                ("se".to_string(), "2030".to_string()),
            ]
        );
        // Empty / bare `?` SAS tokens are rejected cleanly.
        for empty in ["", "?", "   "] {
            assert!(
                AzureCredential::try_from_credential(StorageCredential::AzureSas {
                    token: empty.to_string(),
                })
                .is_none()
            );
        }
    }

    #[tokio::test]
    async fn multipart_store_preserved_for_vended_and_non_vended_paths_in_same_bucket() {
        let session_registry = registry();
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
        let factory: VendedMultipartStoreFactory = {
            let (read, write) = (vended_read.clone(), vended_write.clone());
            Arc::new(move |request| match request.access {
                StorageAccess::Read => Ok((read.clone(), Some(read.clone()))),
                StorageAccess::ReadWrite => Ok((write.clone(), Some(write.clone()))),
            })
        };
        let stores = VendedObjectStores::with_multipart_factory(factory);
        let (fetch, _) = counting_fetch(None);
        stores
            .install(
                &session_registry,
                &vended_url,
                "vended",
                s3_credentials("k", None),
                fetch,
            )
            .unwrap();
        stores
            .install_not_issued(&session_registry, &refused_url, "refused", "no privilege")
            .unwrap();

        // Multipart support MUST remain available for both vended and non-vended URLs
        // in the same bucket.
        let multipart = session_registry
            .multipart_store(&plain_url)
            .unwrap()
            .unwrap();

        // 1. Multipart upload to a vended prefix routes to `vended_write`, not `default_store`.
        let vended_path = Path::from("warehouse/vended/part-0.parquet");
        let id = multipart.create_multipart(&vended_path).await.unwrap();
        let p0 = multipart
            .put_part(&vended_path, &id, 0, "hello ".into())
            .await
            .unwrap();
        let p1 = multipart
            .put_part(&vended_path, &id, 1, "vended".into())
            .await
            .unwrap();
        multipart
            .complete_multipart(&vended_path, &id, vec![p0, p1])
            .await
            .unwrap();
        assert_eq!(
            vended_write
                .get(&vended_path)
                .await
                .unwrap()
                .bytes()
                .await
                .unwrap()
                .as_ref(),
            b"hello vended"
        );
        assert!(default_store.head(&vended_path).await.is_err());

        // 2. Multipart upload to a non-vended prefix in the same bucket routes to `default_store`.
        let plain_path = Path::from("warehouse/plain/part-0.parquet");
        let id = multipart.create_multipart(&plain_path).await.unwrap();
        let p0 = multipart
            .put_part(&plain_path, &id, 0, "plain-data".into())
            .await
            .unwrap();
        multipart
            .complete_multipart(&plain_path, &id, vec![p0])
            .await
            .unwrap();
        assert_eq!(
            default_store
                .get(&plain_path)
                .await
                .unwrap()
                .bytes()
                .await
                .unwrap()
                .as_ref(),
            b"plain-data"
        );
        assert!(vended_write.head(&plain_path).await.is_err());

        // 3. Multipart upload to a `not_issued` prefix still uses `default_store`'s multipart.
        let refused_path = Path::from("warehouse/refused/part-0.parquet");
        let id = multipart.create_multipart(&refused_path).await.unwrap();
        let p0 = multipart
            .put_part(&refused_path, &id, 0, "ambient-data".into())
            .await
            .unwrap();
        multipart
            .complete_multipart(&refused_path, &id, vec![p0])
            .await
            .unwrap();
        assert_eq!(
            default_store
                .get(&refused_path)
                .await
                .unwrap()
                .bytes()
                .await
                .unwrap()
                .as_ref(),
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
        let (fetch2, _) = counting_fetch(None);
        plain_stores
            .install(
                &session_registry,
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
        let worker_factory: VendedMultipartStoreFactory = {
            let write = worker_vended_write.clone();
            Arc::new(move |_| Ok((write.clone(), Some(write.clone()))))
        };
        let worker = VendedObjectStores::with_multipart_factory(worker_factory);
        let worker_registry = registry();
        let worker_default = worker_registry.get_store(&plain_url).unwrap();
        let (fetch, requests) = session_fetch(&session);
        worker
            .apply_routes(&worker_registry, &routes, &fetch)
            .unwrap();

        let multipart = worker_registry
            .multipart_store(&vended_url)
            .unwrap()
            .unwrap();
        // No credential fetched until first I/O.
        assert!(requests.lock().unwrap().is_empty());

        let vended_path = Path::from("warehouse/vended/part-0.parquet");
        let id = multipart.create_multipart(&vended_path).await.unwrap();
        let part = multipart
            .put_part(&vended_path, &id, 0, "worker-vended".into())
            .await
            .unwrap();
        multipart
            .complete_multipart(&vended_path, &id, vec![part])
            .await
            .unwrap();
        assert_eq!(*requests.lock().unwrap(), vec![StorageAccess::ReadWrite]);
        assert_eq!(
            worker_vended_write
                .get(&vended_path)
                .await
                .unwrap()
                .bytes()
                .await
                .unwrap()
                .as_ref(),
            b"worker-vended"
        );
        assert!(worker_default.head(&vended_path).await.is_err());

        let plain_path = Path::from("warehouse/plain/part-0.parquet");
        let id = multipart.create_multipart(&plain_path).await.unwrap();
        let part = multipart
            .put_part(&plain_path, &id, 0, "worker-plain".into())
            .await
            .unwrap();
        multipart
            .complete_multipart(&plain_path, &id, vec![part])
            .await
            .unwrap();
        assert_eq!(
            worker_default
                .get(&plain_path)
                .await
                .unwrap()
                .bytes()
                .await
                .unwrap()
                .as_ref(),
            b"worker-plain"
        );
    }

    #[tokio::test]
    async fn canonical_scheme_normalization_shares_routes_across_s3_and_abfs_aliases() {
        let session_registry = registry();
        let (stores, read, write, _) = memory_stores();
        let (fetch, _) = counting_fetch(None);

        let s3 = Url::parse("s3://my-bucket/warehouse/items").unwrap();
        let s3a = Url::parse("s3a://my-bucket/warehouse/items/").unwrap();
        let s3n = Url::parse("s3n://my-bucket/warehouse/items").unwrap();
        stores
            .install(
                &session_registry,
                &s3a,
                "s3_table",
                s3_credentials("k", None),
                fetch.clone(),
            )
            .unwrap();
        assert!(stores.contains(&s3, "s3_table"));
        assert!(stores.contains(&s3a, "s3_table"));
        assert!(stores.contains(&s3n, "s3_table"));

        // `s3://`, `s3a://`, and `s3n://` all resolve to the same routing store & multipart.
        let store_s3 = session_registry.get_store(&s3).unwrap();
        let store_s3a = session_registry.get_store(&s3a).unwrap();
        let store_s3n = session_registry.get_store(&s3n).unwrap();
        assert!(Arc::ptr_eq(&store_s3, &store_s3a));
        assert!(Arc::ptr_eq(&store_s3, &store_s3n));
        assert!(session_registry.multipart_store(&s3).unwrap().is_some());
        assert!(session_registry.multipart_store(&s3a).unwrap().is_some());

        let path = Path::from("warehouse/items/data.parquet");
        store_s3.put(&path, "from-s3".into()).await.unwrap();
        assert_eq!(
            write
                .get(&path)
                .await
                .unwrap()
                .bytes()
                .await
                .unwrap()
                .as_ref(),
            b"from-s3"
        );
        read.put(&path, "read-s3".into()).await.unwrap();
        assert_eq!(
            store_s3n
                .get(&path)
                .await
                .unwrap()
                .bytes()
                .await
                .unwrap()
                .as_ref(),
            b"read-s3"
        );

        // `credentials` matches across `s3a://` and `s3://`.
        let routes = stores.routes().unwrap();
        let request = StorageCredentialsRequest {
            token: Arc::from(routes.token.as_slice()),
            owner: "s3_table".to_string(),
            location: s3.to_string(),
            access: StorageAccess::Read,
        };
        assert!(stores.credentials(&request).await.is_ok());

        // `abfs://` and `abfss://` share routes and negative cache entries.
        let abfs = Url::parse("abfs://container@account.dfs.core.windows.net/warehouse/t").unwrap();
        let abfss =
            Url::parse("abfss://container@account.dfs.core.windows.net/warehouse/t/").unwrap();
        stores.set_not_issued(&abfss, "az_table", Duration::from_secs(60));
        assert!(stores.is_not_issued(&abfs, "az_table"));
        assert!(stores.is_not_issued(&abfss, "az_table"));
        stores
            .install(
                &session_registry,
                &abfss,
                "az_table",
                TableStorageCredentials {
                    credential: StorageCredential::AzureSas {
                        token: "?sv=2024-01-01&sig=abc".to_string(),
                    },
                    expires_at_ms: None,
                    access: StorageAccess::Read,
                },
                fetch,
            )
            .unwrap();
        assert!(stores.contains(&abfs, "az_table"));
        assert!(stores.contains(&abfss, "az_table"));
        assert!(Arc::ptr_eq(
            &session_registry.get_store(&abfs).unwrap(),
            &session_registry.get_store(&abfss).unwrap(),
        ));
    }

    #[tokio::test]
    async fn routes_version_tracks_changes_lock_free_and_routes_if_newer() {
        let location = Url::parse("memory:///warehouse/items").unwrap();
        let (stores, _, _, _) = memory_stores();
        let session_registry = registry();
        let (fetch, _) = counting_fetch(None);

        assert_eq!(stores.routes_version(), 0);
        assert!(stores.routes().is_none());
        assert!(stores.routes_if_newer(0).is_none());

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
        assert_eq!(stores.routes_if_newer(0).unwrap().version, 1);
        assert!(stores.routes_if_newer(1).is_none());

        // Removing an unknown owner does not bump the version.
        stores.remove("nonexistent");
        assert_eq!(stores.routes_version(), 1);
        assert!(stores.routes_if_newer(1).is_none());

        // Removing an existing owner bumps the version.
        stores.remove("t1");
        assert_eq!(stores.routes_version(), 2);
        let newer = stores.routes_if_newer(1).unwrap();
        assert_eq!(newer.version, 2);
        assert!(newer.routes.is_empty());
        assert!(stores.routes_if_newer(2).is_none());
    }

    #[tokio::test(start_paused = true)]
    async fn vended_credential_adapter_shares_single_provider_without_double_wrapping() {
        let (fetch, requests) = counting_fetch(Some(now_ms() + 3_600_000));
        let shared = VendedCredentialProvider::<StorageCredential>::try_new(
            StorageAccess::Read,
            Some(s3_credentials("initial", Some(now_ms() + 60_000))),
            fetch,
        )
        .unwrap();
        let adapter_a = VendedCredentialAdapter::<AwsCredential>::new(shared.clone(), None);
        let adapter_b = VendedCredentialAdapter::<AwsCredential>::new(shared.clone(), None);

        assert_eq!(adapter_a.get_credential().await.unwrap().key_id, "initial");
        assert_eq!(adapter_b.get_credential().await.unwrap().key_id, "initial");
        assert!(requests.lock().unwrap().is_empty());

        // One background refresh through `adapter_a` immediately updates `adapter_b`
        // because both adapt the exact same `VendedCredentialProvider<StorageCredential>`.
        age(REFRESH_INTERVAL).await;
        assert_eq!(adapter_a.get_credential().await.unwrap().key_id, "initial");
        drop(shared.source.refresh.lock().await);
        assert_eq!(adapter_a.get_credential().await.unwrap().key_id, "Read-1");
        assert_eq!(adapter_b.get_credential().await.unwrap().key_id, "Read-1");
        assert_eq!(*requests.lock().unwrap(), vec![StorageAccess::Read]);

        // Storage mismatch check rejects credentials for a different endpoint.
        let expected = StorageCredential::S3 {
            access_key_id: String::new(),
            secret_access_key: String::new(),
            session_token: None,
            endpoint: Some(sail_common_datafusion::catalog::S3Endpoint {
                url: "http://other:9000".to_string(),
                region: None,
                path_style_access: None,
            }),
        };
        let mismatched = VendedCredentialAdapter::<AwsCredential>::new(shared, Some(expected));
        let err = mismatched.get_credential().await.unwrap_err().to_string();
        assert!(err.contains("another storage"), "{err}");
    }

    #[tokio::test]
    async fn install_all_routes_multiple_prefixes_longest_match_and_cleans_on_remove() {
        let root = Url::parse("s3://bucket-a/warehouse/db/t1").unwrap();
        let sub = Url::parse("s3://bucket-a/warehouse/db/t1/data").unwrap();
        let ext = Url::parse("s3://bucket-b/external/imported").unwrap();

        let root_store = Arc::new(InMemory::new());
        let sub_store = Arc::new(InMemory::new());
        let ext_store = Arc::new(InMemory::new());
        let factory: VendedStoreFactory = {
            let (root_store, sub_store, ext_store) =
                (root_store.clone(), sub_store.clone(), ext_store.clone());
            Arc::new(move |request| match request.kind {
                StorageCredential::S3 { access_key_id, .. } if access_key_id == "key-root" => {
                    Ok(root_store.clone() as Arc<dyn ObjectStore>)
                }
                StorageCredential::S3 { access_key_id, .. } if access_key_id == "key-sub" => {
                    Ok(sub_store.clone() as Arc<dyn ObjectStore>)
                }
                StorageCredential::S3 { access_key_id, .. } if access_key_id == "key-ext" => {
                    Ok(ext_store.clone() as Arc<dyn ObjectStore>)
                }
                _ => Err(object_store::Error::Generic {
                    store: "test",
                    source: "unexpected key".into(),
                }),
            })
        };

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

        // Single atomic version bump for all 3 prefixes.
        assert_eq!(stores.routes_version(), 1);
        assert!(stores.contains(&root, "t1"));
        assert!(stores.contains(&sub, "t1"));
        assert!(stores.contains(&ext, "t1"));

        // Longest-prefix routing on bucket-a and separate bucket-b routing.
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

        // `credentials(&request)` looks up by `(owner, canonical_place)` and longest-prefix fallback.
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
        // Unrelated path under bucket-a returns Unavailable.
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

        // `remove("t1")` removes all prefixes across both buckets in one version bump.
        stores.remove("t1");
        assert_eq!(stores.routes_version(), 2);
        assert!(!stores.contains(&root, "t1"));
        assert!(!stores.contains(&sub, "t1"));
        assert!(!stores.contains(&ext, "t1"));
        assert!(stores.routes().unwrap().routes.is_empty());
    }

    #[tokio::test]
    async fn install_all_refreshes_in_place_without_bumping_routes_version_or_rebuilding_stores() {
        use sail_common_datafusion::catalog::S3Endpoint;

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
        let cred =
            |key: &str, exp_offset_ms: i64, endpoint: Option<&str>| TableStorageCredentials {
                credential: StorageCredential::S3 {
                    access_key_id: key.to_string(),
                    secret_access_key: "secret-value".to_string(),
                    session_token: Some("token-value".to_string()),
                    endpoint: endpoint.map(|url| S3Endpoint {
                        url: url.to_string(),
                        region: Some("us-east-1".to_string()),
                        path_style_access: Some(true),
                    }),
                },
                expires_at_ms: Some(now + exp_offset_ms),
                access: StorageAccess::ReadWrite,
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

        // Repeated `install_all` with exact same canonical prefixes (even via `s3a://` and trailing `/`)
        // and compatible storage kind refreshes cached credentials in place with ZERO version bump
        // and ZERO object store rebuilds.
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
        let worker_factory: VendedStoreFactory = {
            let (worker_root, worker_sub, worker_ext, created_keys) = (
                worker_root.clone(),
                worker_sub.clone(),
                worker_ext.clone(),
                created_keys.clone(),
            );
            Arc::new(move |request| match request.kind {
                StorageCredential::S3 { access_key_id, .. } => {
                    created_keys.lock().unwrap().push(access_key_id.clone());
                    match access_key_id.as_str() {
                        "key-root" => Ok(worker_root.clone() as Arc<dyn ObjectStore>),
                        "key-sub" => Ok(worker_sub.clone() as Arc<dyn ObjectStore>),
                        "key-ext" => Ok(worker_ext.clone() as Arc<dyn ObjectStore>),
                        _ => Err(object_store::Error::Generic {
                            store: "test",
                            source: "unexpected key".into(),
                        }),
                    }
                }
                _ => Err(object_store::Error::Generic {
                    store: "test",
                    source: "unexpected cred".into(),
                }),
            })
        };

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

        // Drop `ext` while keeping `root` and `sub` at version 1 in a crafted snapshot:
        // `root` and `sub` must remain installed without rebuilding.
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
        let routes_v3 = session.routes().unwrap();
        // Ensure version is strictly higher than routes_v2 (2).
        let mut routes_v3 = routes_v3.as_ref().clone();
        routes_v3.version = 3;
        worker
            .apply_routes(&worker_registry, &routes_v3, &fetch)
            .unwrap();
        assert!(!worker.contains(&root, "t1"));
        assert!(!worker.contains(&sub, "t1"));
        assert!(!worker.contains(&ext, "t1"));
        assert!(worker.session().routes.is_empty());
    }
}
