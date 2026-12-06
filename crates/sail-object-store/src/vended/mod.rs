// SPDX-License-Identifier: Apache-2.0

mod credentials;
mod routing;
#[cfg(test)]
mod tests;

use std::collections::{HashMap, HashSet};
use std::fmt;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, RwLock, RwLockReadGuard, RwLockWriteGuard, Weak};
use std::time::Duration;

use datafusion::execution::object_store::ObjectStoreRegistry;
use datafusion_common::{Result as DataFusionResult, plan_datafusion_err};
use futures::future::BoxFuture;
use log::warn;
use object_store::aws::{AwsCredential, AwsCredentialProvider};
use object_store::azure::{
    AzureConfigKey, AzureCredential, AzureCredentialProvider, MicrosoftAzure, MicrosoftAzureBuilder,
};
use object_store::gcp::{
    GcpCredential, GcpCredentialProvider, GoogleCloudStorage, GoogleCloudStorageBuilder,
    GoogleConfigKey,
};
use object_store::multipart::MultipartStore;
use object_store::path::Path;
use object_store::{ObjectStore, Result};
use sail_common::runtime::RuntimeHandle;
use sail_common_datafusion::catalog::{
    StorageAccess, StorageCredential, TableStorageCredentials, canonical_storage_key,
    canonical_storage_scheme,
};
use sail_common_datafusion::extension::SessionExtension;
use url::Url;

pub use self::credentials::StorageCredentialFetch;
use self::credentials::{
    CredentialCacheState, CredentialChangeCallback, SessionCredentials, VendedCredentialAdapter,
    VendedCredentialProvider, credential_error,
};
use self::routing::{LazyStorePair, PrefixRoutingObjectStore, StorePair};
pub use self::routing::{RouteCachePolicy, RouteCacheScope, RouteReadToken};
use crate::DynamicObjectStoreRegistry;
use crate::layers::lazy::LazyObjectStore;
use crate::layers::logging::LoggingObjectStore;
use crate::layers::multipart::RuntimeAwareMultipartStore;
use crate::layers::runtime::RuntimeAwareObjectStore;
use crate::registry::{canonical_object_store_url, rewrite_url_scheme};
use crate::s3::{BucketRegions, get_s3_object_store_with_credentials, validate_s3_endpoint_url};

pub(super) fn lock_unpoisoned<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(|e| e.into_inner())
}

pub(super) fn read_unpoisoned<T>(lock: &RwLock<T>) -> RwLockReadGuard<'_, T> {
    lock.read().unwrap_or_else(|e| e.into_inner())
}

pub(super) fn write_unpoisoned<T>(lock: &RwLock<T>) -> RwLockWriteGuard<'_, T> {
    lock.write().unwrap_or_else(|e| e.into_inner())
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
    /// The reason why reads use the environment's object store (`None` when reads are vended).
    pub not_issued: Option<String>,
    /// The reason why writes use the environment's object store (`None` when writes follow
    /// vended credentials, or fall back to `not_issued` when `not_issued` is `Some`).
    pub write_not_issued: Option<String>,
}

/// A `NotIssued` storage route on a worker that observed an access-related failure
/// when falling back to environment credentials.
#[derive(Debug, Clone, Eq, PartialEq, Ord, PartialOrd, Hash)]
pub struct FailedNotIssuedRoute {
    pub owner: String,
    pub location: String,
    pub access: StorageAccess,
    pub version: u64,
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

type StoreKey = (String, String);
type CanonicalPlace = (String, String, String);
type SessionRouteKey = (String, CanonicalPlace);
type NotIssuedKey = (SessionRouteKey, StorageAccess);

/// Nested `(canonical_scheme -> authority -> PrefixRoutingObjectStore)` map enabling
/// O(1) zero-allocation lookups directly from a [`Url`].
#[derive(Default)]
struct StoreMap {
    by_scheme: HashMap<String, HashMap<String, Arc<PrefixRoutingObjectStore>>>,
}

impl StoreMap {
    fn get_by_url(&self, location: &Url) -> Option<&Arc<PrefixRoutingObjectStore>> {
        let scheme = canonical_storage_scheme(location.scheme());
        let authority = location.authority();
        self.by_scheme.get(scheme.as_ref())?.get(authority)
    }

    fn get(&self, key: &StoreKey) -> Option<&Arc<PrefixRoutingObjectStore>> {
        self.by_scheme.get(key.0.as_str())?.get(key.1.as_str())
    }

    fn insert(&mut self, key: StoreKey, store: Arc<PrefixRoutingObjectStore>) {
        self.by_scheme
            .entry(key.0)
            .or_default()
            .insert(key.1, store);
    }

    fn values(&self) -> impl Iterator<Item = &Arc<PrefixRoutingObjectStore>> {
        self.by_scheme.values().flat_map(|by_auth| by_auth.values())
    }
}

#[derive(Clone)]
struct SessionRoute {
    location: Url,
    /// The version of the routes of the session in which the route was added.
    version: u64,
    /// Set when `StorageAccess::Read` was declined (or on workers, wire `route.not_issued`).
    read_not_issued: Option<String>,
    /// Driver route version when `read_not_issued` was installed (`0` when unset or on workers).
    read_not_issued_version: u64,
    /// Driver-side TTL deadline when `set_not_issued(..., Read, ...)` recorded a TTL for this route.
    read_not_issued_expires_at: Option<tokio::time::Instant>,
    /// Set when `StorageAccess::ReadWrite` was declined (or on workers, wire `route.write_not_issued`).
    write_not_issued: Option<String>,
    /// Driver route version when `write_not_issued` was installed (`0` when unset or on workers).
    write_not_issued_version: u64,
    /// Driver-side TTL deadline when `set_not_issued(..., ReadWrite, ...)` recorded a TTL for this route.
    write_not_issued_expires_at: Option<tokio::time::Instant>,
    /// The storage credential kind this route's object stores were created for,
    /// used to refresh credentials in place without rebuilding object stores.
    kind: Option<StorageCredential>,
    /// The credentials issued for the owner, which a worker does not have.
    credentials: Option<Arc<SessionCredentials>>,
    /// Preserved vended write `(ObjectStore, Option<MultipartStore>)` while `write_not_issued`
    /// is overlaid on a vended `Read` route, allowing zero-rebuild restoration on `ReadWrite`
    /// upgrade or overlay-only generation cleanup.
    vended_write: Option<StorePair>,
}

impl SessionRoute {
    fn wire_not_issued(&self) -> Option<String> {
        if self.credentials.is_some() {
            None
        } else {
            self.read_not_issued
                .clone()
                .or_else(|| self.write_not_issued.clone())
        }
    }

    fn is(&self, route: &StorageRoute) -> bool {
        self.location.as_str() == route.location
            && self.version == route.version
            && self.read_not_issued == route.not_issued
            && self.write_not_issued == route.write_not_issued
    }
}

#[derive(Clone, Copy, Eq, PartialEq)]
struct OwnerGeneration {
    generation: u64,
    /// `true` only when this generation was produced by overlaying `Write` `NotIssued`
    /// onto an already-existing vended `Read` route.
    /// `remove_if_generation` at this generation clears only the `Write` `NotIssued`
    /// overlay (restoring full vended access) instead of wiping the pre-existing warm `Read` route.
    write_not_issued_overlay_only: bool,
}

#[derive(Default)]
struct SessionRoutes {
    /// The number of changes to the routes in the session, or for a worker, the version
    /// of the routes that it has from its session.
    version: u64,
    /// Monotonic counter used to assign a unique install generation per owner.
    next_generation: u64,
    /// The latest install generation recorded for each owner.
    owner_generations: HashMap<String, OwnerGeneration>,
    /// The routes by `(owner, canonical_place)`. A single owner may have multiple
    /// prefix routes, and multiple owners may share the same canonical storage location.
    routes: HashMap<SessionRouteKey, SessionRoute>,
    /// The routes for the workers of the session, until the routes change.
    snapshot: Option<Arc<StorageRoutes>>,
    /// For a worker, the token of the session whose routes it has. The worker only
    /// follows the routes that come with this token.
    token: Option<Arc<[u8]>>,
}

impl SessionRoutes {
    fn bump_owner_generation(&mut self, owner: &str, write_not_issued_overlay_only: bool) -> u64 {
        let generation = self.next_generation.saturating_add(1);
        self.next_generation = generation;
        self.owner_generations.insert(
            owner.to_string(),
            OwnerGeneration {
                generation,
                write_not_issued_overlay_only,
            },
        );
        generation
    }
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

pub type VendedStoreFactory =
    Arc<dyn Fn(VendedStoreRequest<'_>) -> Result<Arc<dyn ObjectStore>> + Send + Sync>;

enum StoreFactory {
    Default {
        runtime: RuntimeHandle,
        regions: Arc<BucketRegions>,
    },
    Custom(VendedStoreFactory),
}

impl StoreFactory {
    fn supports_multipart(&self) -> bool {
        matches!(self, Self::Default { .. })
    }
}

fn lazy_store_pair(store: impl ObjectStore + MultipartStore) -> StorePair {
    let store = Arc::new(store);
    (store.clone(), Some(store))
}

fn canonical_url_string(location: &Url) -> String {
    canonical_object_store_url(location)
        .unwrap_or_else(|| location.clone())
        .to_string()
}

fn build_vended_azure_store(
    location: &Url,
    provider: AzureCredentialProvider,
) -> Result<MicrosoftAzure> {
    let mut builder = MicrosoftAzureBuilder::new();
    for (key, value) in std::env::vars_os() {
        if let (Ok(key), Ok(value)) = (key.into_string(), value.into_string())
            && key.starts_with("AZURE_")
            && let Ok(config_key) = key.to_ascii_lowercase().parse::<AzureConfigKey>()
            && matches!(
                config_key,
                AzureConfigKey::Endpoint
                    | AzureConfigKey::UseFabricEndpoint
                    | AzureConfigKey::DisableTagging
                    | AzureConfigKey::AccountName
                    | AzureConfigKey::Client(_)
            )
        {
            builder = builder.with_config(config_key, value);
        }
    }
    builder
        .with_url(canonical_url_string(location))
        .with_credentials(provider)
        .with_skip_signature(false)
        .build()
}

fn build_vended_gcs_store(
    location: &Url,
    provider: GcpCredentialProvider,
) -> Result<GoogleCloudStorage> {
    let mut builder = GoogleCloudStorageBuilder::new();
    for (key, value) in std::env::vars_os() {
        if let (Ok(key), Ok(value)) = (key.into_string(), value.into_string())
            && key.starts_with("GOOGLE_")
            && let Ok(config_key) = key.to_ascii_lowercase().parse::<GoogleConfigKey>()
            && matches!(
                config_key,
                GoogleConfigKey::BaseUrl | GoogleConfigKey::Client(_)
            )
        {
            builder = builder.with_config(config_key, value);
        }
    }
    builder
        .with_url(canonical_url_string(location))
        .with_credentials(provider)
        .with_skip_signature(false)
        .build()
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
                    let location = location.clone();
                    lazy_store_pair(LazyObjectStore::new(move || {
                        let location = location.clone();
                        let azure_provider = Arc::clone(&azure_provider);
                        async move { build_vended_azure_store(&location, azure_provider) }
                    }))
                }
                StorageCredential::GcsOauth { .. } => {
                    let gcp_provider: GcpCredentialProvider = Arc::new(VendedCredentialAdapter::<
                        GcpCredential,
                    >::new(
                        provider, expected_kind
                    ));
                    let location = location.clone();
                    lazy_store_pair(LazyObjectStore::new(move || {
                        let location = location.clone();
                        let gcp_provider = Arc::clone(&gcp_provider);
                        async move { build_vended_gcs_store(&location, gcp_provider) }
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

struct PreparedEntry {
    location: Url,
    prefix: Path,
    place: CanonicalPlace,
    initial: TableStorageCredentials,
    fetch: StorageCredentialFetch,
}

struct BuiltDriverRoute {
    location: Url,
    prefix: Path,
    place: CanonicalPlace,
    initial_access: StorageAccess,
    kind: StorageCredential,
    credentials: Arc<SessionCredentials>,
    read: Arc<dyn ObjectStore>,
    write: Arc<dyn ObjectStore>,
    write_multipart: Option<Arc<dyn MultipartStore>>,
}

enum WorkerRouteAction {
    /// Cold single-direction `Read` `NotIssued`.
    NotIssued(String),
    /// Split `NotIssued` with independent read and write reasons.
    SplitNotIssued {
        read_reason: String,
        write_reason: String,
    },
    /// Vended `Read` paired with an ambient `Write` `NotIssued` overlay.
    VendedReadWriteNotIssued {
        read: Arc<dyn ObjectStore>,
        read_cache_state: Arc<CredentialCacheState>,
        write_reason: String,
    },
    /// Vended `Read` and `Write`.
    Vended {
        read: Arc<dyn ObjectStore>,
        read_cache_state: Arc<CredentialCacheState>,
        write: Arc<dyn ObjectStore>,
        write_multipart: Option<Arc<dyn MultipartStore>>,
    },
}

struct BuiltWorkerRoute {
    session_key: SessionRouteKey,
    location: Url,
    prefix: Path,
    owner: String,
    version: u64,
    read_not_issued: Option<String>,
    write_not_issued: Option<String>,
    action: WorkerRouteAction,
}

struct PendingStore {
    location: Url,
    store: Arc<PrefixRoutingObjectStore>,
    register_multipart: bool,
}

/// Stages routing store creation and multipart registration upgrades while holding
/// `(session, stores)` so that all fallible default-store lookups finish before any
/// mutation to `stores` or the object-store registry.
struct PendingRoutingStores {
    new_stores: HashMap<StoreKey, PendingStore>,
    multipart_upgrades: HashMap<StoreKey, (Url, Arc<PrefixRoutingObjectStore>)>,
}

impl PendingRoutingStores {
    fn new() -> Self {
        Self {
            new_stores: HashMap::new(),
            multipart_upgrades: HashMap::new(),
        }
    }

    fn resolve(
        &mut self,
        vended: &VendedObjectStores,
        stores: &StoreMap,
        registry: &dyn ObjectStoreRegistry,
        location: &Url,
        needs_multipart: bool,
    ) -> DataFusionResult<Arc<PrefixRoutingObjectStore>> {
        let key = VendedObjectStores::key(location);
        if let Some(store) = stores.get(&key) {
            if needs_multipart && !store.multipart_registered() {
                self.multipart_upgrades
                    .entry(key)
                    .or_insert_with(|| (location.clone(), Arc::clone(store)));
            }
            return Ok(Arc::clone(store));
        }
        if let Some(pending) = self.new_stores.get_mut(&key) {
            pending.register_multipart |= needs_multipart;
            return Ok(Arc::clone(&pending.store));
        }
        let (default_store, default_multipart) =
            vended.resolve_default_store(registry, location)?;
        let store = Arc::new(PrefixRoutingObjectStore::with_multipart(
            default_store,
            default_multipart,
        ));
        let register_multipart = store.has_default_multipart() || needs_multipart;
        self.new_stores.insert(
            key,
            PendingStore {
                location: location.clone(),
                store: Arc::clone(&store),
                register_multipart,
            },
        );
        Ok(store)
    }

    fn commit(
        self,
        vended: &VendedObjectStores,
        stores: &mut StoreMap,
        registry: &dyn ObjectStoreRegistry,
    ) {
        for (_, (location, store)) in self.multipart_upgrades {
            if !store.multipart_registered() && vended.dynamic_registry.is_some() {
                let multipart = Some(Arc::clone(&store) as Arc<dyn MultipartStore>);
                vended.register_routing_store(registry, &location, &store, multipart);
                store.mark_multipart_registered();
            }
        }
        for (key, pending) in self.new_stores {
            let multipart = (pending.register_multipart && vended.dynamic_registry.is_some())
                .then(|| Arc::clone(&pending.store) as Arc<dyn MultipartStore>);
            let mark_multipart = multipart.is_some();
            vended.register_routing_store(registry, &pending.location, &pending.store, multipart);
            if mark_multipart {
                pending.store.mark_multipart_registered();
            }
            stores.insert(key, pending.store);
        }
    }
}

static NEXT_INSTANCE_ID: AtomicU64 = AtomicU64::new(1);

/// The object stores of a session that access table locations with the storage
/// credentials issued by catalogs.
///
/// The object stores are registered in the object store registry of the session,
/// so the credentials are not visible to other sessions.
///
/// Lock ordering: always acquire `session` -> `stores` -> single leaf lock
/// (`not_issued`, `storage_changed`, `reported_refused`) or `stores` -> `store.routes`.
pub struct VendedObjectStores {
    instance_id: u64,
    factory: Arc<StoreFactory>,
    /// Concrete session registry used directly to preserve multipart upload support
    /// without going through the type-erased [`ObjectStoreRegistry`] trait.
    dynamic_registry: Option<Arc<DynamicObjectStoreRegistry>>,
    /// The object stores registered in the object store registry of the session,
    /// by canonical URL scheme and authority.
    stores: RwLock<StoreMap>,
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
    session: Arc<Mutex<SessionRoutes>>,
    /// Lock-free mirror of `session.version` so hot paths avoid locking `session`
    /// when no routes exist or no newer version is available.
    routes_version: Arc<AtomicU64>,
    /// A random value that the workers of the session get with the routes.
    token: Arc<[u8]>,
}

impl SessionExtension for VendedObjectStores {
    fn name() -> &'static str {
        "vended object stores"
    }
}

impl VendedObjectStores {
    /// Creates the object stores of a session bound directly to its
    /// [`DynamicObjectStoreRegistry`] so multipart upload interfaces are preserved.
    pub fn with_registry(
        runtime: RuntimeHandle,
        registry: Arc<DynamicObjectStoreRegistry>,
    ) -> Self {
        // The region of a bucket is discovered once for all tables in the bucket.
        let regions = Arc::new(BucketRegions::default());
        Self::with_store_factory(
            Arc::new(StoreFactory::Default { runtime, regions }),
            Some(registry),
        )
    }

    pub fn with_factory(factory: VendedStoreFactory) -> Self {
        Self::with_store_factory(Arc::new(StoreFactory::Custom(factory)), None)
    }

    /// Creates an empty [`VendedObjectStores`] reusing this instance's store factory
    /// and bound to `registry`, without sharing routes, session token, or the parent's
    /// registry.
    pub fn new_with_same_factory_and_registry(
        &self,
        registry: Arc<DynamicObjectStoreRegistry>,
    ) -> Self {
        Self::with_store_factory(Arc::clone(&self.factory), Some(registry))
    }

    fn with_store_factory(
        factory: Arc<StoreFactory>,
        dynamic_registry: Option<Arc<DynamicObjectStoreRegistry>>,
    ) -> Self {
        Self {
            instance_id: NEXT_INSTANCE_ID.fetch_add(1, Ordering::Relaxed),
            factory,
            dynamic_registry,
            stores: RwLock::new(StoreMap::default()),
            reported_refused: Mutex::new(HashSet::new()),
            not_issued: Mutex::new(HashMap::new()),
            storage_changed: Arc::default(),
            session: Arc::new(Mutex::new(SessionRoutes::default())),
            routes_version: Arc::new(AtomicU64::new(0)),
            token: Arc::from(rand::random::<[u8; 32]>()),
        }
    }

    /// Returns the cache isolation policy for reading `path` under `url` in this session.
    pub fn read_route_cache_policy(&self, url: &Url, path: &Path) -> RouteCachePolicy {
        if self.routes_version.load(Ordering::Acquire) == 0 {
            return RouteCachePolicy::Ambient;
        }
        let stores = read_unpoisoned(&self.stores);
        stores
            .get_by_url(url)
            .map_or(RouteCachePolicy::Ambient, |store| {
                store.read_route_cache_policy(self.instance_id, path)
            })
    }

    /// Returns the cache isolation policy for listing `prefix` under `url` in this session,
    /// accounting for both a covering route and any active descendant routes under `prefix`.
    pub fn listing_route_cache_policy(&self, url: &Url, prefix: &Path) -> RouteCachePolicy {
        if self.routes_version.load(Ordering::Acquire) == 0 {
            return RouteCachePolicy::Ambient;
        }
        let stores = read_unpoisoned(&self.stores);
        stores
            .get_by_url(url)
            .map_or(RouteCachePolicy::Ambient, |store| {
                store.listing_route_cache_policy(self.instance_id, prefix)
            })
    }

    /// Reports once for the owner that the catalog refuses to issue storage credentials.
    /// Returns whether this is the first report for the owner.
    pub fn report_refused(&self, owner: &str, table: &str, message: &str) -> bool {
        let first = lock_unpoisoned(&self.reported_refused).insert(owner.to_string());
        if first {
            warn!(
                "the catalog does not issue storage credentials for table {table}, \
                 so the table is accessed with the storage credentials of the environment: \
                 {message}"
            );
        }
        first
    }

    fn key(location: &Url) -> StoreKey {
        canonical_storage_key(location)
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

    /// Whether the storage location is accessed with vended read credentials issued for `owner`.
    pub fn contains(&self, location: &Url, owner: &str) -> bool {
        let Ok(prefix) = Self::prefix(location) else {
            return false;
        };
        if lock_unpoisoned(&self.storage_changed).contains(owner) {
            return false;
        }
        read_unpoisoned(&self.stores)
            .get_by_url(location)
            .is_some_and(|store| store.is_active_read_route(&prefix, owner))
    }

    /// Whether the storage location is currently accessed with vended credentials
    /// issued for `owner` that already cover `access`.
    pub fn contains_access(&self, location: &Url, owner: &str, access: StorageAccess) -> bool {
        let Ok(prefix) = Self::prefix(location) else {
            return false;
        };
        // Canonical lock order: acquire `session` -> `stores` -> leaf locks.
        let session = self.session();
        let stores = read_unpoisoned(&self.stores);
        if lock_unpoisoned(&self.storage_changed).contains(owner) {
            return false;
        }
        let place = Self::canonical_place(location);
        let has_access = session
            .routes
            .get(&(owner.to_string(), place))
            .is_some_and(|route| {
                let side_is_vended = match access {
                    StorageAccess::Read => route.read_not_issued.is_none(),
                    StorageAccess::ReadWrite => route.write_not_issued.is_none(),
                };
                side_is_vended
                    && route
                        .credentials
                        .as_ref()
                        .is_some_and(|creds| creds.has_access(access))
            });
        if !has_access {
            return false;
        }
        stores
            .get_by_url(location)
            .is_some_and(|store| match access {
                StorageAccess::Read => store.is_active_read_route(&prefix, owner),
                StorageAccess::ReadWrite => store.is_active_write_route(&prefix, owner),
            })
    }

    /// Remembers for the given time that no credentials are issued for the storage
    /// location, owner, and access level.
    pub fn set_not_issued(
        &self,
        location: &Url,
        owner: &str,
        access: StorageAccess,
        duration: Duration,
    ) {
        let now = tokio::time::Instant::now();
        let until = now.checked_add(duration);
        let place = Self::canonical_place(location);
        // Canonical lock order: acquire `session` before leaf lock `not_issued`.
        let mut session = self.session();
        if let Some(until) = until {
            for ((route_owner, _), route) in &mut session.routes {
                if route_owner != owner {
                    continue;
                }
                match access {
                    StorageAccess::Read if route.read_not_issued.is_some() => {
                        route.read_not_issued_expires_at = Some(until);
                    }
                    StorageAccess::ReadWrite if route.write_not_issued.is_some() => {
                        route.write_not_issued_expires_at = Some(until);
                    }
                    _ => {}
                }
            }
        }
        let mut not_issued = lock_unpoisoned(&self.not_issued);
        not_issued.retain(|_, until| *until > now);
        if let Some(until) = until {
            not_issued.insert(((owner.to_string(), place), access), until);
        }
    }

    /// Whether it is remembered that no credentials are issued for the storage
    /// location, owner, and access level.
    ///
    /// It is forgotten once an access to the storage location with the credentials of
    /// the environment fails in a way that missing access can cause, so that the catalog
    /// is asked again when the table is next used.
    pub fn is_not_issued(&self, location: &Url, owner: &str, access: StorageAccess) -> bool {
        // Canonical lock order: `session` -> `stores` -> `not_issued` (dropped before store check).
        let session = self.session();
        let stores = read_unpoisoned(&self.stores);
        let now = tokio::time::Instant::now();
        let remembered = {
            let not_issued = lock_unpoisoned(&self.not_issued);
            if not_issued.is_empty() {
                return false;
            }
            let route_key = (owner.to_string(), Self::canonical_place(location));
            let access_remembered = not_issued
                .get(&(route_key.clone(), access))
                .is_some_and(|until| *until > now);
            if !access_remembered {
                false
            } else if access == StorageAccess::ReadWrite
                && let Some(route) = session.routes.get(&route_key)
                && route.credentials.is_none()
                && route.read_not_issued.is_some()
            {
                route
                    .read_not_issued_expires_at
                    .is_none_or(|until| until > now)
                    && not_issued
                        .get(&(route_key, StorageAccess::Read))
                        .is_some_and(|until| *until > now)
            } else {
                true
            }
        };
        if !remembered {
            return false;
        }
        let Ok(prefix) = Self::prefix(location) else {
            return true;
        };
        !stores
            .get_by_url(location)
            .is_some_and(|store| store.not_issued_failed(&prefix, owner, access))
    }

    /// Drains and returns every `(owner, location, access, version)` on this instance whose
    /// `NotIssued` ambient fallback observed an access-related failure since the last drain.
    ///
    /// Called on workers when reporting a failed task so the driver can invalidate only
    /// matching-version negative-cache entries without scraping error strings or leaking
    /// stale failures into subsequent unrelated tasks.
    pub fn take_failed_not_issued_routes(&self) -> Vec<FailedNotIssuedRoute> {
        if self.routes_version.load(Ordering::Acquire) == 0 {
            return Vec::new();
        }
        let session = self.session();
        let stores = read_unpoisoned(&self.stores);
        let mut failed = Vec::new();
        for ((owner, _), route) in &session.routes {
            if route.read_not_issued.is_none() && route.write_not_issued.is_none() {
                continue;
            }
            let Some(store) = stores.get_by_url(&route.location) else {
                continue;
            };
            let Ok(prefix) = Self::prefix(&route.location) else {
                continue;
            };
            if route.read_not_issued.is_some()
                && store.take_not_issued_failed(&prefix, owner, StorageAccess::Read)
            {
                failed.push(FailedNotIssuedRoute {
                    owner: owner.clone(),
                    location: route.location.to_string(),
                    access: StorageAccess::Read,
                    version: route.version,
                });
            }
            if route.write_not_issued.is_some()
                && store.take_not_issued_failed(&prefix, owner, StorageAccess::ReadWrite)
            {
                failed.push(FailedNotIssuedRoute {
                    owner: owner.clone(),
                    location: route.location.to_string(),
                    access: StorageAccess::ReadWrite,
                    version: route.version,
                });
            }
        }
        failed.sort();
        failed.dedup();
        failed
    }

    /// Invalidates cached `not_issued` entries and marks the matching local `NotIssued`
    /// route side(s) as failed based on version-gated structured worker failure reports.
    ///
    /// Ignores reports from superseded route versions and leaves warm vended routes and
    /// the opposite access direction untouched.
    pub fn invalidate_not_issued_routes(&self, routes: &[FailedNotIssuedRoute]) -> bool {
        if routes.is_empty() || self.routes_version.load(Ordering::Acquire) == 0 {
            return false;
        }
        // Canonical lock order: `session` -> `stores` -> single leaf lock at a time.
        let mut session = self.session();
        let stores = read_unpoisoned(&self.stores);
        let now = tokio::time::Instant::now();
        let mut resolved = Vec::with_capacity(routes.len());
        let mut invalidated_write_owners: Vec<(String, u64)> = Vec::new();
        let mut invalidated = false;

        for failed in routes {
            let Ok(url) = Url::parse(&failed.location) else {
                continue;
            };
            let Ok(req_prefix) = Self::prefix(&url) else {
                continue;
            };
            let req_key = Self::key(&url);
            let req_place = Self::canonical_place(&url);
            let session_key = (failed.owner.clone(), req_place.clone());

            let Some(route) = session.routes.get_mut(&session_key) else {
                continue;
            };

            // In cold single-direction `NotIssued` routes, workers may observe a failure on the
            // opposite fallback direction; map it back to the driver's actual declined access.
            // In split `NotIssued` routes (both read and write declined, no vended credentials),
            // a read failure also invalidates `ReadWrite` so subsequent write retries do not stay
            // locked out behind a read-phase storage error.
            let effective_accesses: &[StorageAccess] = if failed.access == StorageAccess::Read
                && route.credentials.is_none()
                && route.write_not_issued.is_some()
            {
                if route.read_not_issued.is_none() {
                    &[StorageAccess::ReadWrite]
                } else {
                    &[StorageAccess::Read, StorageAccess::ReadWrite]
                }
            } else if failed.access == StorageAccess::ReadWrite
                && route.credentials.is_none()
                && route.write_not_issued.is_none()
                && route.read_not_issued.is_some()
            {
                &[StorageAccess::Read]
            } else {
                std::slice::from_ref(&failed.access)
            };

            for &effective_access in effective_accesses {
                let expected_version = match effective_access {
                    StorageAccess::Read => route.read_not_issued_version,
                    StorageAccess::ReadWrite => route.write_not_issued_version,
                };
                if expected_version == 0 || failed.version < expected_version {
                    continue;
                }
                match effective_access {
                    StorageAccess::Read => {
                        route.read_not_issued_expires_at = Some(now);
                    }
                    StorageAccess::ReadWrite => {
                        route.write_not_issued_expires_at = Some(now);
                        invalidated_write_owners.push((failed.owner.clone(), failed.version));
                    }
                }

                if let Some(store) = stores.get(&req_key)
                    && store.mark_not_issued_failed(&req_prefix, &failed.owner, effective_access)
                {
                    invalidated = true;
                }
                resolved.push((
                    failed.owner.as_str(),
                    req_key.clone(),
                    req_place.clone(),
                    req_prefix.clone(),
                    effective_access,
                ));
            }
        }

        if resolved.is_empty() {
            return invalidated;
        }

        for (owner, failed_version) in invalidated_write_owners {
            for ((route_owner, _), route) in &mut session.routes {
                if route_owner == &owner
                    && route.write_not_issued_version != 0
                    && failed_version >= route.write_not_issued_version
                {
                    route.write_not_issued_expires_at = Some(now);
                }
            }
        }

        let mut not_issued = lock_unpoisoned(&self.not_issued);
        let before = not_issued.len();
        not_issued.retain(
            |((entry_owner, (e_scheme, e_auth, e_path)), entry_access), _| {
                !resolved.iter().any(
                    |(owner, req_key, req_place, req_prefix, effective_access)| {
                        if entry_owner != *owner || entry_access != effective_access {
                            return false;
                        }
                        if *effective_access == StorageAccess::ReadWrite {
                            return true;
                        }
                        if *e_scheme != req_key.0 || *e_auth != req_key.1 {
                            return false;
                        }
                        *e_path == req_place.2
                            || Path::parse(e_path)
                                .is_ok_and(|entry_prefix| req_prefix.prefix_matches(&entry_prefix))
                    },
                )
            },
        );
        invalidated || not_issued.len() < before
    }

    fn clear_not_issued_state(&self, owner: &str) {
        lock_unpoisoned(&self.not_issued).retain(|((route_owner, _), _), _| route_owner != owner);
        lock_unpoisoned(&self.reported_refused).remove(owner);
    }

    fn clear_not_issued_state_for_access(&self, owner: &str, access: StorageAccess) {
        let mut not_issued = lock_unpoisoned(&self.not_issued);
        not_issued.retain(|((route_owner, _), entry_access), _| {
            !(route_owner == owner && *entry_access == access)
        });
        let has_remaining = not_issued
            .keys()
            .any(|((route_owner, _), _)| route_owner == owner);
        drop(not_issued);
        if !has_remaining {
            lock_unpoisoned(&self.reported_refused).remove(owner);
        }
    }

    /// Returns the current install generation for `owner`, if any routes are installed.
    pub fn owner_generation(&self, owner: &str) -> Option<u64> {
        self.session()
            .owner_generations
            .get(owner)
            .map(|entry| entry.generation)
    }

    /// Stops accessing storage locations with the credentials issued for the owner,
    /// and forgets what is remembered about the owner.
    pub fn remove(&self, owner: &str) {
        let _ = self.remove_inner(owner, None);
    }

    /// Stops accessing storage locations with the credentials issued for `owner` only if
    /// `owner` is still at `expected_generation`. Returns `true` if the routes were removed
    /// (or if an overlay-only `Write` `NotIssued` generation was reverted), or `false` if a
    /// newer install or reuse superseded `expected_generation` or the owner was already removed.
    pub fn remove_if_generation(&self, owner: &str, expected_generation: u64) -> bool {
        self.remove_inner(owner, Some(expected_generation))
    }

    fn remove_inner(&self, owner: &str, expected_generation: Option<u64>) -> bool {
        let mut session = self.session();
        if let Some(expected) = expected_generation {
            let Some(current) = session.owner_generations.get(owner).copied() else {
                return false;
            };
            if current.generation != expected {
                return false;
            }
            if current.write_not_issued_overlay_only {
                let stores = read_unpoisoned(&self.stores);
                let version = session.version.saturating_add(1);
                let mut reverted_any = false;
                for ((route_owner, _), route) in &mut session.routes {
                    if route_owner != owner || route.write_not_issued.is_none() {
                        continue;
                    }
                    if let (Some((write, write_multipart)), Some(store), Ok(prefix)) = (
                        route.vended_write.as_ref(),
                        stores.get_by_url(&route.location),
                        Self::prefix(&route.location),
                    ) && store.restore_vended_write(
                        &prefix,
                        owner,
                        Arc::clone(write),
                        write_multipart.clone(),
                    ) {
                        route.write_not_issued = None;
                        route.write_not_issued_version = 0;
                        route.write_not_issued_expires_at = None;
                        route.version = version;
                        reverted_any = true;
                    }
                }
                if reverted_any {
                    session.version = version;
                    session.snapshot = None;
                    self.routes_version.store(version, Ordering::Release);
                    session.bump_owner_generation(owner, false);
                    self.clear_not_issued_state_for_access(owner, StorageAccess::ReadWrite);
                    return true;
                }
            }
        }
        session.owner_generations.remove(owner);
        let stores = read_unpoisoned(&self.stores);
        remove_owner_routes(&stores, owner);
        Self::record_owner_routes_locked(&mut session, &self.routes_version, owner, Vec::new());
        // Clear leaf locks while still holding `session` so a concurrent install for the
        // same owner cannot have its newer state wiped after `session` is dropped.
        self.clear_not_issued_state(owner);
        lock_unpoisoned(&self.storage_changed).remove(owner);
        true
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
            None,
        )
    }

    /// Accesses all given storage locations with the credentials issued for `owner`.
    ///
    /// When `owner` already has active vended routes for the exact same canonical
    /// prefixes and compatible storage kinds, cached credentials are updated in place
    /// without rebuilding driver object stores. If any active credential changed, the
    /// affected routes and [`Self::routes_version`] are bumped so workers fetch the
    /// rotated credentials; otherwise [`Self::routes_version`] is left unchanged.
    /// Otherwise all prior routes for `owner` are replaced atomically in a single
    /// version bump.
    pub fn install_all(
        &self,
        registry: &dyn ObjectStoreRegistry,
        owner: &str,
        entries: Vec<(Url, TableStorageCredentials, StorageCredentialFetch)>,
    ) -> DataFusionResult<()> {
        self.install_entries(registry, owner, entries, true, None)
    }

    /// Atomically installs a cold vended `Read` route paired with an ambient `Write`
    /// `NotIssued` overlay in a single version bump with
    /// `write_not_issued_overlay_only = false`, avoiding any transient unguarded vended-write window.
    pub fn install_read_with_write_not_issued(
        &self,
        registry: &dyn ObjectStoreRegistry,
        location: &Url,
        owner: &str,
        mut read_initial: TableStorageCredentials,
        fetch: StorageCredentialFetch,
        write_reason: &str,
    ) -> DataFusionResult<()> {
        read_initial.access = StorageAccess::Read;
        self.install_entries(
            registry,
            owner,
            vec![(location.clone(), read_initial, fetch)],
            false,
            Some(write_reason),
        )
    }

    fn prepare_install_entries(
        entries: Vec<(Url, TableStorageCredentials, StorageCredentialFetch)>,
    ) -> DataFusionResult<Vec<PreparedEntry>> {
        let mut prepared = Vec::with_capacity(entries.len());
        let mut place_indices: HashMap<CanonicalPlace, usize> = HashMap::new();
        for (location, initial, fetch) in entries {
            let prefix = Self::prefix(&location)?;
            if let Some(endpoint) = initial.credential.s3_endpoint()
                && !endpoint.url.is_empty()
            {
                validate_s3_endpoint_url(&endpoint.url)?;
            }
            let place = Self::canonical_place(&location);
            let entry = PreparedEntry {
                location,
                prefix,
                place: place.clone(),
                initial,
                fetch,
            };
            if let Some(&idx) = place_indices.get(&place) {
                if let Some(slot) = prepared.get_mut(idx) {
                    *slot = entry;
                }
            } else {
                place_indices.insert(place, prepared.len());
                prepared.push(entry);
            }
        }
        Ok(prepared)
    }

    fn wrap_storage_changed_fetch(
        &self,
        owner: &str,
        kind: StorageCredential,
        fetch: StorageCredentialFetch,
        credentials: Weak<SessionCredentials>,
    ) -> StorageCredentialFetch {
        let owner = owner.to_string();
        let changed = Arc::clone(&self.storage_changed);
        Arc::new(move |access| {
            let fetched = fetch(access);
            let (kind, owner, changed, credentials) = (
                kind.clone(),
                owner.clone(),
                Arc::clone(&changed),
                Weak::clone(&credentials),
            );
            Box::pin(async move {
                let fetched_credentials = fetched.await?;
                if fetched_credentials.credential.is_for_storage_of(&kind) {
                    return Ok(fetched_credentials);
                }
                if let Some(session_creds) = credentials.upgrade() {
                    session_creds.read.cache_state().mark_invalidated();
                }
                lock_unpoisoned(&changed).insert(owner);
                Err(
                    "the catalog issued a storage credential for another storage than \
                     before, which is used when the table is next used"
                        .to_string(),
                )
            })
        })
    }

    fn make_credential_change_hook(
        session_weak: Weak<Mutex<SessionRoutes>>,
        routes_version_weak: Weak<AtomicU64>,
        session_key: SessionRouteKey,
        expected_creds_weak: Weak<SessionCredentials>,
    ) -> CredentialChangeCallback {
        Arc::new(move || {
            let (Some(session_lock), Some(routes_version), Some(expected_creds)) = (
                session_weak.upgrade(),
                routes_version_weak.upgrade(),
                expected_creds_weak.upgrade(),
            ) else {
                return;
            };
            let mut session = lock_unpoisoned(&session_lock);
            let is_current_route = session.routes.get(&session_key).is_some_and(|route| {
                route
                    .credentials
                    .as_ref()
                    .is_some_and(|creds| Arc::ptr_eq(creds, &expected_creds))
            });
            if !is_current_route {
                return;
            }
            let version = session.version.saturating_add(1);
            if let Some(route) = session.routes.get_mut(&session_key) {
                route.version = version;
            }
            session.version = version;
            session.snapshot = None;
            routes_version.store(version, Ordering::Release);
        })
    }

    fn is_not_issued_active(
        &self,
        store: &PrefixRoutingObjectStore,
        prefix: &Path,
        owner: &str,
        access: StorageAccess,
        expires_at: Option<tokio::time::Instant>,
        now: tokio::time::Instant,
    ) -> bool {
        if store.not_issued_failed(prefix, owner, access) {
            return false;
        }
        if let Some(until) = expires_at {
            return until > now;
        }
        // Fallback for TTL-less routes (e.g. direct `install_not_issued` without `set_not_issued`):
        // scan owner-wide negative-cache entries for `access`.
        let not_issued = lock_unpoisoned(&self.not_issued);
        let mut found = false;
        for (((entry_owner, _), entry_access), until) in not_issued.iter() {
            if entry_owner == owner && *entry_access == access {
                found = true;
                if *until > now {
                    return true;
                }
            }
        }
        !found
    }

    fn try_reuse_compatible_routes(&self, owner: &str, prepared: &[PreparedEntry]) -> bool {
        let mut session = self.session();
        let stores = read_unpoisoned(&self.stores);
        if lock_unpoisoned(&self.storage_changed).contains(owner) {
            return false;
        }
        let existing_count = session
            .routes
            .keys()
            .filter(|(route_owner, _)| route_owner == owner)
            .count();
        if existing_count != prepared.len() {
            return false;
        }
        let owner_key = owner.to_string();
        let compatible = prepared.iter().all(|entry| {
            let key = (owner_key.clone(), entry.place.clone());
            let Some(route) = session.routes.get(&key) else {
                return false;
            };
            if route.read_not_issued.is_some()
                || route.credentials.is_none()
                || !route
                    .kind
                    .as_ref()
                    .is_some_and(|k| k.is_for_storage_of(&entry.initial.credential))
            {
                return false;
            }
            if route
                .credentials
                .as_ref()
                .is_some_and(|creds| creds.read.cache_state().is_invalidated())
            {
                return false;
            }
            let Some(store) = stores.get_by_url(&entry.location) else {
                return false;
            };
            if !store.is_active_read_route(&entry.prefix, owner) {
                return false;
            }
            if route.write_not_issued.is_some() {
                route.vended_write.is_some()
            } else {
                store.is_active_write_route(&entry.prefix, owner)
            }
        });
        if !compatible {
            return false;
        }

        let mut updated_entries = Vec::with_capacity(prepared.len());
        for entry in prepared {
            let key = (owner_key.clone(), entry.place.clone());
            let Some(route) = session.routes.get(&key) else {
                return false;
            };
            let Some(credentials) = route.credentials.as_ref() else {
                return false;
            };
            let cred_changed = credentials.update_initial(entry.initial.clone());
            let wrapped_fetch = self.wrap_storage_changed_fetch(
                owner,
                entry.initial.credential.clone(),
                Arc::clone(&entry.fetch),
                Arc::downgrade(credentials),
            );
            credentials.set_fetch(wrapped_fetch);
            updated_entries.push((key, cred_changed));
        }

        let now = tokio::time::Instant::now();
        let mut changed_keys = Vec::new();
        let mut any_write_not_issued_remaining = false;

        for (entry, (key, cred_changed)) in prepared.iter().zip(updated_entries) {
            let Some(store) = stores.get_by_url(&entry.location) else {
                continue;
            };
            let Some(route) = session.routes.get_mut(&key) else {
                continue;
            };

            if route.write_not_issued.is_some() {
                let should_restore_write = entry.initial.access == StorageAccess::ReadWrite
                    || !self.is_not_issued_active(
                        store,
                        &entry.prefix,
                        owner,
                        StorageAccess::ReadWrite,
                        route.write_not_issued_expires_at,
                        now,
                    );
                if should_restore_write {
                    if let Some((write, write_multipart)) = route.vended_write.as_ref() {
                        store.restore_vended_write(
                            &entry.prefix,
                            owner,
                            Arc::clone(write),
                            write_multipart.clone(),
                        );
                    }
                    route.write_not_issued = None;
                    route.write_not_issued_version = 0;
                    route.write_not_issued_expires_at = None;
                    // Always bump `routes_version` when clearing a `write_not_issued` overlay
                    // so workers drop it, even if the credential key material matches.
                    changed_keys.push(key);
                } else {
                    any_write_not_issued_remaining = true;
                    if cred_changed {
                        changed_keys.push(key);
                    }
                }
            } else if cred_changed {
                changed_keys.push(key);
            }
        }

        if !changed_keys.is_empty() {
            let version = session.version.saturating_add(1);
            for key in changed_keys {
                if let Some(route) = session.routes.get_mut(&key) {
                    route.version = version;
                }
            }
            session.version = version;
            session.snapshot = None;
            self.routes_version.store(version, Ordering::Release);
        }
        session.bump_owner_generation(owner, false);
        if any_write_not_issued_remaining {
            self.clear_not_issued_state_for_access(owner, StorageAccess::Read);
        } else {
            self.clear_not_issued_state(owner);
        }
        true
    }

    fn build_driver_route(
        &self,
        owner: &str,
        entry: PreparedEntry,
    ) -> DataFusionResult<BuiltDriverRoute> {
        let PreparedEntry {
            location,
            prefix,
            place,
            initial,
            fetch,
        } = entry;
        let initial_access = initial.access;
        let kind = initial.credential.clone();
        // A credential that the catalog issued for writing is also the first credential
        // for writing, so that the catalog is not asked again before it expires.
        let initial_write = (initial.access == StorageAccess::ReadWrite).then(|| initial.clone());
        // The object stores and the workers of the session share this single driver-side
        // credential cache, which asks the catalog.
        let session_weak = Arc::downgrade(&self.session);
        let routes_version_weak = Arc::downgrade(&self.routes_version);
        let session_key = (owner.to_string(), place.clone());
        let credentials = Arc::new_cyclic(|weak_creds: &Weak<SessionCredentials>| {
            // An object store keeps sending its requests to the storage that it is created
            // for, so a credential for another storage (e.g. after the endpoint of the
            // storage changed in the catalog) is not given to it.
            let fetch = self.wrap_storage_changed_fetch(
                owner,
                kind.clone(),
                fetch,
                Weak::clone(weak_creds),
            );
            let on_change = Self::make_credential_change_hook(
                session_weak,
                routes_version_weak,
                session_key,
                Weak::clone(weak_creds),
            );
            SessionCredentials {
                read: VendedCredentialProvider::new_storage(
                    StorageAccess::Read,
                    Some(initial.clone()),
                    Arc::clone(&fetch),
                    Some(Arc::clone(&on_change)),
                ),
                write: VendedCredentialProvider::new_storage(
                    StorageAccess::ReadWrite,
                    initial_write,
                    fetch,
                    Some(on_change),
                ),
            }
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
                let fetch = session_fetch_callback(Arc::clone(&credentials));
                let read = factory(VendedStoreRequest {
                    location: &location,
                    access: StorageAccess::Read,
                    kind: &kind,
                    initial: Some(initial),
                    fetch: Arc::clone(&fetch),
                })?;
                // The object store for writing is created when the location is first written.
                let write_lazy = {
                    let factory = Arc::clone(factory);
                    let location = location.clone();
                    let kind = kind.clone();
                    let credentials = Arc::clone(&credentials);
                    Arc::new(LazyStorePair::new(move || {
                        let pair = factory(VendedStoreRequest {
                            location: &location,
                            access: StorageAccess::ReadWrite,
                            kind: &kind,
                            initial: credentials.current_credentials(StorageAccess::ReadWrite),
                            fetch: Arc::clone(&fetch),
                        })
                        .map(|store| (store, None));
                        async move { pair }
                    }))
                };
                (read, write_lazy as Arc<dyn ObjectStore>, None)
            }
        };
        Ok(BuiltDriverRoute {
            location,
            prefix,
            place,
            initial_access,
            kind,
            credentials,
            read,
            write,
            write_multipart,
        })
    }

    fn install_entries(
        &self,
        registry: &dyn ObjectStoreRegistry,
        owner: &str,
        entries: Vec<(Url, TableStorageCredentials, StorageCredentialFetch)>,
        reuse_if_compatible: bool,
        explicit_write_not_issued: Option<&str>,
    ) -> DataFusionResult<()> {
        if entries.is_empty() {
            return Ok(());
        }
        let prepared = Self::prepare_install_entries(entries)?;
        if reuse_if_compatible
            && explicit_write_not_issued.is_none()
            && self.try_reuse_compatible_routes(owner, &prepared)
        {
            return Ok(());
        }
        let built = prepared
            .into_iter()
            .map(|entry| self.build_driver_route(owner, entry))
            .collect::<DataFusionResult<Vec<_>>>()?;

        // Commit atomically under canonical `session -> stores` lock order.
        let mut session = self.session();
        let mut stores = write_unpoisoned(&self.stores);
        let mut pending = PendingRoutingStores::new();
        let mut resolved = Vec::with_capacity(built.len());
        for item in built {
            let routing_store = pending.resolve(
                self,
                &stores,
                registry,
                &item.location,
                item.write_multipart.is_some(),
            )?;
            resolved.push((item, routing_store));
        }

        // All fallible work succeeded; commit mutations without failing.
        pending.commit(self, &mut stores, registry);
        let had_storage_changed = lock_unpoisoned(&self.storage_changed).remove(owner);
        let all_read_only = resolved
            .iter()
            .all(|(item, _)| item.initial_access == StorageAccess::Read);

        // When upgrading a write-declined `NotIssued` route to a vended `Read` route via
        // `install(Read)`, preserve active `write_not_issued`
        // (and its existing `AtomicBool` handle and version so a tripped flag is never reset),
        // sharing that write overlay across all routes of `owner` (including out-of-root
        // locations such as `write.data.path` on another bucket).
        let now = tokio::time::Instant::now();
        let preserved_write: Option<(String, Arc<AtomicBool>, u64, Option<tokio::time::Instant>)> =
            if let Some(reason) = explicit_write_not_issued {
                let pre_recorded_until = lock_unpoisoned(&self.not_issued)
                    .iter()
                    .filter(|(((entry_owner, _), entry_access), until)| {
                        entry_owner == owner
                            && *entry_access == StorageAccess::ReadWrite
                            && **until > now
                    })
                    .map(|(_, until)| *until)
                    .max();
                Some((
                    reason.to_string(),
                    Arc::new(AtomicBool::new(false)),
                    0,
                    pre_recorded_until,
                ))
            } else if !had_storage_changed && all_read_only {
                resolved.iter().find_map(|(item, routing_store)| {
                    let key = (owner.to_string(), item.place.clone());
                    let matched = session
                        .routes
                        .get(&key)
                        .and_then(|route| {
                            route.write_not_issued.as_ref().map(|reason| {
                                (
                                    item.prefix.clone(),
                                    reason.clone(),
                                    route.write_not_issued_version,
                                    route.write_not_issued_expires_at,
                                )
                            })
                        })
                        .or_else(|| {
                            session
                                .routes
                                .iter()
                                .filter(|((route_owner, route_place), route)| {
                                    route_owner == owner
                                        && route_place.0 == item.place.0
                                        && route_place.1 == item.place.1
                                        && route.write_not_issued.is_some()
                                })
                                .find_map(|(_, route)| {
                                    let route_prefix = Self::prefix(&route.location).ok()?;
                                    if item.prefix.prefix_matches(&route_prefix) {
                                        route.write_not_issued.as_ref().map(|reason| {
                                            (
                                                route_prefix,
                                                reason.clone(),
                                                route.write_not_issued_version,
                                                route.write_not_issued_expires_at,
                                            )
                                        })
                                    } else {
                                        None
                                    }
                                })
                        });
                    let (matched_prefix, existing_reason, existing_version, existing_expires_at) =
                        matched?;
                    if !self.is_not_issued_active(
                        routing_store,
                        &matched_prefix,
                        owner,
                        StorageAccess::ReadWrite,
                        existing_expires_at,
                        now,
                    ) {
                        return None;
                    }
                    let failed = routing_store
                        .write_not_issued_failed_handle(&matched_prefix, owner)
                        .unwrap_or_else(|| Arc::new(AtomicBool::new(false)));
                    Some((
                        existing_reason,
                        failed,
                        existing_version,
                        existing_expires_at,
                    ))
                })
            } else {
                None
            };

        remove_owner_routes(&stores, owner);

        let preserved_any_write = preserved_write.is_some();
        let mut session_routes = Vec::with_capacity(resolved.len());
        for (item, routing_store) in resolved {
            let vended_write = Some((Arc::clone(&item.write), item.write_multipart.clone()));
            let read_cache_state = Some(item.credentials.read.cache_state());
            let (write_not_issued, write_not_issued_version, write_not_issued_expires_at) =
                match &preserved_write {
                    Some((reason, failed, write_version, write_expires_at)) => {
                        routing_store.set_route_with_write_not_issued(
                            item.prefix,
                            owner,
                            item.read,
                            read_cache_state,
                            reason,
                            Arc::clone(failed),
                        );
                        (Some(reason.clone()), *write_version, *write_expires_at)
                    }
                    None => {
                        routing_store.set_route_with_multipart(
                            item.prefix,
                            owner,
                            item.read,
                            read_cache_state,
                            item.write,
                            item.write_multipart,
                        );
                        (None, 0, None)
                    }
                };
            session_routes.push(SessionRoute {
                location: item.location,
                version: 0,
                read_not_issued: None,
                read_not_issued_version: 0,
                read_not_issued_expires_at: None,
                write_not_issued,
                write_not_issued_version,
                write_not_issued_expires_at,
                kind: Some(item.kind),
                credentials: Some(item.credentials),
                vended_write,
            });
        }
        Self::record_owner_routes_locked(&mut session, &self.routes_version, owner, session_routes);
        session.bump_owner_generation(owner, false);
        if preserved_any_write {
            self.clear_not_issued_state_for_access(owner, StorageAccess::Read);
        } else {
            self.clear_not_issued_state(owner);
        }
        Ok(())
    }

    /// Keeps accessing the storage location with the object store of the environment
    /// for `access` after the catalog refused or failed to issue credentials for `owner`,
    /// preserving any active vended or `NotIssued` opposite-direction state.
    pub fn install_not_issued(
        &self,
        registry: &dyn ObjectStoreRegistry,
        location: &Url,
        owner: &str,
        access: StorageAccess,
        reason: &str,
    ) -> DataFusionResult<()> {
        let prefix = Self::prefix(location)?;
        let place = Self::canonical_place(location);
        let session_key = (owner.to_string(), place.clone());
        let mut session = self.session();
        let mut stores = write_unpoisoned(&self.stores);
        let had_storage_changed = lock_unpoisoned(&self.storage_changed).contains(owner);

        let now = tokio::time::Instant::now();
        if !had_storage_changed {
            match access {
                StorageAccess::ReadWrite => {
                    let matches_existing_vended =
                        session
                            .routes
                            .iter()
                            .any(|((route_owner, route_place), route)| {
                                route_owner == owner
                                    && route.credentials.is_some()
                                    && (*route_place == place
                                        || (route_place.0 == place.0
                                            && route_place.1 == place.1
                                            && Self::prefix(&route.location).is_ok_and(
                                                |route_prefix| {
                                                    route_prefix.prefix_matches(&prefix)
                                                        || prefix.prefix_matches(&route_prefix)
                                                },
                                            )))
                            });
                    if matches_existing_vended {
                        // Overlay `Write` `NotIssued` onto all active vended routes of `owner`,
                        // sharing one `failed` atomic without touching warm vended `Read` stores
                        // or `storage_changed`.
                        let pre_recorded_until = lock_unpoisoned(&self.not_issued)
                            .get(&(session_key.clone(), StorageAccess::ReadWrite))
                            .copied()
                            .filter(|until| *until > now);
                        let write_failed = Arc::new(AtomicBool::new(false));
                        let version = session.version.saturating_add(1);
                        let mut overlaid_any = false;
                        for ((route_owner, _), route) in &mut session.routes {
                            if route_owner != owner || route.credentials.is_none() {
                                continue;
                            }
                            if let (Some(store), Ok(route_prefix)) = (
                                stores.get(&Self::key(&route.location)),
                                Self::prefix(&route.location),
                            ) && store.overlay_write_not_issued(
                                &route_prefix,
                                owner,
                                reason,
                                Arc::clone(&write_failed),
                            ) {
                                route.write_not_issued = Some(reason.to_string());
                                route.write_not_issued_version = version;
                                route.write_not_issued_expires_at = pre_recorded_until;
                                route.version = version;
                                overlaid_any = true;
                            }
                        }
                        if overlaid_any {
                            session.version = version;
                            session.snapshot = None;
                            self.routes_version.store(version, Ordering::Release);
                            session.bump_owner_generation(owner, true);
                            return Ok(());
                        }
                    }

                    // Preserve active `Read` `NotIssued` on the same location by overlaying
                    // `Write` `NotIssued` in place into a split `NotIssued` route.
                    let next_version = session.version.saturating_add(1);
                    if let Some(route) = session.routes.get_mut(&session_key)
                        && route.credentials.is_none()
                        && route.read_not_issued.is_some()
                        && let Some(store) = stores.get(&Self::key(&route.location))
                        && self.is_not_issued_active(
                            store,
                            &prefix,
                            owner,
                            StorageAccess::Read,
                            route.read_not_issued_expires_at,
                            now,
                        )
                        && store.overlay_write_not_issued(
                            &prefix,
                            owner,
                            reason,
                            Arc::new(AtomicBool::new(false)),
                        )
                    {
                        let pre_recorded_until = lock_unpoisoned(&self.not_issued)
                            .get(&(session_key, StorageAccess::ReadWrite))
                            .copied()
                            .filter(|until| *until > now);
                        route.write_not_issued = Some(reason.to_string());
                        route.write_not_issued_version = next_version;
                        route.write_not_issued_expires_at = pre_recorded_until;
                        route.version = next_version;
                        session.version = next_version;
                        session.snapshot = None;
                        self.routes_version.store(next_version, Ordering::Release);
                        session.bump_owner_generation(owner, false);
                        lock_unpoisoned(&self.storage_changed).remove(owner);
                        return Ok(());
                    }
                }
                StorageAccess::Read => {
                    // Preserve active `Write` `NotIssued` on the same location by overlaying
                    // `Read` `NotIssued` in place into a split `NotIssued` route.
                    let next_version = session.version.saturating_add(1);
                    if let Some(route) = session.routes.get_mut(&session_key)
                        && route.credentials.is_none()
                        && route.write_not_issued.is_some()
                        && let Some(store) = stores.get(&Self::key(&route.location))
                        && self.is_not_issued_active(
                            store,
                            &prefix,
                            owner,
                            StorageAccess::ReadWrite,
                            route.write_not_issued_expires_at,
                            now,
                        )
                        && store.overlay_read_not_issued(
                            &prefix,
                            owner,
                            reason,
                            Arc::new(AtomicBool::new(false)),
                        )
                    {
                        let pre_recorded_until = lock_unpoisoned(&self.not_issued)
                            .get(&(session_key, StorageAccess::Read))
                            .copied()
                            .filter(|until| *until > now);
                        route.read_not_issued = Some(reason.to_string());
                        route.read_not_issued_version = next_version;
                        route.read_not_issued_expires_at = pre_recorded_until;
                        route.version = next_version;
                        session.version = next_version;
                        session.snapshot = None;
                        self.routes_version.store(next_version, Ordering::Release);
                        session.bump_owner_generation(owner, false);
                        lock_unpoisoned(&self.storage_changed).remove(owner);
                        return Ok(());
                    }
                }
            }
        }

        // Cold route, stale single-direction `NotIssued`, moved location, `storage_changed`,
        // or a `Read` decline superseding an existing vended route.
        let mut pending = PendingRoutingStores::new();
        let routing_store = pending.resolve(self, &stores, registry, location, false)?;
        pending.commit(self, &mut stores, registry);
        lock_unpoisoned(&self.storage_changed).remove(owner);
        remove_owner_routes(&stores, owner);
        routing_store.set_not_issued_route(
            prefix,
            owner,
            access,
            reason,
            Arc::new(AtomicBool::new(false)),
        );
        // Clear any stale opposite-direction, old-location, or expired negative-cache entries
        // for `owner` while preserving a live pre-recorded `(session_key, access)` entry.
        let keep_key = (session_key, access);
        let pre_recorded_until = {
            let mut not_issued = lock_unpoisoned(&self.not_issued);
            not_issued.retain(|key, until| key.0.0 != owner || (key == &keep_key && *until > now));
            not_issued.get(&keep_key).copied()
        };
        let (
            read_not_issued,
            read_not_issued_expires_at,
            write_not_issued,
            write_not_issued_expires_at,
        ) = match access {
            StorageAccess::Read => (Some(reason.to_string()), pre_recorded_until, None, None),
            StorageAccess::ReadWrite => (None, None, Some(reason.to_string()), pre_recorded_until),
        };
        Self::record_owner_routes_locked(
            &mut session,
            &self.routes_version,
            owner,
            vec![SessionRoute {
                location: location.clone(),
                version: 0,
                read_not_issued,
                read_not_issued_version: 0,
                read_not_issued_expires_at,
                write_not_issued,
                write_not_issued_version: 0,
                write_not_issued_expires_at,
                kind: None,
                credentials: None,
                vended_write: None,
            }],
        );
        session.bump_owner_generation(owner, false);
        Ok(())
    }

    fn session(&self) -> MutexGuard<'_, SessionRoutes> {
        lock_unpoisoned(&self.session)
    }

    /// Replaces all routes of `owner` for the workers of the session in a single
    /// version bump, without evicting other owners that share the same canonical
    /// storage location.
    fn record_owner_routes_locked(
        session: &mut SessionRoutes,
        routes_version: &AtomicU64,
        owner: &str,
        routes: Vec<SessionRoute>,
    ) {
        let mut removed_any = false;
        session.routes.retain(|(route_owner, _), _| {
            if route_owner == owner {
                removed_any = true;
                false
            } else {
                true
            }
        });
        let version = session.version.saturating_add(1);
        let changed = if routes.is_empty() {
            removed_any
        } else {
            for mut route in routes {
                let key = (owner.to_string(), Self::canonical_place(&route.location));
                route.version = version;
                if route.read_not_issued.is_some() && route.read_not_issued_version == 0 {
                    route.read_not_issued_version = version;
                }
                if route.write_not_issued.is_some() && route.write_not_issued_version == 0 {
                    route.write_not_issued_version = version;
                }
                session.routes.insert(key, route);
            }
            true
        };
        if changed {
            session.version = version;
            session.snapshot = None;
            routes_version.store(version, Ordering::Release);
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
                    not_issued: route.wire_not_issued(),
                    write_not_issued: route.write_not_issued.clone(),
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
        if request.token.is_empty() || !same_token(&request.token, &self.token) {
            return Err(StorageCredentialsError::Denied);
        }
        let parsed = Url::parse(&request.location).ok();
        let credentials = {
            let session = self.session();
            let matched = parsed
                .as_ref()
                .and_then(|url| {
                    session
                        .routes
                        .get(&(request.owner.clone(), Self::canonical_place(url)))
                })
                .or_else(|| {
                    let req_url = parsed.as_ref()?;
                    let req_key = Self::key(req_url);
                    let req_path = Self::prefix(req_url).ok()?;
                    session
                        .routes
                        .iter()
                        .filter(|((owner, _), _)| owner == &request.owner)
                        .filter_map(|(_, route)| {
                            if Self::key(&route.location) != req_key {
                                return None;
                            }
                            let route_prefix = Self::prefix(&route.location).ok()?;
                            if !req_path.prefix_matches(&route_prefix) {
                                return None;
                            }
                            let len = route_prefix.parts().count();
                            Some((len, route.version, route))
                        })
                        .max_by_key(|(len, version, _)| (*len, *version))
                        .map(|(_, _, route)| route)
                });
            match matched {
                Some(route) => {
                    // Defense-in-depth: reject requests for a direction whose route is
                    // `NotIssued` (e.g. a stale worker requesting `ReadWrite` when writes are
                    // ambient-only) without calling the catalog.
                    match request.access {
                        StorageAccess::Read => {
                            if let Some(reason) = &route.read_not_issued {
                                return Err(StorageCredentialsError::Unavailable(reason.clone()));
                            }
                        }
                        StorageAccess::ReadWrite => {
                            if let Some(reason) = &route.write_not_issued {
                                return Err(StorageCredentialsError::Unavailable(reason.clone()));
                            }
                        }
                    }
                    route.credentials.clone()
                }
                None => None,
            }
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

    fn build_worker_route_action(
        &self,
        location: &Url,
        token: &Arc<[u8]>,
        route: &StorageRoute,
        fetch: &SessionStorageCredentialFetch,
    ) -> WorkerRouteAction {
        if let Some(read_reason) = &route.not_issued {
            if let Some(write_reason) = &route.write_not_issued {
                return WorkerRouteAction::SplitNotIssued {
                    read_reason: read_reason.clone(),
                    write_reason: write_reason.clone(),
                };
            }
            return WorkerRouteAction::NotIssued(read_reason.clone());
        }
        let fetch: StorageCredentialFetch = {
            let fetch = Arc::clone(fetch);
            let request = StorageCredentialsRequest {
                token: Arc::clone(token),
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
            read: VendedCredentialProvider::new_storage(
                StorageAccess::Read,
                None,
                Arc::clone(&fetch),
                None,
            ),
            write: VendedCredentialProvider::new_storage(
                StorageAccess::ReadWrite,
                None,
                fetch,
                None,
            ),
        });
        let read_cache_state = credentials.read.cache_state();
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
                        StoreFactory::Custom(factory) => {
                            let fetch =
                                worker_checked_fetch(Arc::clone(&credentials), kind.clone());
                            factory(VendedStoreRequest {
                                location: &location,
                                access,
                                kind: &kind,
                                initial: Some(initial),
                                fetch,
                            })
                            .map(|store| (store, None))
                        }
                    }
                }
            }))
        };
        let read_lazy = make_lazy(StorageAccess::Read);
        if let Some(write_reason) = &route.write_not_issued {
            return WorkerRouteAction::VendedReadWriteNotIssued {
                read: read_lazy as Arc<dyn ObjectStore>,
                read_cache_state,
                write_reason: write_reason.clone(),
            };
        }
        let write_lazy = make_lazy(StorageAccess::ReadWrite);
        let write_multipart = self
            .factory
            .supports_multipart()
            .then(|| Arc::clone(&write_lazy) as Arc<dyn MultipartStore>);
        WorkerRouteAction::Vended {
            read: read_lazy as Arc<dyn ObjectStore>,
            read_cache_state,
            write: write_lazy as Arc<dyn ObjectStore>,
            write_multipart,
        }
    }

    /// Accesses the storage locations in the same way as the session of the worker
    /// from now on, with the storage credentials that are fetched from the session
    /// when a location is first read or written, and before they expire.
    ///
    /// The worker follows the session whose routes it gets first. The routes with
    /// the token of another session or an empty token are rejected, so that they
    /// cannot stop the worker from following its session, and nothing changes if
    /// the worker has the routes of this or a later version. Rejected or failed
    /// routes change nothing.
    pub fn apply_routes(
        &self,
        registry: &dyn ObjectStoreRegistry,
        routes: &StorageRoutes,
        fetch: &SessionStorageCredentialFetch,
    ) -> DataFusionResult<()> {
        if routes.token.is_empty() {
            return Err(plan_datafusion_err!(
                "the storage routes have an empty session token"
            ));
        }
        // Hold `session` then `stores` in canonical lock order so that each version
        // is prepared and committed atomically.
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

        let mut stores = write_unpoisoned(&self.stores);
        let mut keep_keys: HashSet<SessionRouteKey> = HashSet::new();
        let mut removed_keys: Vec<SessionRouteKey> = Vec::new();
        for (key, existing) in &session.routes {
            let (owner, place) = key;
            let unchanged = prepared
                .iter()
                .any(|(x, _, _, x_place)| &x.owner == owner && x_place == place && existing.is(x));
            if unchanged {
                keep_keys.insert(key.clone());
            } else {
                removed_keys.push(key.clone());
            }
        }

        // Prepare every fallible routing-store lookup and credential provider BEFORE
        // mutating `session`, `stores`, or any `PrefixRoutingObjectStore`.
        let factory_supports_multipart = self.factory.supports_multipart();
        let mut pending = PendingRoutingStores::new();
        let mut seen_new_keys: HashSet<SessionRouteKey> = HashSet::new();
        let mut to_install: Vec<(BuiltWorkerRoute, Arc<PrefixRoutingObjectStore>)> = Vec::new();
        for (route, location, prefix, place) in prepared {
            let session_key = (route.owner.clone(), place);
            if keep_keys.contains(&session_key) || !seen_new_keys.insert(session_key.clone()) {
                continue;
            }
            let needs_multipart = route.not_issued.is_none()
                && route.write_not_issued.is_none()
                && factory_supports_multipart;
            let routing_store =
                pending.resolve(self, &stores, registry, &location, needs_multipart)?;
            let action = self.build_worker_route_action(&location, &token, route, fetch);
            to_install.push((
                BuiltWorkerRoute {
                    session_key,
                    location,
                    prefix,
                    owner: route.owner.clone(),
                    version: route.version,
                    read_not_issued: route.not_issued.clone(),
                    write_not_issued: route.write_not_issued.clone(),
                    action,
                },
                routing_store,
            ));
        }

        // All fallible operations succeeded; commit atomically without failing.
        pending.commit(self, &mut stores, registry);
        for key in removed_keys {
            if let Some(removed) = session.routes.remove(&key) {
                let (owner, _) = key;
                if let (Some(store), Ok(prefix)) = (
                    stores.get(&Self::key(&removed.location)),
                    Self::prefix(&removed.location),
                ) {
                    store.remove_route(&prefix, &owner);
                }
            }
        }
        for (item, routing_store) in to_install {
            match item.action {
                WorkerRouteAction::NotIssued(reason) => {
                    routing_store.set_not_issued_route(
                        item.prefix,
                        &item.owner,
                        StorageAccess::Read,
                        &reason,
                        Arc::new(AtomicBool::new(false)),
                    );
                }
                WorkerRouteAction::SplitNotIssued {
                    read_reason,
                    write_reason,
                } => {
                    routing_store.set_split_not_issued_route(
                        item.prefix,
                        &item.owner,
                        &read_reason,
                        Arc::new(AtomicBool::new(false)),
                        &write_reason,
                        Arc::new(AtomicBool::new(false)),
                    );
                }
                WorkerRouteAction::VendedReadWriteNotIssued {
                    read,
                    read_cache_state,
                    write_reason,
                } => {
                    routing_store.set_route_with_write_not_issued(
                        item.prefix,
                        &item.owner,
                        read,
                        Some(read_cache_state),
                        &write_reason,
                        Arc::new(AtomicBool::new(false)),
                    );
                }
                WorkerRouteAction::Vended {
                    read,
                    read_cache_state,
                    write,
                    write_multipart,
                } => {
                    routing_store.set_route_with_multipart(
                        item.prefix,
                        &item.owner,
                        read,
                        Some(read_cache_state),
                        write,
                        write_multipart,
                    );
                }
            }
            session.routes.insert(
                item.session_key,
                SessionRoute {
                    location: item.location,
                    version: item.version,
                    read_not_issued: item.read_not_issued,
                    read_not_issued_version: 0,
                    read_not_issued_expires_at: None,
                    write_not_issued: item.write_not_issued,
                    write_not_issued_version: 0,
                    write_not_issued_expires_at: None,
                    kind: None,
                    credentials: None,
                    vended_write: None,
                },
            );
        }
        session.version = routes.version;
        session.token = Some(token);
        self.routes_version.store(routes.version, Ordering::Release);
        Ok(())
    }

    fn resolve_default_store(
        &self,
        registry: &dyn ObjectStoreRegistry,
        location: &Url,
    ) -> DataFusionResult<StorePair> {
        if let Some(dynamic_registry) = &self.dynamic_registry {
            return dynamic_registry.get_store_with_multipart(location);
        }
        let store = match registry.get_store(location) {
            Ok(store) => store,
            Err(err) => {
                let canonical =
                    rewrite_url_scheme(location, &canonical_storage_scheme(location.scheme()));
                if let Some(canonical) = canonical.as_ref()
                    && let Ok(store) = registry.get_store(canonical)
                {
                    store
                } else if let Some(object_store_url) = canonical_object_store_url(location)
                    && canonical.as_ref() != Some(&object_store_url)
                {
                    registry.get_store(&object_store_url)?
                } else {
                    return Err(err);
                }
            }
        };
        Ok((store, None))
    }

    fn register_routing_store(
        &self,
        registry: &dyn ObjectStoreRegistry,
        location: &Url,
        store: &Arc<PrefixRoutingObjectStore>,
        multipart: Option<Arc<dyn MultipartStore>>,
    ) {
        if let Some(dynamic_registry) = &self.dynamic_registry {
            dynamic_registry.register_store_with_multipart(
                location,
                Arc::clone(store) as Arc<dyn ObjectStore>,
                multipart,
            );
            return;
        }
        registry.register_store(location, Arc::clone(store) as Arc<dyn ObjectStore>);
        let canonical = rewrite_url_scheme(location, &canonical_storage_scheme(location.scheme()));
        if let Some(canonical) = canonical.as_ref() {
            registry.register_store(canonical, Arc::clone(store) as Arc<dyn ObjectStore>);
        }
    }
}

fn remove_owner_routes(stores: &StoreMap, owner: &str) {
    for store in stores.values() {
        store.remove_routes(owner);
    }
}

fn session_fetch_callback(credentials: Arc<SessionCredentials>) -> StorageCredentialFetch {
    Arc::new(move |access| {
        let credentials = Arc::clone(&credentials);
        Box::pin(async move { credentials.get(access).await })
    })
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
                credentials.read.cache_state().mark_invalidated();
                Err("the storage credential is for another storage than before".to_string())
            }
        })
    })
}
