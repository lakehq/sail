// SPDX-License-Identifier: Apache-2.0

mod credentials;
mod routing;
#[cfg(test)]
mod tests;

use std::collections::{HashMap, HashSet};
use std::fmt;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, RwLock, RwLockReadGuard, RwLockWriteGuard};
use std::time::Duration;

use datafusion::execution::object_store::ObjectStoreRegistry;
use datafusion_common::{Result as DataFusionResult, plan_datafusion_err};
use futures::future::BoxFuture;
use log::warn;
use object_store::aws::{AwsCredential, AwsCredentialProvider};
use object_store::azure::{AzureCredential, AzureCredentialProvider, MicrosoftAzureBuilder};
use object_store::gcp::{GcpCredential, GcpCredentialProvider, GoogleCloudStorageBuilder};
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
    SessionCredentials, VendedCredentialAdapter, VendedCredentialProvider, credential_error,
};
use self::routing::{LazyStorePair, PrefixRoutingObjectStore, StorePair};
use crate::DynamicObjectStoreRegistry;
use crate::layers::lazy::LazyObjectStore;
use crate::layers::logging::LoggingObjectStore;
use crate::layers::multipart::RuntimeAwareMultipartStore;
use crate::layers::runtime::RuntimeAwareObjectStore;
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

type StoreKey = (String, String);
type CanonicalPlace = (String, String, String);
type SessionRouteKey = (String, CanonicalPlace);
type NotIssuedKey = (String, StoreKey, String, StorageAccess);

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
    /// Monotonic counter used to assign a unique install generation per owner.
    next_generation: u64,
    /// The latest install generation recorded for each owner.
    owner_generations: HashMap<String, u64>,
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
    fn bump_owner_generation(&mut self, owner: &str) -> u64 {
        let generation = self.next_generation.saturating_add(1);
        self.next_generation = generation;
        self.owner_generations.insert(owner.to_string(), generation);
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

fn canonical_url(location: &Url) -> Option<Url> {
    let scheme = location.scheme();
    let canonical = canonical_storage_scheme(scheme);
    if scheme == canonical.as_ref() {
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

pub type VendedStoreFactory =
    Arc<dyn Fn(VendedStoreRequest<'_>) -> Result<Arc<dyn ObjectStore>> + Send + Sync>;

type StorePairFactory = Arc<dyn Fn(VendedStoreRequest<'_>) -> Result<StorePair> + Send + Sync>;

enum StoreFactory {
    Default {
        runtime: RuntimeHandle,
        regions: Arc<BucketRegions>,
    },
    Custom {
        factory: StorePairFactory,
        supports_multipart: bool,
    },
}

impl StoreFactory {
    fn supports_multipart(&self) -> bool {
        match self {
            Self::Default { .. } => true,
            Self::Custom {
                supports_multipart, ..
            } => *supports_multipart,
        }
    }
}

fn lazy_store_pair(store: impl ObjectStore + MultipartStore) -> StorePair {
    let store = Arc::new(store);
    (store.clone(), Some(store))
}

fn apply_vended_azure_builder(
    builder: MicrosoftAzureBuilder,
    url: String,
    azure_provider: AzureCredentialProvider,
) -> MicrosoftAzureBuilder {
    builder
        .with_url(url)
        .with_credentials(azure_provider)
        .with_skip_signature(false)
}

fn apply_vended_gcs_builder(
    builder: GoogleCloudStorageBuilder,
    location: &Url,
    gcp_provider: GcpCredentialProvider,
) -> GoogleCloudStorageBuilder {
    let url = canonical_url(location)
        .unwrap_or_else(|| location.clone())
        .to_string();
    builder
        .with_url(url)
        .with_credentials(gcp_provider)
        .with_skip_signature(false)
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
                            apply_vended_azure_builder(
                                MicrosoftAzureBuilder::from_env(),
                                url,
                                azure_provider,
                            )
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
                    let location = location.clone();
                    lazy_store_pair(LazyObjectStore::new(move || {
                        let location = location.clone();
                        let gcp_provider = Arc::clone(&gcp_provider);
                        async move {
                            apply_vended_gcs_builder(
                                GoogleCloudStorageBuilder::from_env(),
                                &location,
                                gcp_provider,
                            )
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
    kind: StorageCredential,
    credentials: Arc<SessionCredentials>,
    read: Arc<dyn ObjectStore>,
    write: Arc<dyn ObjectStore>,
    write_multipart: Option<Arc<dyn MultipartStore>>,
}

enum WorkerRouteAction {
    NotIssued(String),
    Vended {
        read: Arc<dyn ObjectStore>,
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
    not_issued: Option<String>,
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
        stores: &HashMap<StoreKey, Arc<PrefixRoutingObjectStore>>,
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
        stores: &mut HashMap<StoreKey, Arc<PrefixRoutingObjectStore>>,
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

/// The object stores of a session that access table locations with the storage
/// credentials issued by catalogs.
///
/// The object stores are registered in the object store registry of the session,
/// so the credentials are not visible to other sessions.
///
/// Lock ordering: always acquire `session` before `stores` when both locks are held.
pub struct VendedObjectStores {
    factory: Arc<StoreFactory>,
    /// Concrete session registry used directly to preserve multipart upload support
    /// without going through the type-erased [`ObjectStoreRegistry`] trait.
    dynamic_registry: Option<Arc<DynamicObjectStoreRegistry>>,
    /// The object stores registered in the object store registry of the session,
    /// by canonical URL scheme and authority.
    stores: Mutex<HashMap<StoreKey, Arc<PrefixRoutingObjectStore>>>,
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
        let pair_factory: StorePairFactory = Arc::new(move |request| Ok((factory(request)?, None)));
        Self::with_store_factory(
            Arc::new(StoreFactory::Custom {
                factory: pair_factory,
                supports_multipart: false,
            }),
            None,
        )
    }

    #[cfg(test)]
    pub(crate) fn with_multipart_factory(factory: StorePairFactory) -> Self {
        Self::with_store_factory(
            Arc::new(StoreFactory::Custom {
                factory,
                supports_multipart: true,
            }),
            None,
        )
    }

    /// Binds this instance directly to `registry` so that routing stores preserve
    /// multipart upload support in `registry`.
    pub fn with_dynamic_registry(mut self, registry: Arc<DynamicObjectStoreRegistry>) -> Self {
        self.dynamic_registry = Some(registry);
        self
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
            factory,
            dynamic_registry,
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

    fn not_issued_key(location: &Url, owner: &str, access: StorageAccess) -> NotIssuedKey {
        let (scheme, authority, path) = Self::canonical_place(location);
        (owner.to_string(), (scheme, authority), path, access)
    }

    /// Whether the storage location is accessed with the credentials issued for the owner.
    pub fn contains(&self, location: &Url, owner: &str) -> bool {
        let Ok(prefix) = Self::prefix(location) else {
            return false;
        };
        if lock_unpoisoned(&self.storage_changed).contains(owner) {
            return false;
        }
        lock_unpoisoned(&self.stores)
            .get(&Self::key(location))
            .is_some_and(|store| store.is_active_route(&prefix, owner))
    }

    /// Whether the storage location is currently accessed with vended credentials
    /// issued for `owner` that already cover `access`.
    pub fn contains_access(&self, location: &Url, owner: &str, access: StorageAccess) -> bool {
        let Ok(prefix) = Self::prefix(location) else {
            return false;
        };
        if lock_unpoisoned(&self.storage_changed).contains(owner) {
            return false;
        }
        // Canonical lock order: acquire `session` before `stores`.
        let session = self.session();
        let place = Self::canonical_place(location);
        let has_access = session
            .routes
            .get(&(owner.to_string(), place))
            .is_some_and(|route| {
                route.not_issued.is_none()
                    && route
                        .credentials
                        .as_ref()
                        .is_some_and(|creds| creds.has_access(access))
            });
        if !has_access {
            return false;
        }
        lock_unpoisoned(&self.stores)
            .get(&Self::key(location))
            .is_some_and(|store| store.is_active_route(&prefix, owner))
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
        let mut not_issued = lock_unpoisoned(&self.not_issued);
        not_issued.retain(|_, until| *until > now);
        if let Some(until) = now.checked_add(duration) {
            not_issued.insert(Self::not_issued_key(location, owner, access), until);
        }
    }

    /// Whether it is remembered that no credentials are issued for the storage
    /// location, owner, and access level.
    ///
    /// It is forgotten once an access to the storage location with the credentials of
    /// the environment fails in a way that missing access can cause, so that the catalog
    /// is asked again when the table is next used.
    pub fn is_not_issued(&self, location: &Url, owner: &str, access: StorageAccess) -> bool {
        let remembered = lock_unpoisoned(&self.not_issued)
            .get(&Self::not_issued_key(location, owner, access))
            .is_some_and(|until| *until > tokio::time::Instant::now());
        if !remembered {
            return false;
        }
        let Ok(prefix) = Self::prefix(location) else {
            return true;
        };
        !lock_unpoisoned(&self.stores)
            .get(&Self::key(location))
            .is_some_and(|store| store.not_issued_failed(&prefix, owner))
    }

    /// Invalidates cached `not_issued` entries whose catalog refusal reason appears
    /// in a failed task error message (formatted as `({reason})` by `NotIssued`).
    ///
    /// In cluster mode, worker tasks execute against their own [`VendedObjectStores`]
    /// instance and cannot directly flip the driver's local `not_issued_failed` flag.
    /// Calling this on the driver when a task fails restores parity with local mode
    /// so the next statement asks the catalog again immediately.
    pub fn invalidate_not_issued_from_error(&self, error_message: &str) -> bool {
        if self.routes_version.load(Ordering::Acquire) == 0 || error_message.is_empty() {
            return false;
        }
        if lock_unpoisoned(&self.not_issued).is_empty() {
            return false;
        }
        let matched: Vec<SessionRouteKey> = {
            let session = self.session();
            session
                .routes
                .iter()
                .filter_map(|(key, route)| {
                    route
                        .not_issued
                        .as_deref()
                        .filter(|reason| error_contains_not_issued_reason(error_message, reason))
                        .map(|_| key.clone())
                })
                .collect()
        };
        if matched.is_empty() {
            return false;
        }
        let mut not_issued = lock_unpoisoned(&self.not_issued);
        let before = not_issued.len();
        not_issued.retain(|(owner, (scheme, authority), path, _), _| {
            !matched.iter().any(|(m_owner, (m_scheme, m_auth, m_path))| {
                m_owner == owner && m_scheme == scheme && m_auth == authority && m_path == path
            })
        });
        not_issued.len() < before
    }

    fn clear_not_issued_state(&self, owner: &str) {
        lock_unpoisoned(&self.not_issued).retain(|(x, _, _, _), _| x != owner);
        lock_unpoisoned(&self.reported_refused).remove(owner);
    }

    /// Returns the current install generation for `owner`, if any routes are installed.
    pub fn owner_generation(&self, owner: &str) -> Option<u64> {
        self.session().owner_generations.get(owner).copied()
    }

    /// Stops accessing storage locations with the credentials issued for the owner,
    /// and forgets what is remembered about the owner.
    pub fn remove(&self, owner: &str) {
        {
            let mut session = self.session();
            let stores = lock_unpoisoned(&self.stores);
            session.owner_generations.remove(owner);
            remove_owner_routes(&stores, owner);
            Self::record_owner_routes_locked(&mut session, &self.routes_version, owner, Vec::new());
        }
        self.clear_not_issued_state(owner);
        lock_unpoisoned(&self.storage_changed).remove(owner);
    }

    /// Stops accessing storage locations with the credentials issued for `owner` only if
    /// `owner` is still at `expected_generation`. Returns `true` if the routes were removed,
    /// or `false` if a newer install or reuse superseded `expected_generation` or the owner
    /// was already removed.
    pub fn remove_if_generation(&self, owner: &str, expected_generation: u64) -> bool {
        {
            let mut session = self.session();
            if session.owner_generations.get(owner).copied() != Some(expected_generation) {
                return false;
            }
            session.owner_generations.remove(owner);
            let stores = lock_unpoisoned(&self.stores);
            remove_owner_routes(&stores, owner);
            Self::record_owner_routes_locked(&mut session, &self.routes_version, owner, Vec::new());
        }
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
        self.install_entries(registry, owner, entries, true)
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

    fn try_reuse_compatible_routes(&self, owner: &str, prepared: &[PreparedEntry]) -> bool {
        if lock_unpoisoned(&self.storage_changed).contains(owner) {
            return false;
        }
        let mut session = self.session();
        let existing_count = session
            .routes
            .keys()
            .filter(|(route_owner, _)| route_owner == owner)
            .count();
        if existing_count != prepared.len() {
            return false;
        }
        let owner_key = owner.to_string();
        let stores = lock_unpoisoned(&self.stores);
        let compatible = prepared.iter().all(|entry| {
            session
                .routes
                .get(&(owner_key.clone(), entry.place.clone()))
                .is_some_and(|route| {
                    route.not_issued.is_none()
                        && route.credentials.is_some()
                        && route
                            .kind
                            .as_ref()
                            .is_some_and(|k| k.is_for_storage_of(&entry.initial.credential))
                })
                && stores
                    .get(&Self::key(&entry.location))
                    .is_some_and(|store| store.is_active_route(&entry.prefix, owner))
        });
        if !compatible {
            return false;
        }
        drop(stores);
        let mut changed_keys = Vec::new();
        for entry in prepared {
            let key = (owner_key.clone(), entry.place.clone());
            if let Some(credentials) = session
                .routes
                .get(&key)
                .and_then(|route| route.credentials.as_ref())
                && credentials.update_initial(entry.initial.clone())
            {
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
        session.bump_owner_generation(owner);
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
            place: _,
            initial,
            fetch,
        } = entry;
        let kind = initial.credential.clone();
        // An object store keeps sending its requests to the storage that it is created
        // for, so a credential for another storage (e.g. after the endpoint of the
        // storage changed in the catalog) is not given to it.
        let fetch: StorageCredentialFetch = {
            let (kind, owner) = (kind.clone(), owner.to_string());
            let changed = Arc::clone(&self.storage_changed);
            Arc::new(move |access| {
                let fetched = fetch(access);
                let (kind, owner, changed) = (kind.clone(), owner.clone(), Arc::clone(&changed));
                Box::pin(async move {
                    let credentials = fetched.await?;
                    if credentials.credential.is_for_storage_of(&kind) {
                        return Ok(credentials);
                    }
                    lock_unpoisoned(&changed).insert(owner);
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
        let initial_write = (initial.access == StorageAccess::ReadWrite).then(|| initial.clone());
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
                initial_write,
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
            StoreFactory::Custom {
                factory,
                supports_multipart,
            } => {
                let fetch = session_fetch_callback(Arc::clone(&credentials));
                let (read, _) = factory(VendedStoreRequest {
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
                        });
                        async move { pair }
                    }))
                };
                let write_multipart =
                    supports_multipart.then(|| Arc::clone(&write_lazy) as Arc<dyn MultipartStore>);
                (read, write_lazy as Arc<dyn ObjectStore>, write_multipart)
            }
        };
        Ok(BuiltDriverRoute {
            location,
            prefix,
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
    ) -> DataFusionResult<()> {
        if entries.is_empty() {
            return Ok(());
        }
        let prepared = Self::prepare_install_entries(entries)?;
        if reuse_if_compatible && self.try_reuse_compatible_routes(owner, &prepared) {
            self.clear_not_issued_state(owner);
            return Ok(());
        }
        let built = prepared
            .into_iter()
            .map(|entry| self.build_driver_route(owner, entry))
            .collect::<DataFusionResult<Vec<_>>>()?;

        // Commit atomically under canonical `session -> stores` lock order.
        let mut session = self.session();
        let mut stores = lock_unpoisoned(&self.stores);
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
        lock_unpoisoned(&self.storage_changed).remove(owner);
        remove_owner_routes(&stores, owner);

        let mut session_routes = Vec::with_capacity(resolved.len());
        for (item, routing_store) in resolved {
            routing_store.set_route_with_multipart(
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
        Self::record_owner_routes_locked(&mut session, &self.routes_version, owner, session_routes);
        session.bump_owner_generation(owner);
        drop(stores);
        drop(session);
        self.clear_not_issued_state(owner);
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
        let mut session = self.session();
        let mut stores = lock_unpoisoned(&self.stores);
        let mut pending = PendingRoutingStores::new();
        let routing_store = pending.resolve(self, &stores, registry, location, false)?;

        pending.commit(self, &mut stores, registry);
        lock_unpoisoned(&self.storage_changed).remove(owner);
        remove_owner_routes(&stores, owner);
        routing_store.set_not_issued_route(prefix, owner, reason);
        Self::record_owner_routes_locked(
            &mut session,
            &self.routes_version,
            owner,
            vec![SessionRoute {
                location: location.clone(),
                version: 0,
                not_issued: Some(reason.to_string()),
                kind: None,
                credentials: None,
            }],
        );
        session.bump_owner_generation(owner);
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

    fn build_worker_route_action(
        &self,
        location: &Url,
        token: &Arc<[u8]>,
        route: &StorageRoute,
        fetch: &SessionStorageCredentialFetch,
    ) -> DataFusionResult<WorkerRouteAction> {
        if let Some(reason) = &route.not_issued {
            return Ok(WorkerRouteAction::NotIssued(reason.clone()));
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
            read: VendedCredentialProvider::try_new(StorageAccess::Read, None, Arc::clone(&fetch))?,
            write: VendedCredentialProvider::try_new(StorageAccess::ReadWrite, None, fetch)?,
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
                        StoreFactory::Custom { factory, .. } => {
                            let fetch =
                                worker_checked_fetch(Arc::clone(&credentials), kind.clone());
                            factory(VendedStoreRequest {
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
        let write_multipart = self
            .factory
            .supports_multipart()
            .then(|| Arc::clone(&write_lazy) as Arc<dyn MultipartStore>);
        Ok(WorkerRouteAction::Vended {
            read: read_lazy as Arc<dyn ObjectStore>,
            write: write_lazy as Arc<dyn ObjectStore>,
            write_multipart,
        })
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

        let mut stores = lock_unpoisoned(&self.stores);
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
            let needs_multipart = route.not_issued.is_none() && factory_supports_multipart;
            let routing_store =
                pending.resolve(self, &stores, registry, &location, needs_multipart)?;
            let action = self.build_worker_route_action(&location, &token, route, fetch)?;
            to_install.push((
                BuiltWorkerRoute {
                    session_key,
                    location,
                    prefix,
                    owner: route.owner.clone(),
                    version: route.version,
                    not_issued: route.not_issued.clone(),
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
                    routing_store.set_not_issued_route(item.prefix, &item.owner, &reason);
                }
                WorkerRouteAction::Vended {
                    read,
                    write,
                    write_multipart,
                } => {
                    routing_store.set_route_with_multipart(
                        item.prefix,
                        &item.owner,
                        read,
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
                    not_issued: item.not_issued,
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
                if let Some(canonical) = canonical_url(location) {
                    registry.get_store(&canonical)?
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
        if let Some(canonical) = canonical_url(location) {
            registry.register_store(&canonical, Arc::clone(store) as Arc<dyn ObjectStore>);
        }
    }
}

fn remove_owner_routes(stores: &HashMap<StoreKey, Arc<PrefixRoutingObjectStore>>, owner: &str) {
    for store in stores.values() {
        store.remove_routes(owner);
    }
}

fn error_contains_not_issued_reason(error_message: &str, reason: &str) -> bool {
    if reason.is_empty() {
        return false;
    }
    let bytes = error_message.as_bytes();
    let verbatim = error_message.match_indices(reason).any(|(idx, _)| {
        idx.checked_sub(1).and_then(|i| bytes.get(i)) == Some(&b'(')
            && idx.checked_add(reason.len()).and_then(|end| bytes.get(end)) == Some(&b')')
    });
    if verbatim {
        return true;
    }
    // Task status messages are head+tail truncated with `[truncated]` when they exceed
    // 4 KiB. Match a truncated `({reason})` when both its leading prefix and trailing
    // suffix appear in order around a `[truncated]` marker.
    const TRUNCATED_MARKER: &str = "[truncated]";
    const TRUNCATED_REASON_MIN_BYTES: usize = 64;
    const TRUNCATED_EDGE_BYTES: usize = 200;
    if reason.len() < TRUNCATED_REASON_MIN_BYTES || !error_message.contains(TRUNCATED_MARKER) {
        return false;
    }
    let edge_len = TRUNCATED_EDGE_BYTES.min(reason.len() / 2);
    let prefix_end = reason.floor_char_boundary(edge_len);
    let suffix_start = reason.ceil_char_boundary(reason.len().saturating_sub(edge_len));
    let (Some(prefix), Some(suffix)) = (reason.get(..prefix_end), reason.get(suffix_start..))
    else {
        return false;
    };
    if prefix.is_empty() || suffix.is_empty() {
        return false;
    }
    let prefix_end_pos = error_message.match_indices(prefix).find_map(|(idx, _)| {
        (idx.checked_sub(1).and_then(|i| bytes.get(i)) == Some(&b'('))
            .then(|| idx.checked_add(prefix.len()))
            .flatten()
    });
    let suffix_start_pos = error_message.rmatch_indices(suffix).find_map(|(idx, _)| {
        (idx.checked_add(suffix.len()).and_then(|end| bytes.get(end)) == Some(&b')')).then_some(idx)
    });
    match (prefix_end_pos, suffix_start_pos) {
        (Some(start), Some(end)) if start <= end => error_message
            .get(start..end)
            .is_some_and(|mid| mid.contains(TRUNCATED_MARKER)),
        _ => false,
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
                Err("the storage credential is for another storage than before".to_string())
            }
        })
    })
}
