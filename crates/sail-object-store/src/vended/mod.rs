// SPDX-License-Identifier: Apache-2.0

mod azure_sas;
mod builders;
mod credentials;
mod routing;
mod state;
#[cfg(test)]
mod tests;
mod types;
mod worker;

use std::collections::HashSet;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, RwLock, RwLockReadGuard, RwLockWriteGuard};
use std::time::Duration;

use datafusion::execution::object_store::ObjectStoreRegistry;
use datafusion_common::Result as DataFusionResult;
use log::warn;
use object_store::ObjectStore;
use object_store::path::Path;
use sail_common::runtime::RuntimeHandle;
use sail_common_datafusion::catalog::{StorageAccess, TableStorageCredentials};
use sail_common_datafusion::extension::SessionExtension;
use url::Url;

use self::builders::StoreFactory;
use self::credentials::PolicyChangeCallback;
pub(crate) use self::routing::PrefixRoutingObjectStore;
pub use self::routing::{
    ColdReadRouteToken, DescendantReadChild, RouteCachePolicy, RouteCacheScope, RouteReadToken,
};
use self::state::{SessionRoutes, StoreMap};
pub use self::types::*;
use crate::s3::BucketRegions;
use crate::{DynamicObjectStoreRegistry, StoreWithMultipart};

fn lock_unpoisoned<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(|e| e.into_inner())
}

fn read_unpoisoned<T>(lock: &RwLock<T>) -> RwLockReadGuard<'_, T> {
    lock.read().unwrap_or_else(|e| e.into_inner())
}

fn write_unpoisoned<T>(lock: &RwLock<T>) -> RwLockWriteGuard<'_, T> {
    lock.write().unwrap_or_else(|e| e.into_inner())
}

static NEXT_INSTANCE_ID: AtomicU64 = AtomicU64::new(1);

/// The object stores of a session that access table locations with the storage
/// credentials issued by catalogs.
///
/// The object stores are registered in the bound [`VendedRegistryTarget`] of the
/// session, so the credentials are not visible to other sessions.
///
/// Lock ordering: always acquire `session` -> `stores` -> single leaf lock
/// (`storage_changed`, `reported_refused`) or `stores` -> `store.routes`.
pub struct VendedObjectStores {
    instance_id: u64,
    factory: Arc<StoreFactory>,
    registry: VendedRegistryTarget,
    /// The object stores registered in the object store registry of the session,
    /// by canonical URL scheme and authority.
    stores: RwLock<StoreMap>,
    /// The owners for which a refusal to issue credentials is reported.
    reported_refused: Mutex<HashSet<TableOwnerKey>>,
    /// The owners for which the catalog issued a credential for another storage than
    /// the storage of the object stores of the owner, which are replaced when the
    /// table is next used.
    storage_changed: Arc<Mutex<HashSet<TableOwnerKey>>>,
    /// What the workers of the session need to access the storage locations in the
    /// same way as the session.
    session: Arc<Mutex<SessionRoutes>>,
    /// Lock-free mirror of `session.version` so hot paths avoid locking `session`
    /// when no routes exist or no newer version is available.
    routes_version: Arc<AtomicU64>,
    /// Odd/even cache-policy transition sequence: odd while a mutation to
    /// `SessionRoutes` is in flight, even when quiescent, and incremented by `+2`
    /// on every lock-free credential or `NotIssued` cache-affecting state change.
    policy_version: Arc<AtomicU64>,
    /// A random value that the workers of the session get with the routes.
    token: Arc<[u8]>,
}

impl SessionExtension for VendedObjectStores {
    fn name() -> &'static str {
        "vended object stores"
    }
}

impl VendedObjectStores {
    /// Creates the object stores of a session bound to `target` using the default
    /// cloud object store factory.
    pub fn new(runtime: RuntimeHandle, target: VendedRegistryTarget) -> Self {
        // The region of a bucket is discovered once for all tables in the bucket.
        let regions = Arc::new(BucketRegions::default());
        Self::with_store_factory(Arc::new(StoreFactory::Default { runtime, regions }), target)
    }

    /// Creates the object stores of a session bound to `target` using a custom
    /// [`VendedStoreFactory`].
    pub fn with_factory(target: VendedRegistryTarget, factory: VendedStoreFactory) -> Self {
        Self::with_store_factory(Arc::new(StoreFactory::Custom(factory)), target)
    }

    fn with_store_factory(factory: Arc<StoreFactory>, registry: VendedRegistryTarget) -> Self {
        Self {
            instance_id: NEXT_INSTANCE_ID.fetch_add(1, Ordering::Relaxed),
            factory,
            registry,
            stores: RwLock::new(StoreMap::default()),
            reported_refused: Mutex::new(HashSet::new()),
            storage_changed: Arc::default(),
            session: Arc::new(Mutex::new(SessionRoutes::default())),
            routes_version: Arc::new(AtomicU64::new(0)),
            policy_version: Arc::new(AtomicU64::new(0)),
            token: Arc::from(rand::random::<[u8; 32]>()),
        }
    }

    /// Returns the bound [`DynamicObjectStoreRegistry`] when this instance targets one.
    pub(crate) fn dynamic_registry(&self) -> Option<&Arc<DynamicObjectStoreRegistry>> {
        self.registry.as_dynamic()
    }

    /// Returns whether `self` is bound to `registry`.
    fn is_bound_to_registry(&self, registry: &dyn ObjectStoreRegistry) -> bool {
        std::ptr::addr_eq(
            std::ptr::from_ref(self.registry.as_registry()),
            std::ptr::from_ref(registry),
        )
    }

    /// If `store` is a [`PrefixRoutingObjectStore`] installed by `self` into `registry`,
    /// returns its ambient default store and multipart interface instead.
    pub(crate) fn unwrap_routing_store(
        &self,
        registry: &dyn ObjectStoreRegistry,
        matched_url: &Url,
        store: &Arc<dyn ObjectStore>,
    ) -> Option<StoreWithMultipart> {
        if !self.is_bound_to_registry(registry) {
            return None;
        }
        let stores = read_unpoisoned(&self.stores);
        let store_ptr = Arc::as_ptr(store);
        let matches_store = |routing: &&Arc<PrefixRoutingObjectStore>| {
            std::ptr::addr_eq(Arc::as_ptr(*routing), store_ptr)
        };
        let routing = stores
            .get_by_url(matched_url)
            .filter(matches_store)
            .or_else(|| stores.values().find(matches_store))?;
        Some(routing.default_store_with_multipart())
    }

    fn session(&self) -> MutexGuard<'_, SessionRoutes> {
        lock_unpoisoned(&self.session)
    }

    fn policy_change_callback(&self) -> PolicyChangeCallback {
        let policy_version = Arc::clone(&self.policy_version);
        Arc::new(move || {
            policy_version.fetch_add(2, Ordering::Release);
        })
    }

    /// Returns the odd/even cache-policy transition sequence for this session.
    ///
    /// Odd values indicate an in-flight route mutation; even values indicate a
    /// quiescent state. Every route mutation, credential initialization/rotation/
    /// invalidation, and `NotIssued` access failure strictly advances this value.
    pub fn policy_version(&self) -> u64 {
        self.policy_version.load(Ordering::Acquire)
    }

    /// Returns the monotonically increasing version of the storage routes in this
    /// session (`0` when no routes have ever been recorded), without acquiring a lock.
    pub fn routes_version(&self) -> u64 {
        self.routes_version.load(Ordering::Acquire)
    }

    /// Returns whether a prefix-routing object store with active routes is installed for
    /// `url`'s canonical scheme and verbatim authority in this session.
    pub fn has_routing_store(&self, url: &Url) -> bool {
        if self.routes_version() == 0 {
            return false;
        }
        read_unpoisoned(&self.stores)
            .get_by_url(url)
            .is_some_and(|store| store.has_routes())
    }

    /// Atomically captures the session `policy_version`, read cache isolation policy, and
    /// optional cold uninitialized route token for `path` under `url` in a single lock pass.
    pub fn read_route_cache_snapshot(
        &self,
        url: &Url,
        path: &Path,
    ) -> (u64, RouteCachePolicy, Option<ColdReadRouteToken>) {
        let version = self.policy_version.load(Ordering::Acquire);
        if version & 1 == 1 {
            return (version, RouteCachePolicy::Bypass, None);
        }
        if self.routes_version() == 0 {
            return (version, RouteCachePolicy::Ambient, None);
        }
        let stores = read_unpoisoned(&self.stores);
        match stores.get_by_url(url) {
            Some(store) => {
                let (policy, cold) =
                    store.read_route_cache_policy_with_cold_token(self.instance_id, path);
                (version, policy, cold)
            }
            None => (version, RouteCachePolicy::Ambient, None),
        }
    }

    /// Returns the cache isolation policy for reading `path` under `url` in this session.
    pub fn read_route_cache_policy(&self, url: &Url, path: &Path) -> RouteCachePolicy {
        self.read_route_cache_snapshot(url, path).1
    }

    /// Returns the cache isolation policy for listing `prefix` under `url` in this session,
    /// accounting for both a covering route and any active descendant routes under `prefix`.
    pub fn listing_route_cache_policy(&self, url: &Url, prefix: &Path) -> RouteCachePolicy {
        if self.policy_version.load(Ordering::Acquire) & 1 == 1 {
            return RouteCachePolicy::Bypass;
        }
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

    /// Returns immediate child prefixes under `parent` that lead to active descendant read
    /// routes backed by an underlying reader distinct from `parent`'s effective reader.
    pub fn descendant_read_child_prefixes(
        &self,
        url: &Url,
        parent: &Path,
    ) -> Vec<DescendantReadChild> {
        if self.routes_version() == 0 {
            return Vec::new();
        }
        let stores = read_unpoisoned(&self.stores);
        stores.get_by_url(url).map_or_else(Vec::new, |store| {
            store.descendant_read_child_prefixes(parent)
        })
    }

    /// Reports once for the owner that the catalog refuses to issue storage credentials.
    /// Returns whether this is the first report for the owner.
    pub fn report_refused(&self, owner: &TableOwnerKey, table: &str, message: &str) -> bool {
        let first = lock_unpoisoned(&self.reported_refused).insert(owner.clone());
        if first {
            warn!(
                "the catalog does not issue storage credentials for table {table}, \
                 so the table is accessed with the storage credentials of the environment: \
                 {message}"
            );
        }
        first
    }

    /// Accesses all given storage targets with the credentials issued for `owner`,
    /// returning the new install generation recorded under the session lock.
    ///
    /// When `owner` already has active vended routes for the exact same canonical
    /// prefixes and compatible storage kinds, cached credentials are updated in place
    /// without rebuilding driver object stores. Otherwise all prior routes for `owner`
    /// are replaced atomically in a single version bump.
    pub fn install_all(
        &self,
        owner: &TableOwnerKey,
        entries: Vec<ScopedRouteInstall>,
    ) -> DataFusionResult<u64> {
        self.install_all_impl(owner, entries)
    }

    /// Keeps accessing `target` with the object store of the environment for `access`
    /// after the catalog refused or failed to issue credentials for `owner`, preserving
    /// any active vended or `NotIssued` opposite-direction state and atomically attaching
    /// an optional negative-cache `ttl`.
    pub fn install_not_issued(
        &self,
        owner: &TableOwnerKey,
        target: StorageRouteTarget,
        access: StorageAccess,
        reason: String,
        ttl: Option<Duration>,
    ) -> DataFusionResult<u64> {
        self.install_all_not_issued(owner, vec![target], access, reason, ttl)
    }

    /// Atomically keeps accessing all `targets` with the object store of the environment
    /// for `access` after the catalog refused or failed to issue credentials for `owner`.
    pub fn install_all_not_issued(
        &self,
        owner: &TableOwnerKey,
        targets: Vec<StorageRouteTarget>,
        access: StorageAccess,
        reason: String,
        ttl: Option<Duration>,
    ) -> DataFusionResult<u64> {
        self.install_all_not_issued_impl(owner, targets, access, reason, ttl)
    }

    /// Atomically installs a cold vended `Read` route paired with an ambient `Write`
    /// `NotIssued` overlay and optional negative-cache `ttl` in a single version bump.
    pub fn install_read_with_write_not_issued(
        &self,
        owner: &TableOwnerKey,
        read_entry: ScopedRouteInstall,
        write_reason: String,
        ttl: Option<Duration>,
    ) -> DataFusionResult<u64> {
        self.install_all_read_with_write_not_issued(owner, vec![read_entry], write_reason, ttl)
    }

    /// Atomically installs one or more cold vended `Read` routes paired with a shared
    /// ambient `Write` `NotIssued` overlay and optional negative-cache `ttl` in a single
    /// version bump.
    pub fn install_all_read_with_write_not_issued(
        &self,
        owner: &TableOwnerKey,
        read_entries: Vec<ScopedRouteInstall>,
        write_reason: String,
        ttl: Option<Duration>,
    ) -> DataFusionResult<u64> {
        self.install_all_read_with_write_not_issued_impl(owner, read_entries, write_reason, ttl)
    }

    /// Atomically installs a split `NotIssued` route with independent `Read` and `Write`
    /// reasons and negative-cache TTLs in a single version bump.
    pub fn install_split_not_issued(
        &self,
        owner: &TableOwnerKey,
        target: StorageRouteTarget,
        read_reason: String,
        read_ttl: Option<Duration>,
        write_reason: String,
        write_ttl: Option<Duration>,
    ) -> DataFusionResult<u64> {
        self.install_all_split_not_issued(
            owner,
            vec![target],
            read_reason,
            read_ttl,
            write_reason,
            write_ttl,
        )
    }

    /// Atomically installs split `NotIssued` routes across all `targets` with shared
    /// independent `Read` and `Write` reasons and negative-cache TTLs in a single version
    /// bump.
    pub fn install_all_split_not_issued(
        &self,
        owner: &TableOwnerKey,
        targets: Vec<StorageRouteTarget>,
        read_reason: String,
        read_ttl: Option<Duration>,
        write_reason: String,
        write_ttl: Option<Duration>,
    ) -> DataFusionResult<u64> {
        self.install_all_split_not_issued_impl(
            owner,
            targets,
            read_reason,
            read_ttl,
            write_reason,
            write_ttl,
        )
    }

    /// Whether `target` is currently accessed with vended credentials issued for `owner`
    /// that already cover `access`.
    pub fn contains_access(
        &self,
        owner: &TableOwnerKey,
        target: &StorageRouteTarget,
        access: StorageAccess,
    ) -> bool {
        self.contains_access_impl(owner, target, access)
    }

    /// Whether it is remembered (with an active, non-expired, non-failed TTL) that no
    /// credentials were issued for `owner`, `target`, and `access`.
    pub fn is_not_issued(
        &self,
        owner: &TableOwnerKey,
        target: &StorageRouteTarget,
        access: StorageAccess,
    ) -> bool {
        self.is_not_issued_impl(owner, target, access)
    }

    /// Returns the current install generation for `owner`, if any routes are installed.
    pub fn owner_generation(&self, owner: &TableOwnerKey) -> Option<u64> {
        self.session().owner_generations.get(owner).copied()
    }

    /// Stops accessing storage locations with the credentials issued for `owner`,
    /// and forgets what is remembered about `owner`.
    pub fn remove(&self, owner: &TableOwnerKey) {
        let _ = self.remove_inner(owner, None);
    }

    /// Stops accessing storage locations with the credentials issued for `owner` only if
    /// `owner` is still at `generation`.
    pub fn remove_if_generation(&self, owner: &TableOwnerKey, generation: u64) -> bool {
        self.remove_inner(owner, Some(generation))
    }

    /// Stops accessing storage locations for all owners matching `catalog` and `namespace`
    /// (including nested child namespaces) in a single atomic version bump.
    pub fn remove_by_namespace(&self, catalog: &str, namespace: &[String], case_insensitive: bool) {
        self.remove_by_namespace_impl(catalog, namespace, case_insensitive);
    }

    /// Returns what the workers of the session need to access the storage locations
    /// in the same way as the session, or `None` if no routes have been recorded.
    pub fn routes(&self) -> Option<Arc<StorageRoutes>> {
        self.routes_impl()
    }

    /// Returns the storage credentials issued for the owner in the session, for a
    /// worker of the session that accesses the storage location of the owner.
    pub async fn credentials(
        &self,
        request: &StorageCredentialsRequest,
    ) -> std::result::Result<TableStorageCredentials, StorageCredentialsError> {
        self.credentials_impl(request).await
    }

    /// Applies a snapshot of session storage routes on a worker, rejecting empty or
    /// foreign session tokens and leaving existing state unchanged on error.
    pub fn apply_routes(
        &self,
        routes: &StorageRoutes,
        fetch: &SessionStorageCredentialFetch,
    ) -> DataFusionResult<()> {
        self.apply_routes_impl(routes, fetch)
    }

    /// Atomically captures the worker's session token and drains every unreported
    /// `NotIssued` route that observed an access-related failure, preserving each
    /// route's exact `version`.
    pub fn take_failed_not_issued_routes(&self) -> Option<(Arc<[u8]>, Vec<FailedNotIssuedRoute>)> {
        self.take_failed_not_issued_routes_impl()
    }

    /// Authenticates `token` and invalidates matching-version `NotIssued` routes based
    /// on structured worker failure reports.
    pub fn invalidate_not_issued_routes(
        &self,
        token: &[u8],
        routes: &[FailedNotIssuedRoute],
    ) -> std::result::Result<(), StorageCredentialsError> {
        self.invalidate_not_issued_routes_impl(token, routes)
    }
}
