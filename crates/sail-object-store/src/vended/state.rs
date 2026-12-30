// SPDX-License-Identifier: Apache-2.0

use std::collections::HashMap;
use std::ops::{Deref, DerefMut};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, Weak};
use std::time::Duration;

use datafusion_common::{Result as DataFusionResult, plan_datafusion_err};
use object_store::ObjectStore;
use object_store::multipart::MultipartStore;
use object_store::path::Path;
use sail_common_datafusion::catalog::{
    StorageAccess, StorageCredential, TableStorageCredentials, canonical_storage_authority,
    canonical_storage_scheme, onelake_paired_host,
};
use url::Url;

use super::builders::{PendingRoutingStores, target_store_location};
use super::credentials::{CredentialChangeCallback, SessionCredentials};
use super::routing::{NotIssuedState, PrefixRoutingObjectStore, ReadRouteSpec, WriteRouteSpec};
use super::types::{
    CanonicalPlace, ScopedRouteInstall, ScopedRouteInstallKind, StorageCredentialFetch,
    StorageKind, StorageRoute, StorageRouteMode, StorageRouteTarget, StorageRoutes, TableOwnerKey,
};
use super::{VendedObjectStores, lock_unpoisoned, read_unpoisoned, write_unpoisoned};
use crate::azure::is_onelake_url;
use crate::s3::validate_s3_endpoint_url;
use crate::{StoreWithMultipart, onelake_workspace};

pub(super) type StoreKey = (String, String);
pub(super) type SessionRouteKey = (TableOwnerKey, CanonicalPlace);

/// Nested `(canonical_scheme -> authority -> PrefixRoutingObjectStore)` map enabling
/// O(1) lookups directly from a [`Url`].
#[derive(Default)]
pub(super) struct StoreMap {
    by_scheme: HashMap<String, HashMap<String, Arc<PrefixRoutingObjectStore>>>,
}

impl StoreMap {
    pub(super) fn get_by_url(&self, location: &Url) -> Option<&Arc<PrefixRoutingObjectStore>> {
        let scheme = canonical_storage_scheme(location.scheme());
        let authority = canonical_storage_authority(location);
        self.by_scheme.get(scheme.as_ref())?.get(authority.as_ref())
    }

    pub(super) fn get(&self, key: &StoreKey) -> Option<&Arc<PrefixRoutingObjectStore>> {
        self.by_scheme.get(key.0.as_str())?.get(key.1.as_str())
    }

    pub(super) fn insert(&mut self, key: StoreKey, store: Arc<PrefixRoutingObjectStore>) {
        self.by_scheme
            .entry(key.0)
            .or_default()
            .insert(key.1, store);
    }

    pub(super) fn values(&self) -> impl Iterator<Item = &Arc<PrefixRoutingObjectStore>> {
        self.by_scheme.values().flat_map(|by_auth| by_auth.values())
    }
}

/// Shared `NotIssued` state paired with the driver route version at which it was
/// installed (`0` before recording or on workers).
#[derive(Clone)]
pub(super) struct NotIssuedEntry {
    pub(super) state: Arc<NotIssuedState>,
    pub(super) version: u64,
}

/// Driver-side vended credential state retained on a [`SessionRoute`] for in-place
/// credential updates and zero-rebuild restoration when a write-`NotIssued` overlay
/// clears.
#[derive(Clone)]
pub(super) struct DriverVendedState {
    pub(super) kind: StorageKind,
    pub(super) credentials: Arc<SessionCredentials>,
    pub(super) vended_write: StoreWithMultipart,
}

/// Typed session-route representation spanning all route states with zero lossy
/// encoding and single-owner [`Arc<NotIssuedState>`] handles shared directly with
/// [`PrefixRoutingObjectStore`].
#[derive(Clone)]
pub(super) enum SessionRouteKind {
    /// Reads and writes use vended credentials (`driver` is `Some` on driver, `None` on worker).
    Vended { driver: Option<DriverVendedState> },
    /// Reads use vended credentials while writes fall back to ambient credentials.
    VendedReadWriteNotIssued {
        driver: Option<DriverVendedState>,
        write: NotIssuedEntry,
    },
    /// Single-direction `NotIssued` ambient fallback (`Read` or `ReadWrite`).
    NotIssued {
        access: StorageAccess,
        entry: NotIssuedEntry,
    },
    /// Independent `Read` and `Write` `NotIssued` ambient fallbacks with separate TTLs.
    SplitNotIssued {
        read: NotIssuedEntry,
        write: NotIssuedEntry,
    },
    /// Authoritative ambient default-store shadow route overriding a broader vended prefix.
    DefaultStore,
}

#[derive(Clone)]
pub(super) struct SessionRoute {
    pub(super) target: StorageRouteTarget,
    /// The version of the routes of the session in which the route was added or updated.
    pub(super) version: u64,
    pub(super) kind: SessionRouteKind,
}

impl SessionRoute {
    pub(super) fn wire_mode(&self) -> StorageRouteMode {
        match &self.kind {
            SessionRouteKind::Vended { .. } => StorageRouteMode::Vended,
            SessionRouteKind::VendedReadWriteNotIssued { write, .. } => {
                StorageRouteMode::VendedReadWriteNotIssued {
                    write_reason: write.state.reason().to_string(),
                }
            }
            SessionRouteKind::NotIssued { access, entry } => StorageRouteMode::NotIssued {
                access: *access,
                reason: entry.state.reason().to_string(),
            },
            SessionRouteKind::SplitNotIssued { read, write } => StorageRouteMode::SplitNotIssued {
                read_reason: read.state.reason().to_string(),
                write_reason: write.state.reason().to_string(),
            },
            SessionRouteKind::DefaultStore => StorageRouteMode::DefaultStore,
        }
    }

    pub(super) fn matches_wire(&self, route: &StorageRoute) -> bool {
        self.target == route.target
            && self.version == route.version
            && self.wire_mode() == route.mode
    }

    pub(super) fn is_vended_driver(&self) -> bool {
        matches!(
            &self.kind,
            SessionRouteKind::Vended { driver: Some(_) }
                | SessionRouteKind::VendedReadWriteNotIssued {
                    driver: Some(_),
                    ..
                }
        )
    }

    pub(super) fn write_not_issued_entry(&self) -> Option<&NotIssuedEntry> {
        match &self.kind {
            SessionRouteKind::VendedReadWriteNotIssued { write, .. }
            | SessionRouteKind::SplitNotIssued { write, .. } => Some(write),
            SessionRouteKind::NotIssued {
                access: StorageAccess::ReadWrite,
                entry,
            } => Some(entry),
            SessionRouteKind::Vended { .. }
            | SessionRouteKind::DefaultStore
            | SessionRouteKind::NotIssued {
                access: StorageAccess::Read,
                ..
            } => None,
        }
    }

    pub(super) fn is_not_issued_remembered(&self, access: StorageAccess) -> bool {
        match (&self.kind, access) {
            (
                SessionRouteKind::NotIssued {
                    access: StorageAccess::Read,
                    entry,
                },
                StorageAccess::Read,
            ) => entry.state.is_remembered(),
            (SessionRouteKind::SplitNotIssued { read, .. }, StorageAccess::Read) => {
                read.state.is_remembered()
            }
            (
                SessionRouteKind::VendedReadWriteNotIssued { write, .. },
                StorageAccess::ReadWrite,
            ) => write.state.is_remembered(),
            (
                SessionRouteKind::NotIssued {
                    access: StorageAccess::ReadWrite,
                    entry,
                },
                StorageAccess::ReadWrite,
            ) => entry.state.is_remembered(),
            (SessionRouteKind::SplitNotIssued { read, write }, StorageAccess::ReadWrite) => {
                // Invariant (a): on `SplitNotIssued`, a failed or expired read side must
                // also stop suppressing `ReadWrite` retries.
                write.state.is_remembered() && read.state.is_active()
            }
            _ => false,
        }
    }
}

#[derive(Default)]
pub(super) struct TableBinding {
    pub(super) resolution: u64,
    pub(super) table_id: Option<String>,
    pub(super) location: Option<String>,
}

#[derive(Default)]
pub(super) struct SessionRoutes {
    /// The number of changes to the routes in the session, or for a worker, the version
    /// of the routes that it has from its session.
    pub(super) version: u64,
    /// Monotonic counter used to assign a unique install generation per owner.
    next_generation: u64,
    /// Catalog IDs for owners that fetch credentials by ID. Serialize resolution and
    /// installation for the same owner so a late response cannot restore the old ID.
    pub(super) table_ids: HashMap<TableOwnerKey, Arc<tokio::sync::Mutex<TableBinding>>>,
    /// The latest install generation recorded for each owner.
    pub(super) owner_generations: HashMap<TableOwnerKey, u64>,
    /// The routes by `(owner, canonical_place)`. A single owner may have multiple
    /// prefix routes, and multiple owners may share the same canonical storage location.
    pub(super) routes: HashMap<SessionRouteKey, SessionRoute>,
    /// The routes for the workers of the session, until the routes change.
    pub(super) snapshot: Option<Arc<StorageRoutes>>,
    /// For a worker, the token of the session whose routes it has. The worker only
    /// follows the routes that come with this token.
    pub(super) token: Option<Arc<[u8]>>,
}

impl SessionRoutes {
    pub(super) fn bump_owner_generation(&mut self, owner: &TableOwnerKey) -> u64 {
        let generation = self.next_generation.saturating_add(1);
        self.next_generation = generation;
        self.owner_generations.insert(owner.clone(), generation);
        generation
    }
}

/// RAII odd/even transition guard bracketing every mutation of [`SessionRoutes`].
///
/// Borrowing `&mut SessionRoutes` guarantees mutual exclusion with every other
/// `PolicyTransitionGuard`. Entering increments `policy_version` by `+1` (even -> odd)
/// with `AcqRel`, causing concurrent cache policy reads to return `Bypass` (even when
/// `routes_version == 0`). Dropping increments `policy_version` by `+1` (odd -> even)
/// with `Release`. Concurrent lock-free callbacks (`+2`) preserve parity and are never
/// lost or overwritten.
pub(super) struct PolicyTransitionGuard<'a> {
    policy_version: &'a AtomicU64,
    session: &'a mut SessionRoutes,
}

impl<'a> PolicyTransitionGuard<'a> {
    pub(super) fn enter(policy_version: &'a AtomicU64, session: &'a mut SessionRoutes) -> Self {
        policy_version.fetch_add(1, Ordering::AcqRel);
        Self {
            policy_version,
            session,
        }
    }
}

impl Deref for PolicyTransitionGuard<'_> {
    type Target = SessionRoutes;

    fn deref(&self) -> &Self::Target {
        self.session
    }
}

impl DerefMut for PolicyTransitionGuard<'_> {
    fn deref_mut(&mut self) -> &mut Self::Target {
        self.session
    }
}

impl Drop for PolicyTransitionGuard<'_> {
    fn drop(&mut self) {
        self.policy_version.fetch_add(1, Ordering::Release);
    }
}

enum PreparedEntryKind {
    Vended {
        initial: TableStorageCredentials,
        fetch: StorageCredentialFetch,
    },
    DefaultStore,
}

struct PreparedEntry {
    target: StorageRouteTarget,
    place: CanonicalPlace,
    kind: PreparedEntryKind,
}

enum BuiltDriverRoute {
    Vended {
        target: StorageRouteTarget,
        place: CanonicalPlace,
        initial_access: StorageAccess,
        kind: StorageKind,
        credentials: Arc<SessionCredentials>,
        read: Arc<dyn ObjectStore>,
        write: Arc<dyn ObjectStore>,
        write_multipart: Option<Arc<dyn MultipartStore>>,
    },
    DefaultStore {
        target: StorageRouteTarget,
    },
}

impl BuiltDriverRoute {
    fn target(&self) -> &StorageRouteTarget {
        match self {
            Self::Vended { target, .. } | Self::DefaultStore { target } => target,
        }
    }
}

struct SplitNotIssuedOverlay<'a> {
    owner: &'a TableOwnerKey,
    session_key: &'a SessionRouteKey,
    target: &'a StorageRouteTarget,
    incoming_access: StorageAccess,
    reason: &'a str,
    ttl: Option<Duration>,
}

fn validate_initial_credential(credential: &StorageCredential) -> DataFusionResult<()> {
    match credential {
        StorageCredential::S3 {
            endpoint: Some(endpoint),
            ..
        } => {
            if let Some(raw_url) = endpoint.url.as_deref() {
                validate_s3_endpoint_url(raw_url)?;
            }
        }
        StorageCredential::S3Environment { endpoint } => {
            validate_s3_endpoint_url(&endpoint.url)?;
        }
        StorageCredential::S3 { endpoint: None, .. }
        | StorageCredential::AzureSas { .. }
        | StorageCredential::OneLakeBearer { .. }
        | StorageCredential::GcsOauth { .. } => {}
    }
    Ok(())
}

/// OneLake manifests may address the same objects via ABFS, WASB or HTTPS. Move
/// only the workspace between authority and path, preserving literal object keys.
fn onelake_sas_aliases(entry: &ScopedRouteInstall) -> Option<[ScopedRouteInstall; 2]> {
    let ScopedRouteInstallKind::Vended { initial, fetch } = &entry.kind else {
        return None;
    };
    let url = &entry.target.store_url;
    if !matches!(initial.credential, StorageCredential::AzureSas { .. })
        || !is_onelake_url(url)
        || url.port().is_some()
        || url.password().is_some()
    {
        return None;
    }
    let host = url.host_str()?;
    let prefix = &entry.target.prefix;
    let target = match url.scheme() {
        "abfs" | "abfss" | "wasb" | "wasbs" => {
            let workspace = onelake_workspace(url).ok()?;
            let https = Url::parse(&format!("https://{host}/")).ok()?;
            if !https.host_str()?.eq_ignore_ascii_case(host) {
                return None;
            }
            StorageRouteTarget::new(https, Path::parse(format!("{workspace}/{prefix}")).ok()?)
        }
        "https" if url.username().is_empty() => {
            let mut parts = prefix.parts();
            let workspace = parts.next()?;
            if workspace.as_ref().contains('\\') {
                return None;
            }
            let mut abfs = Url::parse(&format!("abfss://{host}")).ok()?;
            // set_username escapes userinfo delimiters but preserves percent escapes.
            abfs.set_username(&workspace.as_ref().replace('%', "%25"))
                .ok()?;
            StorageRouteTarget::new(abfs, parts.collect())
        }
        _ => return None,
    };
    let mut alternate = if url.scheme() == "https" {
        target.clone()
    } else {
        entry.target.clone()
    };
    let scheme = match alternate.store_url.scheme() {
        "wasb" | "wasbs" => "abfss",
        _ => "wasbs",
    };
    alternate.store_url.set_scheme(scheme).ok()?;
    Some(
        [target, alternate]
            .map(|target| ScopedRouteInstall::new(target, initial.clone(), Arc::clone(fetch))),
    )
}

fn prepare_install_entries(
    entries: Vec<ScopedRouteInstall>,
) -> DataFusionResult<Vec<PreparedEntry>> {
    let mut prepared = Vec::with_capacity(entries.len());
    let mut place_indices: HashMap<CanonicalPlace, usize> = HashMap::new();
    let mut paired_aliases = Vec::new();
    let mut same_host_aliases = Vec::new();
    for entry in &entries {
        let Some(aliases) = onelake_sas_aliases(entry) else {
            continue;
        };
        if let Some(host) = entry
            .target
            .store_url
            .host_str()
            .and_then(onelake_paired_host)
        {
            for route in std::iter::once(entry).chain(&aliases) {
                let mut paired = route.clone();
                if paired.target.store_url.set_host(Some(&host)).is_ok() {
                    paired_aliases.push(paired);
                }
            }
        }
        same_host_aliases.extend(aliases);
    }
    // Last entry wins at a canonical prefix. Prefer explicit routes, then same-host aliases.
    for entry in paired_aliases
        .into_iter()
        .chain(same_host_aliases)
        .chain(entries)
    {
        let kind = match entry.kind {
            ScopedRouteInstallKind::Vended { initial, fetch } => {
                validate_initial_credential(&initial.credential)?;
                PreparedEntryKind::Vended { initial, fetch }
            }
            ScopedRouteInstallKind::DefaultStore => PreparedEntryKind::DefaultStore,
        };
        let place = entry.target.canonical_place();
        let item = PreparedEntry {
            target: entry.target,
            place: place.clone(),
            kind,
        };
        if let Some(&idx) = place_indices.get(&place) {
            if let Some(slot) = prepared.get_mut(idx) {
                *slot = item;
            }
        } else {
            place_indices.insert(place, prepared.len());
            prepared.push(item);
        }
    }
    Ok(prepared)
}

fn make_credential_change_hook(
    session_weak: Weak<Mutex<SessionRoutes>>,
    routes_version_weak: Weak<AtomicU64>,
    policy_version_weak: Weak<AtomicU64>,
    session_key: SessionRouteKey,
    expected_creds_weak: Weak<SessionCredentials>,
) -> CredentialChangeCallback {
    Arc::new(move || {
        let (Some(session_lock), Some(routes_version), Some(policy_version), Some(expected_creds)) = (
            session_weak.upgrade(),
            routes_version_weak.upgrade(),
            policy_version_weak.upgrade(),
            expected_creds_weak.upgrade(),
        ) else {
            return;
        };
        let mut session_guard = lock_unpoisoned(&session_lock);
        let creds_match = session_guard
            .routes
            .get(&session_key)
            .is_some_and(|route| match &route.kind {
                SessionRouteKind::Vended {
                    driver: Some(driver),
                }
                | SessionRouteKind::VendedReadWriteNotIssued {
                    driver: Some(driver),
                    ..
                } => Arc::ptr_eq(&driver.credentials, &expected_creds),
                _ => false,
            });
        if !creds_match {
            return;
        }
        let mut session = PolicyTransitionGuard::enter(&policy_version, &mut session_guard);
        let version = session.version.saturating_add(1);
        if let Some(route) = session.routes.get_mut(&session_key) {
            route.version = version;
            session.version = version;
            session.snapshot = None;
            routes_version.store(version, Ordering::Release);
        }
    })
}

fn remove_owner_routes(stores: &StoreMap, owner: &TableOwnerKey) {
    for store in stores.values() {
        store.remove_routes(owner);
    }
}

impl VendedObjectStores {
    pub(super) fn contains_access_impl(
        &self,
        owner: &TableOwnerKey,
        target: &StorageRouteTarget,
        access: StorageAccess,
    ) -> bool {
        // Canonical lock order: acquire `session` -> `stores` -> leaf locks.
        let session = self.session();
        let stores = read_unpoisoned(&self.stores);
        if lock_unpoisoned(&self.storage_changed).contains(owner) {
            return false;
        }
        let place = target.canonical_place();
        let has_access = session
            .routes
            .get(&(owner.clone(), place))
            .is_some_and(|route| match (&route.kind, access) {
                (SessionRouteKind::Vended { driver }, _) => match driver {
                    Some(driver) => {
                        !driver.credentials.read.cache_state().is_invalidated()
                            && driver.credentials.has_access(access)
                    }
                    None => true,
                },
                (
                    SessionRouteKind::VendedReadWriteNotIssued { driver, .. },
                    StorageAccess::Read,
                ) => match driver {
                    Some(driver) => {
                        !driver.credentials.read.cache_state().is_invalidated()
                            && driver.credentials.has_access(StorageAccess::Read)
                    }
                    None => true,
                },
                _ => false,
            });
        if !has_access {
            return false;
        }
        stores
            .get_by_url(&target.store_url)
            .is_some_and(|store| match access {
                StorageAccess::Read => store.is_active_read_route(&target.prefix, owner),
                StorageAccess::ReadWrite => store.is_active_write_route(&target.prefix, owner),
            })
    }

    pub(super) fn is_not_issued_impl(
        &self,
        owner: &TableOwnerKey,
        target: &StorageRouteTarget,
        access: StorageAccess,
    ) -> bool {
        let session = self.session();
        let place = target.canonical_place();
        if let Some(route) = session.routes.get(&(owner.clone(), place.clone())) {
            return route.is_not_issued_remembered(access);
        }
        // Invariant (c): prefix-covering `ReadWrite` lookup when no exact route exists at
        // `target` (selecting the longest covering prefix matching `PrefixRoutingObjectStore`).
        if access != StorageAccess::ReadWrite {
            return false;
        }
        session
            .routes
            .iter()
            .filter(|((route_owner, route_place), route)| {
                route_owner == owner
                    && route_place.scheme == place.scheme
                    && route_place.authority == place.authority
                    && target.prefix.prefix_matches(&route.target.prefix)
            })
            .max_by_key(|(_, route)| (route.target.prefix.parts().count(), route.version))
            .is_some_and(|(_, route)| route.is_not_issued_remembered(StorageAccess::ReadWrite))
    }

    pub(super) fn remove_inner(
        &self,
        owner: &TableOwnerKey,
        expected_generation: Option<u64>,
    ) -> bool {
        let mut session_guard = self.session();
        if let Some(expected) = expected_generation
            && session_guard.owner_generations.get(owner).copied() != Some(expected)
        {
            return false;
        }
        self.remove_owner_locked(&mut session_guard, owner);
        true
    }

    pub(super) fn remove_owner_locked(
        &self,
        session_guard: &mut SessionRoutes,
        owner: &TableOwnerKey,
    ) {
        // Keep the serialization point alive for an in-flight credential request.
        if session_guard
            .table_ids
            .get(owner)
            .is_some_and(|id| Arc::strong_count(id) == 1)
        {
            session_guard.table_ids.remove(owner);
        }
        let mut session = PolicyTransitionGuard::enter(&self.policy_version, session_guard);
        session.owner_generations.remove(owner);
        let stores = read_unpoisoned(&self.stores);
        remove_owner_routes(&stores, owner);
        Self::record_owner_routes_locked(&mut session, &self.routes_version, owner, Vec::new());
        drop(stores);
        // Clear leaf locks while still holding `session` so a concurrent install for the
        // same owner cannot have its newer state wiped after `session` is dropped.
        lock_unpoisoned(&self.reported_refused).remove(owner);
        lock_unpoisoned(&self.storage_changed).remove(owner);
    }

    pub(super) fn remove_by_namespace_impl(
        &self,
        catalog: &str,
        namespace: &[String],
        case_insensitive: bool,
    ) {
        let mut session_guard = self.session();
        session_guard.table_ids.retain(|owner, id| {
            Arc::strong_count(id) > 1
                || !owner.matches_namespace(catalog, namespace, case_insensitive)
        });
        if session_guard.version == 0 {
            return;
        }
        let has_matching_owner = session_guard
            .routes
            .keys()
            .any(|(owner, _)| owner.matches_namespace(catalog, namespace, case_insensitive))
            || session_guard
                .owner_generations
                .keys()
                .any(|owner| owner.matches_namespace(catalog, namespace, case_insensitive));
        if !has_matching_owner {
            lock_unpoisoned(&self.reported_refused)
                .retain(|owner| !owner.matches_namespace(catalog, namespace, case_insensitive));
            lock_unpoisoned(&self.storage_changed)
                .retain(|owner| !owner.matches_namespace(catalog, namespace, case_insensitive));
            return;
        }
        let mut session = PolicyTransitionGuard::enter(&self.policy_version, &mut session_guard);
        let stores = read_unpoisoned(&self.stores);
        for store in stores.values() {
            store.remove_routes_by_namespace(catalog, namespace, case_insensitive);
        }
        drop(stores);
        session
            .owner_generations
            .retain(|owner, _| !owner.matches_namespace(catalog, namespace, case_insensitive));
        let before = session.routes.len();
        session
            .routes
            .retain(|(owner, _), _| !owner.matches_namespace(catalog, namespace, case_insensitive));
        if session.routes.len() < before {
            let version = session.version.saturating_add(1);
            session.version = version;
            session.snapshot = None;
            self.routes_version.store(version, Ordering::Release);
        }
        lock_unpoisoned(&self.reported_refused)
            .retain(|owner| !owner.matches_namespace(catalog, namespace, case_insensitive));
        lock_unpoisoned(&self.storage_changed)
            .retain(|owner| !owner.matches_namespace(catalog, namespace, case_insensitive));
    }

    pub(super) fn install_all_impl(
        &self,
        owner: &TableOwnerKey,
        entries: Vec<ScopedRouteInstall>,
    ) -> DataFusionResult<u64> {
        if entries.is_empty() {
            return Ok(self.owner_generation(owner).unwrap_or(0));
        }
        let prepared = prepare_install_entries(entries)?;
        self.install_entries(owner, prepared, None)
    }

    pub(super) fn install_read_with_write_not_issued_impl(
        &self,
        owner: &TableOwnerKey,
        mut read_entry: ScopedRouteInstall,
        write_reason: String,
        ttl: Option<Duration>,
    ) -> DataFusionResult<u64> {
        match &mut read_entry.kind {
            ScopedRouteInstallKind::Vended { initial, .. } => {
                initial.access = StorageAccess::Read;
            }
            ScopedRouteInstallKind::DefaultStore => {
                return Err(plan_datafusion_err!(
                    "cannot install a default-store shadow route with a write-not-issued overlay"
                ));
            }
        }
        let prepared = prepare_install_entries(vec![read_entry])?;
        self.install_entries(owner, prepared, Some((write_reason, ttl)))
    }

    pub(super) fn install_split_not_issued_impl(
        &self,
        owner: &TableOwnerKey,
        target: StorageRouteTarget,
        read_reason: String,
        read_ttl: Option<Duration>,
        write_reason: String,
        write_ttl: Option<Duration>,
    ) -> DataFusionResult<u64> {
        let mut session_guard = self.session();
        let mut stores = write_unpoisoned(&self.stores);
        let mut pending = PendingRoutingStores::new();
        let routing_store = pending.resolve(self, &stores, &target)?;

        let mut session = PolicyTransitionGuard::enter(&self.policy_version, &mut session_guard);
        pending.commit(self, &mut stores);
        lock_unpoisoned(&self.storage_changed).remove(owner);
        remove_owner_routes(&stores, owner);

        let read_state = Arc::new(NotIssuedState::new(
            read_reason,
            read_ttl,
            Some(self.policy_change_callback()),
        ));
        let write_state = Arc::new(NotIssuedState::new(
            write_reason,
            write_ttl,
            Some(self.policy_change_callback()),
        ));
        routing_store.set_route(
            target.prefix.clone(),
            owner.clone(),
            ReadRouteSpec::NotIssued(Arc::clone(&read_state)),
            WriteRouteSpec::NotIssued(Arc::clone(&write_state)),
        );
        Self::record_owner_routes_locked(
            &mut session,
            &self.routes_version,
            owner,
            vec![SessionRoute {
                target,
                version: 0,
                kind: SessionRouteKind::SplitNotIssued {
                    read: NotIssuedEntry {
                        state: read_state,
                        version: 0,
                    },
                    write: NotIssuedEntry {
                        state: write_state,
                        version: 0,
                    },
                },
            }],
        );
        Ok(session.bump_owner_generation(owner))
    }

    pub(super) fn install_not_issued_impl(
        &self,
        owner: &TableOwnerKey,
        target: StorageRouteTarget,
        access: StorageAccess,
        reason: String,
        ttl: Option<Duration>,
    ) -> DataFusionResult<u64> {
        let place = target.canonical_place();
        let session_key = (owner.clone(), place.clone());
        let mut session_guard = self.session();
        let mut stores = write_unpoisoned(&self.stores);
        let had_storage_changed = lock_unpoisoned(&self.storage_changed).contains(owner);

        if !had_storage_changed {
            match access {
                StorageAccess::ReadWrite => {
                    let matches_existing_vended =
                        session_guard
                            .routes
                            .iter()
                            .any(|((route_owner, route_place), route)| {
                                route_owner == owner
                                    && route.is_vended_driver()
                                    && (*route_place == place
                                        || (route_place.scheme == place.scheme
                                            && route_place.authority == place.authority
                                            && (route
                                                .target
                                                .prefix
                                                .prefix_matches(&target.prefix)
                                                || target
                                                    .prefix
                                                    .prefix_matches(&route.target.prefix))))
                            });
                    if matches_existing_vended {
                        // Overlay `Write` `NotIssued` onto all active vended routes of `owner`,
                        // sharing one `NotIssuedState` without touching warm vended `Read` stores.
                        let mut session =
                            PolicyTransitionGuard::enter(&self.policy_version, &mut session_guard);
                        let write_state = Arc::new(NotIssuedState::new(
                            reason.clone(),
                            ttl,
                            Some(self.policy_change_callback()),
                        ));
                        let version = session.version.saturating_add(1);
                        let mut overlaid_any = false;
                        for ((route_owner, _), route) in &mut session.routes {
                            if route_owner != owner || !route.is_vended_driver() {
                                continue;
                            }
                            let Some(store) = stores.get_by_url(&route.target.store_url) else {
                                continue;
                            };
                            if !store.update_write_side(
                                &route.target.prefix,
                                owner,
                                WriteRouteSpec::NotIssued(Arc::clone(&write_state)),
                            ) {
                                continue;
                            }
                            let driver = match &route.kind {
                                SessionRouteKind::Vended { driver }
                                | SessionRouteKind::VendedReadWriteNotIssued { driver, .. } => {
                                    driver.clone()
                                }
                                _ => continue,
                            };
                            route.kind = SessionRouteKind::VendedReadWriteNotIssued {
                                driver,
                                write: NotIssuedEntry {
                                    state: Arc::clone(&write_state),
                                    version,
                                },
                            };
                            route.version = version;
                            overlaid_any = true;
                        }
                        if overlaid_any {
                            session.version = version;
                            session.snapshot = None;
                            self.routes_version.store(version, Ordering::Release);
                            return Ok(session.bump_owner_generation(owner));
                        }
                        drop(session);
                    }
                    if let Some(generation) = self.try_overlay_split_not_issued(
                        &mut session_guard,
                        &stores,
                        SplitNotIssuedOverlay {
                            owner,
                            session_key: &session_key,
                            target: &target,
                            incoming_access: StorageAccess::ReadWrite,
                            reason: &reason,
                            ttl,
                        },
                    ) {
                        return Ok(generation);
                    }
                }
                StorageAccess::Read => {
                    if let Some(generation) = self.try_overlay_split_not_issued(
                        &mut session_guard,
                        &stores,
                        SplitNotIssuedOverlay {
                            owner,
                            session_key: &session_key,
                            target: &target,
                            incoming_access: StorageAccess::Read,
                            reason: &reason,
                            ttl,
                        },
                    ) {
                        return Ok(generation);
                    }
                }
            }
        }

        // Cold route, stale single-direction `NotIssued`, moved location, `storage_changed`,
        // or a `Read` decline superseding an existing vended route.
        let mut pending = PendingRoutingStores::new();
        let routing_store = pending.resolve(self, &stores, &target)?;

        let mut session = PolicyTransitionGuard::enter(&self.policy_version, &mut session_guard);
        pending.commit(self, &mut stores);
        lock_unpoisoned(&self.storage_changed).remove(owner);
        remove_owner_routes(&stores, owner);

        let state = Arc::new(NotIssuedState::new(
            reason,
            ttl,
            Some(self.policy_change_callback()),
        ));
        routing_store.set_route(
            target.prefix.clone(),
            owner.clone(),
            ReadRouteSpec::NotIssued(Arc::clone(&state)),
            WriteRouteSpec::NotIssued(Arc::clone(&state)),
        );
        Self::record_owner_routes_locked(
            &mut session,
            &self.routes_version,
            owner,
            vec![SessionRoute {
                target,
                version: 0,
                kind: SessionRouteKind::NotIssued {
                    access,
                    entry: NotIssuedEntry { state, version: 0 },
                },
            }],
        );
        Ok(session.bump_owner_generation(owner))
    }

    fn try_reuse_compatible_routes(
        &self,
        owner: &TableOwnerKey,
        prepared: &[PreparedEntry],
    ) -> Option<u64> {
        let mut session_guard = self.session();
        let stores = read_unpoisoned(&self.stores);
        if lock_unpoisoned(&self.storage_changed).contains(owner) {
            return None;
        }
        let existing_count = session_guard
            .routes
            .keys()
            .filter(|(route_owner, _)| route_owner == owner)
            .count();
        if existing_count != prepared.len() {
            return None;
        }
        let compatible = prepared.iter().all(|entry| {
            let key = (owner.clone(), entry.place.clone());
            let Some(route) = session_guard.routes.get(&key) else {
                return false;
            };
            let Some(store) = stores.get_by_url(&entry.target.store_url) else {
                return false;
            };
            match &entry.kind {
                PreparedEntryKind::DefaultStore => {
                    matches!(route.kind, SessionRouteKind::DefaultStore)
                        && store.is_active_default_store_route(&entry.target.prefix, owner)
                }
                PreparedEntryKind::Vended { initial, .. } => {
                    let (driver, has_write_overlay) = match &route.kind {
                        SessionRouteKind::Vended {
                            driver: Some(driver),
                        } => (driver, false),
                        SessionRouteKind::VendedReadWriteNotIssued {
                            driver: Some(driver),
                            ..
                        } => (driver, true),
                        _ => return false,
                    };
                    if driver.credentials.read.cache_state().is_invalidated()
                        || !driver.kind.matches(&initial.credential)
                    {
                        return false;
                    }
                    if !store.is_active_read_route(&entry.target.prefix, owner) {
                        return false;
                    }
                    has_write_overlay || store.is_active_write_route(&entry.target.prefix, owner)
                }
            }
        });
        if !compatible {
            return None;
        }

        let mut session = PolicyTransitionGuard::enter(&self.policy_version, &mut session_guard);
        let mut changed_keys = Vec::new();
        let mut any_write_not_issued_remaining = false;

        for entry in prepared {
            let PreparedEntryKind::Vended { initial, fetch } = &entry.kind else {
                continue;
            };
            let key = (owner.clone(), entry.place.clone());
            let Some(store) = stores.get_by_url(&entry.target.store_url) else {
                continue;
            };
            let Some(route) = session.routes.get_mut(&key) else {
                continue;
            };
            let (cred_changed, should_restore_write) = match &route.kind {
                SessionRouteKind::Vended {
                    driver: Some(driver),
                } => {
                    let cred_changed = driver.credentials.update_initial(initial.clone());
                    driver.credentials.set_fetch(Arc::clone(fetch));
                    (cred_changed, None)
                }
                SessionRouteKind::VendedReadWriteNotIssued {
                    driver: Some(driver),
                    write,
                } => {
                    let cred_changed = driver.credentials.update_initial(initial.clone());
                    driver.credentials.set_fetch(Arc::clone(fetch));
                    let restore =
                        initial.access == StorageAccess::ReadWrite || !write.state.is_active();
                    (cred_changed, Some((restore, driver.clone())))
                }
                _ => continue,
            };

            match should_restore_write {
                Some((true, driver)) => {
                    let (write_store, write_multipart) = driver.vended_write.clone();
                    store.update_write_side(
                        &entry.target.prefix,
                        owner,
                        WriteRouteSpec::Vended {
                            store: write_store,
                            multipart: write_multipart,
                        },
                    );
                    route.kind = SessionRouteKind::Vended {
                        driver: Some(driver),
                    };
                    // Always bump `routes_version` when clearing a `write_not_issued` overlay
                    // so workers drop it, even if the credential key material matches.
                    changed_keys.push(key);
                }
                Some((false, _)) => {
                    any_write_not_issued_remaining = true;
                    if cred_changed {
                        changed_keys.push(key);
                    }
                }
                None => {
                    if cred_changed {
                        changed_keys.push(key);
                    }
                }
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
        let generation = session.bump_owner_generation(owner);
        drop(stores);
        if !any_write_not_issued_remaining {
            lock_unpoisoned(&self.reported_refused).remove(owner);
        }
        Some(generation)
    }

    fn build_driver_route(
        &self,
        owner: &TableOwnerKey,
        entry: PreparedEntry,
    ) -> DataFusionResult<BuiltDriverRoute> {
        let PreparedEntry {
            target,
            place,
            kind,
        } = entry;
        let (initial, fetch) = match kind {
            PreparedEntryKind::Vended { initial, fetch } => (initial, fetch),
            PreparedEntryKind::DefaultStore => {
                return Ok(BuiltDriverRoute::DefaultStore { target });
            }
        };
        let initial_access = initial.access;
        let kind = StorageKind::from_credential(&initial.credential);
        let session_weak = Arc::downgrade(&self.session);
        let routes_version_weak = Arc::downgrade(&self.routes_version);
        let policy_version_weak = Arc::downgrade(&self.policy_version);
        let session_key = (owner.clone(), place.clone());
        let policy_change = self.policy_change_callback();
        let owner_for_mismatch = owner.clone();
        let storage_changed = Arc::clone(&self.storage_changed);
        let on_storage_mismatch: CredentialChangeCallback = Arc::new(move || {
            lock_unpoisoned(&storage_changed).insert(owner_for_mismatch.clone());
        });

        let credentials = Arc::new_cyclic(|weak_creds: &Weak<SessionCredentials>| {
            let on_change = make_credential_change_hook(
                session_weak,
                routes_version_weak,
                policy_version_weak,
                session_key,
                Weak::clone(weak_creds),
            );
            SessionCredentials::new_driver(
                initial.clone(),
                fetch,
                Some(on_change),
                Some(policy_change),
                Some(on_storage_mismatch),
                self.factory.primary_handle(),
            )
        });

        let store_location = target_store_location(&target);
        let (read, write, write_multipart) =
            self.factory
                .build_driver_stores(&store_location, &kind, initial, &credentials)?;
        Ok(BuiltDriverRoute::Vended {
            target,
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
        owner: &TableOwnerKey,
        prepared: Vec<PreparedEntry>,
        explicit_write_not_issued: Option<(String, Option<Duration>)>,
    ) -> DataFusionResult<u64> {
        if explicit_write_not_issued.is_none()
            && let Some(generation) = self.try_reuse_compatible_routes(owner, &prepared)
        {
            return Ok(generation);
        }
        let built = prepared
            .into_iter()
            .map(|entry| self.build_driver_route(owner, entry))
            .collect::<DataFusionResult<Vec<_>>>()?;

        // Commit atomically under canonical `session -> stores` lock order.
        let mut session_guard = self.session();
        let mut stores = write_unpoisoned(&self.stores);
        let mut pending = PendingRoutingStores::new();
        let mut resolved = Vec::with_capacity(built.len());
        for item in built {
            let routing_store = pending.resolve(self, &stores, item.target())?;
            resolved.push((item, routing_store));
        }

        // All fallible work succeeded; enter transition guard and commit without failing.
        let mut session = PolicyTransitionGuard::enter(&self.policy_version, &mut session_guard);
        pending.commit(self, &mut stores);
        let had_storage_changed = lock_unpoisoned(&self.storage_changed).remove(owner);
        let all_read_only = resolved.iter().all(|(item, _)| match item {
            BuiltDriverRoute::Vended { initial_access, .. } => {
                *initial_access == StorageAccess::Read
            }
            BuiltDriverRoute::DefaultStore { .. } => true,
        });

        // When upgrading a write-declined `NotIssued` route to a vended `Read` route via
        // `install_all(Read)`, preserve active `write_not_issued` (and its shared
        // `NotIssuedState` + version so a tripped flag or TTL is never reset), sharing
        // that write overlay across all routes of `owner` (including out-of-root
        // locations such as `write.data.path` on another bucket).
        let preserved_write: Option<NotIssuedEntry> =
            if let Some((reason, ttl)) = explicit_write_not_issued {
                Some(NotIssuedEntry {
                    state: Arc::new(NotIssuedState::new(
                        reason,
                        ttl,
                        Some(self.policy_change_callback()),
                    )),
                    version: 0,
                })
            } else if !had_storage_changed && all_read_only {
                resolved.iter().find_map(|(item, _)| {
                    let BuiltDriverRoute::Vended { target, place, .. } = item else {
                        return None;
                    };
                    let key = (owner.clone(), place.clone());
                    let matched = session
                        .routes
                        .get(&key)
                        .and_then(SessionRoute::write_not_issued_entry)
                        .or_else(|| {
                            session
                                .routes
                                .iter()
                                .filter(|((route_owner, route_place), _)| {
                                    route_owner == owner
                                        && route_place.scheme == place.scheme
                                        && route_place.authority == place.authority
                                })
                                .find_map(|(_, route)| {
                                    if target.prefix.prefix_matches(&route.target.prefix) {
                                        route.write_not_issued_entry()
                                    } else {
                                        None
                                    }
                                })
                        })?;
                    matched.state.is_active().then(|| matched.clone())
                })
            } else {
                None
            };

        remove_owner_routes(&stores, owner);

        let preserved_any_write = preserved_write.is_some();
        let mut session_routes = Vec::with_capacity(resolved.len());
        for (item, routing_store) in resolved {
            match item {
                BuiltDriverRoute::DefaultStore { target } => {
                    routing_store.set_route(
                        target.prefix.clone(),
                        owner.clone(),
                        ReadRouteSpec::DefaultStore,
                        WriteRouteSpec::DefaultStore,
                    );
                    session_routes.push(SessionRoute {
                        target,
                        version: 0,
                        kind: SessionRouteKind::DefaultStore,
                    });
                }
                BuiltDriverRoute::Vended {
                    target,
                    place: _,
                    initial_access: _,
                    kind,
                    credentials,
                    read,
                    write,
                    write_multipart,
                } => {
                    let read_spec = ReadRouteSpec::Vended {
                        store: read,
                        cache_state: credentials.read.cache_state(),
                    };
                    let vended_write = (Arc::clone(&write), write_multipart.clone());
                    let driver = DriverVendedState {
                        kind,
                        credentials,
                        vended_write,
                    };
                    let route_kind = match &preserved_write {
                        Some(write_entry) => {
                            routing_store.set_route(
                                target.prefix.clone(),
                                owner.clone(),
                                read_spec,
                                WriteRouteSpec::NotIssued(Arc::clone(&write_entry.state)),
                            );
                            SessionRouteKind::VendedReadWriteNotIssued {
                                driver: Some(driver),
                                write: write_entry.clone(),
                            }
                        }
                        None => {
                            routing_store.set_route(
                                target.prefix.clone(),
                                owner.clone(),
                                read_spec,
                                WriteRouteSpec::Vended {
                                    store: write,
                                    multipart: write_multipart,
                                },
                            );
                            SessionRouteKind::Vended {
                                driver: Some(driver),
                            }
                        }
                    };
                    session_routes.push(SessionRoute {
                        target,
                        version: 0,
                        kind: route_kind,
                    });
                }
            }
        }
        Self::record_owner_routes_locked(&mut session, &self.routes_version, owner, session_routes);
        let generation = session.bump_owner_generation(owner);
        drop(stores);
        if !preserved_any_write {
            lock_unpoisoned(&self.reported_refused).remove(owner);
        }
        Ok(generation)
    }

    /// Replaces all routes of `owner` for the workers of the session in a single
    /// version bump, without evicting other owners that share the same canonical
    /// storage location.
    pub(super) fn record_owner_routes_locked(
        session: &mut SessionRoutes,
        routes_version: &AtomicU64,
        owner: &TableOwnerKey,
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
                let key = (owner.clone(), route.target.canonical_place());
                route.version = version;
                match &mut route.kind {
                    SessionRouteKind::Vended { .. } | SessionRouteKind::DefaultStore => {}
                    SessionRouteKind::VendedReadWriteNotIssued { write, .. } => {
                        if write.version == 0 {
                            write.version = version;
                        }
                    }
                    SessionRouteKind::NotIssued { entry, .. } => {
                        if entry.version == 0 {
                            entry.version = version;
                        }
                    }
                    SessionRouteKind::SplitNotIssued { read, write } => {
                        if read.version == 0 {
                            read.version = version;
                        }
                        if write.version == 0 {
                            write.version = version;
                        }
                    }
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

    fn try_overlay_split_not_issued(
        &self,
        session_guard: &mut SessionRoutes,
        stores: &StoreMap,
        overlay: SplitNotIssuedOverlay<'_>,
    ) -> Option<u64> {
        let SplitNotIssuedOverlay {
            owner,
            session_key,
            target,
            incoming_access,
            reason,
            ttl,
        } = overlay;
        let preserved = session_guard.routes.get(session_key).and_then(|route| {
            let entry = match (&route.kind, incoming_access) {
                (
                    SessionRouteKind::NotIssued {
                        access: StorageAccess::Read,
                        entry,
                    },
                    StorageAccess::ReadWrite,
                )
                | (
                    SessionRouteKind::SplitNotIssued { read: entry, .. },
                    StorageAccess::ReadWrite,
                )
                | (
                    SessionRouteKind::NotIssued {
                        access: StorageAccess::ReadWrite,
                        entry,
                    },
                    StorageAccess::Read,
                )
                | (SessionRouteKind::SplitNotIssued { write: entry, .. }, StorageAccess::Read) => {
                    Some(entry)
                }
                _ => None,
            }?;
            entry.state.is_active().then(|| entry.clone())
        })?;
        let store = stores.get_by_url(&target.store_url)?;
        let mut session = PolicyTransitionGuard::enter(&self.policy_version, session_guard);
        let new_state = Arc::new(NotIssuedState::new(
            reason.to_string(),
            ttl,
            Some(self.policy_change_callback()),
        ));
        let updated = match incoming_access {
            StorageAccess::ReadWrite => store.update_write_side(
                &target.prefix,
                owner,
                WriteRouteSpec::NotIssued(Arc::clone(&new_state)),
            ),
            StorageAccess::Read => store.update_read_side(
                &target.prefix,
                owner,
                ReadRouteSpec::NotIssued(Arc::clone(&new_state)),
            ),
        };
        if !updated {
            return None;
        }
        let next_version = session.version.saturating_add(1);
        let route = session.routes.get_mut(session_key)?;
        let new_entry = NotIssuedEntry {
            state: new_state,
            version: next_version,
        };
        route.kind = match incoming_access {
            StorageAccess::ReadWrite => SessionRouteKind::SplitNotIssued {
                read: preserved,
                write: new_entry,
            },
            StorageAccess::Read => SessionRouteKind::SplitNotIssued {
                read: new_entry,
                write: preserved,
            },
        };
        route.version = next_version;
        session.version = next_version;
        session.snapshot = None;
        self.routes_version.store(next_version, Ordering::Release);
        lock_unpoisoned(&self.storage_changed).remove(owner);
        Some(session.bump_owner_generation(owner))
    }
}
