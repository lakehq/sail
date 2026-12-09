// SPDX-License-Identifier: Apache-2.0

use std::collections::HashSet;
use std::sync::Arc;
use std::sync::atomic::Ordering;

use datafusion_common::{Result as DataFusionResult, plan_datafusion_err};
use object_store::ObjectStore;
use object_store::multipart::MultipartStore;
use sail_common::runtime::HandleExt;
use sail_common_datafusion::catalog::{StorageAccess, TableStorageCredentials};

use super::builders::{
    PendingRoutingStores, StoreFactory, create_vended_store, session_fetch_callback,
    target_store_location, wrap_path_style_bucket_if_needed,
};
use super::credentials::{CredentialCacheState, SessionCredentials, credential_error};
use super::routing::{NotIssuedState, PrefixRoutingObjectStore, ReadRouteSpec, WriteRouteSpec};
use super::state::{
    NotIssuedEntry, PolicyTransitionGuard, SessionRoute, SessionRouteKey, SessionRouteKind,
};
use super::types::{
    FailedNotIssuedRoute, SessionStorageCredentialFetch, StorageCredentialFetch,
    StorageCredentialsError, StorageCredentialsRequest, StorageKind, StorageRoute,
    StorageRouteMode, StorageRouteTarget, StorageRoutes, TableOwnerKey, VendedStoreRequest,
};
use super::{VendedObjectStores, write_unpoisoned};
use crate::layers::lazy::{LazyObjectStore, StorePairObjectStore};

pub(super) fn same_token(a: &[u8], b: &[u8]) -> bool {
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

enum WorkerRouteAction {
    /// Single-direction `NotIssued` ambient fallback (`Read` or `ReadWrite`).
    NotIssued {
        access: StorageAccess,
        state: Arc<NotIssuedState>,
    },
    /// Split `NotIssued` with independent read and write states.
    SplitNotIssued {
        read: Arc<NotIssuedState>,
        write: Arc<NotIssuedState>,
    },
    /// Vended `Read` paired with an ambient `Write` `NotIssued` overlay.
    VendedReadWriteNotIssued {
        read: Arc<dyn ObjectStore>,
        read_cache_state: Arc<CredentialCacheState>,
        write: Arc<NotIssuedState>,
    },
    /// Vended `Read` and `Write`.
    Vended {
        read: Arc<dyn ObjectStore>,
        read_cache_state: Arc<CredentialCacheState>,
        write: Arc<dyn ObjectStore>,
        write_multipart: Option<Arc<dyn MultipartStore>>,
    },
    /// Authoritative ambient default-store shadow route overriding a broader vended prefix.
    DefaultStore,
}

struct BuiltWorkerRoute {
    session_key: SessionRouteKey,
    target: StorageRouteTarget,
    owner: TableOwnerKey,
    version: u64,
    action: WorkerRouteAction,
}

impl VendedObjectStores {
    pub(super) fn routes_impl(&self) -> Option<Arc<StorageRoutes>> {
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
                    owner: owner.clone(),
                    target: route.target.clone(),
                    version: route.version,
                    mode: route.wire_mode(),
                })
                .collect::<Vec<_>>();
            // Deterministic order: by version added, then owner key, then target.
            routes.sort_by(|a, b| {
                a.version
                    .cmp(&b.version)
                    .then_with(|| a.owner.cmp(&b.owner))
                    .then_with(|| a.target.cmp(&b.target))
            });
            session.snapshot = Some(Arc::new(StorageRoutes {
                version: session.version,
                token: self.token.to_vec(),
                routes,
            }));
        }
        session.snapshot.clone()
    }

    pub(super) async fn credentials_impl(
        &self,
        request: &StorageCredentialsRequest,
    ) -> std::result::Result<TableStorageCredentials, StorageCredentialsError> {
        if request.token.is_empty() || !same_token(&request.token, &self.token) {
            return Err(StorageCredentialsError::Denied);
        }
        let unavailable_default = || {
            StorageCredentialsError::Unavailable(format!(
                "the session has no storage credentials for {}",
                request.target.store_url
            ))
        };
        let credentials = {
            let session = self.session();
            let req_place = request.target.canonical_place();
            let matched = session
                .routes
                .get(&(request.owner.clone(), req_place.clone()))
                .or_else(|| {
                    session
                        .routes
                        .iter()
                        .filter(|((owner, route_place), _)| {
                            owner == &request.owner
                                && route_place.scheme == req_place.scheme
                                && route_place.authority == req_place.authority
                        })
                        .filter_map(|(_, route)| {
                            if !request.target.prefix.prefix_matches(&route.target.prefix) {
                                return None;
                            }
                            let len = route.target.prefix.parts().count();
                            Some((len, route.version, route))
                        })
                        .max_by_key(|(len, version, _)| (*len, *version))
                        .map(|(_, _, route)| route)
                });
            match matched {
                Some(route) => match (&route.kind, request.access) {
                    (
                        SessionRouteKind::Vended {
                            driver: Some(driver),
                        },
                        _,
                    ) => Ok(Arc::clone(&driver.credentials)),
                    (
                        SessionRouteKind::VendedReadWriteNotIssued {
                            driver: Some(driver),
                            ..
                        },
                        StorageAccess::Read,
                    ) => Ok(Arc::clone(&driver.credentials)),
                    // Defense-in-depth: reject requests for a direction whose route is
                    // `NotIssued` without calling the catalog.
                    (
                        SessionRouteKind::VendedReadWriteNotIssued { write, .. },
                        StorageAccess::ReadWrite,
                    ) => Err(StorageCredentialsError::Unavailable(
                        write.state.reason().to_string(),
                    )),
                    (SessionRouteKind::NotIssued { access, entry }, req_access)
                        if *access == req_access =>
                    {
                        Err(StorageCredentialsError::Unavailable(
                            entry.state.reason().to_string(),
                        ))
                    }
                    (SessionRouteKind::SplitNotIssued { read, .. }, StorageAccess::Read) => Err(
                        StorageCredentialsError::Unavailable(read.state.reason().to_string()),
                    ),
                    (SessionRouteKind::SplitNotIssued { write, .. }, StorageAccess::ReadWrite) => {
                        Err(StorageCredentialsError::Unavailable(
                            write.state.reason().to_string(),
                        ))
                    }
                    _ => Err(unavailable_default()),
                },
                None => Err(unavailable_default()),
            }
        }?;
        credentials
            .get(request.access)
            .await
            .map_err(StorageCredentialsError::Unavailable)
    }

    fn build_worker_route_action(
        &self,
        token: &Arc<[u8]>,
        route: &StorageRoute,
        fetch: &SessionStorageCredentialFetch,
    ) -> WorkerRouteAction {
        match &route.mode {
            StorageRouteMode::NotIssued { access, reason } => WorkerRouteAction::NotIssued {
                access: *access,
                state: Arc::new(NotIssuedState::new(
                    reason.clone(),
                    None,
                    Some(self.policy_change_callback()),
                )),
            },
            StorageRouteMode::SplitNotIssued {
                read_reason,
                write_reason,
            } => WorkerRouteAction::SplitNotIssued {
                read: Arc::new(NotIssuedState::new(
                    read_reason.clone(),
                    None,
                    Some(self.policy_change_callback()),
                )),
                write: Arc::new(NotIssuedState::new(
                    write_reason.clone(),
                    None,
                    Some(self.policy_change_callback()),
                )),
            },
            StorageRouteMode::DefaultStore => WorkerRouteAction::DefaultStore,
            StorageRouteMode::Vended | StorageRouteMode::VendedReadWriteNotIssued { .. } => {
                let cred_fetch: StorageCredentialFetch = {
                    let fetch = Arc::clone(fetch);
                    let request = StorageCredentialsRequest {
                        token: Arc::clone(token),
                        owner: route.owner.clone(),
                        target: route.target.clone(),
                        access: StorageAccess::Read,
                    };
                    Arc::new(move |access| {
                        fetch(StorageCredentialsRequest {
                            access,
                            ..request.clone()
                        })
                    })
                };
                // Single worker-side credential cache with centralized `StorageKind`
                // validation and `policy_version` notification on cold init, rotation,
                // and mismatch invalidation.
                let credentials = Arc::new(SessionCredentials::new_worker(
                    cred_fetch,
                    Some(self.policy_change_callback()),
                    self.factory.primary_handle(),
                ));
                let read_cache_state = credentials.read.cache_state();
                let store_location = target_store_location(&route.target);
                let make_lazy = |access: StorageAccess| {
                    let factory = Arc::clone(&self.factory);
                    let location = store_location.clone();
                    let credentials = Arc::clone(&credentials);
                    Arc::new(LazyObjectStore::new(move || {
                        let factory = Arc::clone(&factory);
                        let location = location.clone();
                        let credentials = Arc::clone(&credentials);
                        let primary = factory.primary_handle();
                        let init = async move {
                            let initial = credentials
                                .get_for_store(access)
                                .await
                                .map_err(credential_error)?;
                            let kind = StorageKind::from_credential(&initial.credential);
                            let (store, multipart) = match factory.as_ref() {
                                StoreFactory::Default { runtime, regions } => create_vended_store(
                                    runtime,
                                    regions,
                                    &location,
                                    &kind,
                                    credentials.provider(access),
                                )?,
                                StoreFactory::Custom(factory) => {
                                    let fetch = session_fetch_callback(Arc::clone(&credentials));
                                    let store = factory(VendedStoreRequest {
                                        location: &location,
                                        access,
                                        kind: &kind,
                                        initial: Some(initial),
                                        fetch,
                                    })?;
                                    wrap_path_style_bucket_if_needed(&location, (store, None))
                                }
                            };
                            Ok(StorePairObjectStore::new(store, multipart))
                        };
                        async move {
                            if let Some(primary) = primary {
                                primary.run(init).await.map_err(object_store::Error::from)?
                            } else {
                                init.await
                            }
                        }
                    }))
                };
                let read_lazy = make_lazy(StorageAccess::Read);
                if let StorageRouteMode::VendedReadWriteNotIssued { write_reason } = &route.mode {
                    return WorkerRouteAction::VendedReadWriteNotIssued {
                        read: read_lazy as Arc<dyn ObjectStore>,
                        read_cache_state,
                        write: Arc::new(NotIssuedState::new(
                            write_reason.clone(),
                            None,
                            Some(self.policy_change_callback()),
                        )),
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
        }
    }

    pub(super) fn apply_routes_impl(
        &self,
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
        let mut session_guard = self.session();
        let token = match &session_guard.token {
            Some(token) if !same_token(token, &routes.token) => {
                return Err(plan_datafusion_err!(
                    "the storage routes are not from the session of the worker"
                ));
            }
            Some(_) if routes.version <= session_guard.version => return Ok(()),
            Some(token) => Arc::clone(token),
            None => Arc::from(routes.token.as_slice()),
        };
        let prepared = routes
            .routes
            .iter()
            .map(|route| {
                if route.target.store_url.cannot_be_a_base() {
                    return Err(plan_datafusion_err!(
                        "invalid storage location {}",
                        route.target.store_url
                    ));
                }
                let place = route.target.canonical_place();
                Ok((route, place))
            })
            .collect::<DataFusionResult<Vec<_>>>()?;

        let mut stores = write_unpoisoned(&self.stores);
        let mut keep_keys: HashSet<SessionRouteKey> = HashSet::new();
        let mut removed_keys: Vec<SessionRouteKey> = Vec::new();
        for (key, existing) in &session_guard.routes {
            let (owner, place) = key;
            let unchanged = prepared.iter().any(|(x, x_place)| {
                &x.owner == owner && x_place == place && existing.matches_wire(x)
            });
            if unchanged {
                keep_keys.insert(key.clone());
            } else {
                removed_keys.push(key.clone());
            }
        }

        // Prepare every fallible routing-store lookup and credential provider BEFORE
        // entering `PolicyTransitionGuard` or mutating `session`, `stores`, or routing stores.
        let mut pending = PendingRoutingStores::new();
        let mut seen_new_keys: HashSet<SessionRouteKey> = HashSet::new();
        let mut to_install: Vec<(BuiltWorkerRoute, Arc<PrefixRoutingObjectStore>)> = Vec::new();
        for (route, place) in prepared {
            let session_key = (route.owner.clone(), place);
            if keep_keys.contains(&session_key) || !seen_new_keys.insert(session_key.clone()) {
                continue;
            }
            let routing_store = pending.resolve(self, &stores, &route.target)?;
            let action = self.build_worker_route_action(&token, route, fetch);
            to_install.push((
                BuiltWorkerRoute {
                    session_key,
                    target: route.target.clone(),
                    owner: route.owner.clone(),
                    version: route.version,
                    action,
                },
                routing_store,
            ));
        }

        // All fallible operations succeeded; enter transition guard and commit atomically.
        let mut session = PolicyTransitionGuard::enter(&self.policy_version, &mut session_guard);
        pending.commit(self, &mut stores);
        for key in removed_keys {
            if let Some(removed) = session.routes.remove(&key) {
                let (owner, _) = key;
                if let Some(store) = stores.get_by_url(&removed.target.store_url) {
                    store.remove_route(&removed.target.prefix, &owner);
                }
            }
        }
        for (item, routing_store) in to_install {
            let version = item.version;
            let kind = match item.action {
                WorkerRouteAction::NotIssued { access, state } => {
                    routing_store.set_route(
                        item.target.prefix.clone(),
                        item.owner,
                        ReadRouteSpec::NotIssued(Arc::clone(&state)),
                        WriteRouteSpec::NotIssued(Arc::clone(&state)),
                    );
                    SessionRouteKind::NotIssued {
                        access,
                        entry: NotIssuedEntry { state, version },
                    }
                }
                WorkerRouteAction::SplitNotIssued { read, write } => {
                    routing_store.set_route(
                        item.target.prefix.clone(),
                        item.owner,
                        ReadRouteSpec::NotIssued(Arc::clone(&read)),
                        WriteRouteSpec::NotIssued(Arc::clone(&write)),
                    );
                    SessionRouteKind::SplitNotIssued {
                        read: NotIssuedEntry {
                            state: read,
                            version,
                        },
                        write: NotIssuedEntry {
                            state: write,
                            version,
                        },
                    }
                }
                WorkerRouteAction::VendedReadWriteNotIssued {
                    read,
                    read_cache_state,
                    write,
                } => {
                    routing_store.set_route(
                        item.target.prefix.clone(),
                        item.owner,
                        ReadRouteSpec::Vended {
                            store: read,
                            cache_state: read_cache_state,
                        },
                        WriteRouteSpec::NotIssued(Arc::clone(&write)),
                    );
                    SessionRouteKind::VendedReadWriteNotIssued {
                        driver: None,
                        write: NotIssuedEntry {
                            state: write,
                            version,
                        },
                    }
                }
                WorkerRouteAction::Vended {
                    read,
                    read_cache_state,
                    write,
                    write_multipart,
                } => {
                    routing_store.set_route(
                        item.target.prefix.clone(),
                        item.owner,
                        ReadRouteSpec::Vended {
                            store: read,
                            cache_state: read_cache_state,
                        },
                        WriteRouteSpec::Vended {
                            store: write,
                            multipart: write_multipart,
                        },
                    );
                    SessionRouteKind::Vended { driver: None }
                }
                WorkerRouteAction::DefaultStore => {
                    routing_store.set_route(
                        item.target.prefix.clone(),
                        item.owner,
                        ReadRouteSpec::DefaultStore,
                        WriteRouteSpec::DefaultStore,
                    );
                    SessionRouteKind::DefaultStore
                }
            };
            session.routes.insert(
                item.session_key,
                SessionRoute {
                    target: item.target,
                    version,
                    kind,
                },
            );
        }
        session.version = routes.version;
        session.token = Some(token);
        self.routes_version.store(routes.version, Ordering::Release);
        Ok(())
    }

    pub(super) fn take_failed_not_issued_routes_impl(
        &self,
    ) -> Option<(Arc<[u8]>, Vec<FailedNotIssuedRoute>)> {
        if self.routes_version.load(Ordering::Acquire) == 0 {
            return None;
        }
        let session = self.session();
        let token = session.token.as_ref().map(Arc::clone)?;
        let mut failed = Vec::new();
        for ((owner, _), route) in &session.routes {
            match &route.kind {
                SessionRouteKind::Vended { .. } | SessionRouteKind::DefaultStore => {}
                SessionRouteKind::VendedReadWriteNotIssued { write, .. } => {
                    if write.state.take_unreported() {
                        failed.push(FailedNotIssuedRoute {
                            owner: owner.clone(),
                            target: route.target.clone(),
                            access: StorageAccess::ReadWrite,
                            version: route.version,
                        });
                    }
                }
                SessionRouteKind::NotIssued { access, entry } => {
                    if entry.state.take_unreported() {
                        failed.push(FailedNotIssuedRoute {
                            owner: owner.clone(),
                            target: route.target.clone(),
                            access: *access,
                            version: route.version,
                        });
                    }
                }
                SessionRouteKind::SplitNotIssued { read, write } => {
                    if read.state.take_unreported() {
                        failed.push(FailedNotIssuedRoute {
                            owner: owner.clone(),
                            target: route.target.clone(),
                            access: StorageAccess::Read,
                            version: route.version,
                        });
                    }
                    if write.state.take_unreported() {
                        failed.push(FailedNotIssuedRoute {
                            owner: owner.clone(),
                            target: route.target.clone(),
                            access: StorageAccess::ReadWrite,
                            version: route.version,
                        });
                    }
                }
            }
        }
        if failed.is_empty() {
            return None;
        }
        failed.sort();
        failed.dedup();
        Some((token, failed))
    }

    pub(super) fn invalidate_not_issued_routes_impl(
        &self,
        token: &[u8],
        routes: &[FailedNotIssuedRoute],
    ) -> std::result::Result<(), StorageCredentialsError> {
        // Authenticate BEFORE `routes.is_empty()` or `routes_version == 0` so forged or
        // empty tokens are always rejected without acting as a session-state oracle.
        if token.is_empty() || !same_token(token, &self.token) {
            return Err(StorageCredentialsError::Denied);
        }
        if routes.is_empty() || self.routes_version.load(Ordering::Acquire) == 0 {
            return Ok(());
        }
        let mut session_guard = self.session();
        let session = PolicyTransitionGuard::enter(&self.policy_version, &mut session_guard);
        let mut invalidated_write_owners: Vec<(TableOwnerKey, u64)> = Vec::new();

        for failed in routes {
            let req_place = failed.target.canonical_place();
            let req_prefix = &failed.target.prefix;

            for ((route_owner, route_place), route) in &session.routes {
                if route_owner != &failed.owner
                    || route_place.scheme != req_place.scheme
                    || route_place.authority != req_place.authority
                {
                    continue;
                }
                if !req_prefix.prefix_matches(&route.target.prefix) {
                    continue;
                }
                match (&route.kind, failed.access) {
                    (SessionRouteKind::Vended { .. } | SessionRouteKind::DefaultStore, _)
                    | (SessionRouteKind::VendedReadWriteNotIssued { .. }, StorageAccess::Read) => {}
                    (
                        SessionRouteKind::VendedReadWriteNotIssued { write, .. },
                        StorageAccess::ReadWrite,
                    ) => {
                        if write.version != 0 && failed.version >= write.version {
                            write.state.mark_failed();
                            invalidated_write_owners.push((failed.owner.clone(), failed.version));
                        }
                    }
                    (SessionRouteKind::NotIssued { access, entry }, failed_access)
                        if *access == failed_access =>
                    {
                        if entry.version != 0 && failed.version >= entry.version {
                            entry.state.mark_failed();
                            if failed_access == StorageAccess::ReadWrite {
                                invalidated_write_owners
                                    .push((failed.owner.clone(), failed.version));
                            }
                        }
                    }
                    (SessionRouteKind::NotIssued { .. }, _) => {}
                    (SessionRouteKind::SplitNotIssued { read, write }, StorageAccess::Read) => {
                        // Invariant (a): on `SplitNotIssued`, a `Read` failure MUST also
                        // invalidate `ReadWrite` so subsequent write retries do not stay
                        // locked out behind a read-phase storage error.
                        if read.version != 0 && failed.version >= read.version {
                            read.state.mark_failed();
                            if write.version != 0 && failed.version >= write.version {
                                write.state.mark_failed();
                                invalidated_write_owners
                                    .push((failed.owner.clone(), failed.version));
                            }
                        }
                    }
                    (SessionRouteKind::SplitNotIssued { write, .. }, StorageAccess::ReadWrite) => {
                        if write.version != 0 && failed.version >= write.version {
                            write.state.mark_failed();
                            invalidated_write_owners.push((failed.owner.clone(), failed.version));
                        }
                    }
                }
            }
        }

        // Invariant (b): owner-wide write-invalidation sweep across all routes of `owner`
        // (e.g. table root and out-of-root `write.data.path` on another bucket).
        for (owner, failed_version) in invalidated_write_owners {
            for ((route_owner, _), route) in &session.routes {
                if route_owner != &owner {
                    continue;
                }
                if let Some(write) = route.write_not_issued_entry()
                    && write.version != 0
                    && failed_version >= write.version
                {
                    write.state.mark_failed();
                }
            }
        }

        Ok(())
    }
}
