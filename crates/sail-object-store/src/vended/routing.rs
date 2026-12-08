// SPDX-License-Identifier: Apache-2.0

use std::collections::HashSet;
use std::fmt;
use std::ops::Range;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, RwLock};
use std::time::Duration;

use futures::StreamExt;
use futures::stream::BoxStream;
use object_store::multipart::{MultipartStore, PartId};
use object_store::path::Path;
use object_store::{
    CopyOptions, GetOptions, GetResult, ListResult, MultipartId, MultipartUpload, ObjectMeta,
    ObjectStore, PutMultipartOptions, PutOptions, PutPayload, PutResult, RenameOptions, Result,
    UploadPart,
};
use tonic::codegen::Bytes;

use super::credentials::{CredentialCacheEpoch, CredentialCacheState, PolicyChangeCallback};
use super::types::TableOwnerKey;
use super::{read_unpoisoned, write_unpoisoned};
use crate::StoreWithMultipart;

/// The number of locations that are grouped by object store when they are deleted.
const DELETE_GROUP_SIZE: usize = 1000;
/// Sentinel `until_ns` value indicating no negative-cache TTL is attached to a [`NotIssuedState`].
const NO_TTL_OFFSET_NS: u64 = u64::MAX;

static NEXT_STORE_ID: AtomicU64 = AtomicU64::new(1);

/// Identifies a specific active read route and its live credential epoch.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct RouteReadToken {
    pub read_cache_seq: u64,
    pub credential_epoch: u64,
}

impl fmt::Display for RouteReadToken {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}.{}", self.read_cache_seq, self.credential_epoch)
    }
}

/// Identifies a cold uninitialized vended read route (`epoch == 0 && !invalidated`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct ColdReadRouteToken {
    pub instance_id: u64,
    pub store_id: u64,
    pub read_cache_seq: u64,
}

/// Cache isolation scope identifying the active vended route (or subtree of routes)
/// selected by a [`PrefixRoutingObjectStore`] within a session's [`super::VendedObjectStores`].
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum RouteCacheScope {
    Route {
        instance_id: u64,
        store_id: u64,
        token: RouteReadToken,
    },
    Subtree {
        instance_id: u64,
        store_id: u64,
        matching: Option<RouteReadToken>,
        descendants: Vec<RouteReadToken>,
    },
}

impl fmt::Display for RouteCacheScope {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Route {
                instance_id,
                store_id,
                token,
            } => write!(f, "vended {instance_id}:{store_id}:{token}"),
            Self::Subtree {
                instance_id,
                store_id,
                matching,
                descendants,
            } => {
                write!(f, "vended {instance_id}:{store_id}:sub:")?;
                if let Some(token) = matching {
                    write!(f, "{token}")?;
                }
                write!(f, ":")?;
                for (idx, token) in descendants.iter().enumerate() {
                    if idx > 0 {
                        write!(f, ",")?;
                    }
                    write!(f, "{token}")?;
                }
                Ok(())
            }
        }
    }
}

/// Cache isolation decision for a path or listing prefix in [`super::VendedObjectStores`].
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum RouteCachePolicy {
    /// Served by the ambient default store with no active route covering or beneath the path.
    Ambient,
    /// Scoped to the active route (or subtree of routes) and live credential epoch(s).
    Scoped(RouteCacheScope),
    /// Must bypass caches (cold uninitialized worker route, expired or invalidated credential,
    /// odd in-flight transition, or tripped `NotIssued` fallback).
    Bypass,
}

/// An immediate child prefix under a parent prefix that leads to at least one active
/// descendant read route backed by an underlying object store distinct from the parent's.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DescendantReadChild {
    pub path: Path,
    pub has_own_reader: bool,
}

/// Shared atomic state for a `NotIssued` ambient fallback route, owned directly by
/// `SessionRoute` and shared into [`PrefixRoutingObjectStore`] and [`NotIssued`].
///
/// Tracks the refusal reason, optional monotonic negative-cache TTL relative to a
/// per-instance `origin`, sticky access-failure state, edge-triggered worker reporting,
/// and policy-version notification on failure.
pub(super) struct NotIssuedState {
    reason: Arc<str>,
    origin: tokio::time::Instant,
    /// Nanoseconds relative to `self.origin`, or [`NO_TTL_OFFSET_NS`] when no TTL is set.
    until_ns: AtomicU64,
    /// Sticky flag recording that an access-related error occurred (or was reported by a worker).
    failed: AtomicBool,
    /// Edge-triggered flag drained by worker failure reporting without clearing `failed`.
    unreported: AtomicBool,
    on_policy_change: Option<PolicyChangeCallback>,
}

impl fmt::Debug for NotIssuedState {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("NotIssuedState")
            .field("reason", &self.reason)
            .field("has_ttl", &self.has_ttl())
            .field("expired", &self.is_expired())
            .field("failed", &self.is_failed())
            .field("unreported", &self.unreported.load(Ordering::Acquire))
            .finish()
    }
}

impl NotIssuedState {
    pub(super) fn new(
        reason: impl Into<Arc<str>>,
        ttl: Option<Duration>,
        on_policy_change: Option<PolicyChangeCallback>,
    ) -> Self {
        let origin = tokio::time::Instant::now();
        let until_ns = Self::encode_ttl(ttl);
        Self {
            reason: reason.into(),
            origin,
            until_ns: AtomicU64::new(until_ns),
            failed: AtomicBool::new(false),
            unreported: AtomicBool::new(false),
            on_policy_change,
        }
    }

    fn encode_ttl(ttl: Option<Duration>) -> u64 {
        match ttl {
            None => NO_TTL_OFFSET_NS,
            Some(duration) => u64::try_from(duration.as_nanos())
                .unwrap_or(NO_TTL_OFFSET_NS - 1)
                .min(NO_TTL_OFFSET_NS - 1),
        }
    }

    pub(super) fn reason(&self) -> &str {
        &self.reason
    }

    fn reason_arc(&self) -> Arc<str> {
        Arc::clone(&self.reason)
    }

    pub(super) fn has_ttl(&self) -> bool {
        self.until_ns.load(Ordering::Acquire) != NO_TTL_OFFSET_NS
    }

    pub(super) fn is_failed(&self) -> bool {
        self.failed.load(Ordering::Acquire)
    }

    pub(super) fn is_expired(&self) -> bool {
        let until_ns = self.until_ns.load(Ordering::Acquire);
        if until_ns == NO_TTL_OFFSET_NS {
            return false;
        }
        let elapsed_ns = u64::try_from(
            tokio::time::Instant::now()
                .saturating_duration_since(self.origin)
                .as_nanos(),
        )
        .unwrap_or(u64::MAX);
        elapsed_ns >= until_ns
    }

    /// Whether this `NotIssued` route is still active (not failed and TTL not expired).
    /// TTL-less routes remain active until [`Self::mark_failed`] is called.
    pub(super) fn is_active(&self) -> bool {
        !self.is_failed() && !self.is_expired()
    }

    /// Whether this `NotIssued` route carries a live negative-cache TTL that has neither
    /// expired nor failed.
    pub(super) fn is_remembered(&self) -> bool {
        self.has_ttl() && self.is_active()
    }

    /// Marks this `NotIssued` state as failed, immediately invalidates its TTL, arms the
    /// worker reporting flag, and invokes `on_policy_change` so `policy_version` advances.
    ///
    /// Shared by both local `NotIssued<S>` error interception and driver-side worker failure
    /// invalidation so both paths maintain identical cache-bypass and `policy_version` semantics.
    pub(super) fn mark_failed(&self) {
        self.failed.store(true, Ordering::Release);
        self.unreported.store(true, Ordering::Release);
        self.until_ns.store(0, Ordering::Release);
        if let Some(on_policy_change) = &self.on_policy_change {
            on_policy_change();
        }
    }

    /// Atomically drains the edge-triggered worker reporting flag while keeping the sticky
    /// `failed` state intact for cache bypass.
    pub(super) fn take_unreported(&self) -> bool {
        self.unreported.swap(false, Ordering::AcqRel)
    }
}

/// Typed error returned by ambient fallback object stores when an access-related
/// storage error occurs on a `NotIssued` route.
///
/// Preserves the underlying error type and [`std::error::Error::source`] chain while
/// including the catalog's refusal reason in its display output.
#[derive(Debug)]
pub(super) struct NotIssuedError {
    reason: Arc<str>,
    source: Box<dyn std::error::Error + Send + Sync + 'static>,
}

impl NotIssuedError {
    pub(super) fn new(
        source: Box<dyn std::error::Error + Send + Sync + 'static>,
        reason: Arc<str>,
    ) -> Self {
        Self { reason, source }
    }
}

impl fmt::Display for NotIssuedError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{} ({})", self.source, self.reason)
    }
}

impl std::error::Error for NotIssuedError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(self.source.as_ref())
    }
}

fn explain_not_issued(state: &NotIssuedState, error: object_store::Error) -> object_store::Error {
    use object_store::Error;

    let explain = |source| -> Box<dyn std::error::Error + Send + Sync> {
        state.mark_failed();
        Box::new(NotIssuedError::new(source, state.reason_arc()))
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

/// Wraps an object store, multipart store, or multipart upload that accesses a location
/// for which the catalog issued no storage credentials with the environment's store,
/// wrapping access-related errors in [`NotIssuedError`] and marking the shared
/// [`NotIssuedState`] failed. Other errors, such as `NotFound`, are returned unchanged.
#[derive(Debug)]
struct NotIssued<S> {
    inner: S,
    state: Arc<NotIssuedState>,
}

impl<S> NotIssued<S> {
    fn explained<T>(&self, result: Result<T>) -> Result<T> {
        result.map_err(|e| explain_not_issued(&self.state, e))
    }
}

impl NotIssued<Arc<dyn ObjectStore>> {
    fn explained_stream<T: 'static>(
        &self,
        stream: BoxStream<'static, Result<T>>,
    ) -> BoxStream<'static, Result<T>> {
        let state = Arc::clone(&self.state);
        stream
            .map(move |result| result.map_err(|e| explain_not_issued(&state, e)))
            .boxed()
    }
}

impl fmt::Display for NotIssued<Arc<dyn ObjectStore>> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.inner.fmt(f)
    }
}

#[async_trait::async_trait]
#[warn(clippy::missing_trait_methods)]
impl ObjectStore for NotIssued<Arc<dyn ObjectStore>> {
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
        let inner = self.explained(self.inner.put_multipart_opts(location, opts).await)?;
        Ok(Box::new(NotIssued {
            inner,
            state: Arc::clone(&self.state),
        }))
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

#[async_trait::async_trait]
#[warn(clippy::missing_trait_methods)]
impl MultipartUpload for NotIssued<Box<dyn MultipartUpload>> {
    fn put_part(&mut self, data: PutPayload) -> UploadPart {
        let part = self.inner.put_part(data);
        let state = Arc::clone(&self.state);
        Box::pin(async move { part.await.map_err(|e| explain_not_issued(&state, e)) })
    }

    async fn complete(&mut self) -> Result<PutResult> {
        let result = self.inner.complete().await;
        self.explained(result)
    }

    async fn abort(&mut self) -> Result<()> {
        let result = self.inner.abort().await;
        self.explained(result)
    }
}

#[async_trait::async_trait]
#[warn(clippy::missing_trait_methods)]
impl MultipartStore for NotIssued<Arc<dyn MultipartStore>> {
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

/// Caller specification for installing or updating the read side of a prefix route.
#[derive(Clone)]
pub(super) enum ReadRouteSpec {
    Vended {
        store: Arc<dyn ObjectStore>,
        cache_state: Arc<CredentialCacheState>,
    },
    NotIssued(Arc<NotIssuedState>),
    DefaultStore,
}

/// Caller specification for installing or updating the write side of a prefix route.
#[derive(Clone)]
pub(super) enum WriteRouteSpec {
    Vended {
        store: Arc<dyn ObjectStore>,
        multipart: Option<Arc<dyn MultipartStore>>,
    },
    NotIssued(Arc<NotIssuedState>),
    DefaultStore,
}

#[derive(Clone)]
enum ReadRouteSide {
    Vended {
        store: Arc<dyn ObjectStore>,
        cache_state: Arc<CredentialCacheState>,
    },
    NotIssued {
        store: Arc<dyn ObjectStore>,
        state: Arc<NotIssuedState>,
    },
    DefaultStore {
        store: Arc<dyn ObjectStore>,
    },
}

impl ReadRouteSide {
    fn is_vended(&self) -> bool {
        matches!(self, Self::Vended { .. })
    }

    fn store(&self) -> &Arc<dyn ObjectStore> {
        match self {
            Self::Vended { store, .. }
            | Self::NotIssued { store, .. }
            | Self::DefaultStore { store } => store,
        }
    }
}

impl fmt::Debug for ReadRouteSide {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Vended { store, cache_state } => f
                .debug_struct("Vended")
                .field("store", store)
                .field("cache_state", cache_state)
                .finish(),
            Self::NotIssued { store, state } => f
                .debug_struct("NotIssued")
                .field("store", store)
                .field("state", state)
                .finish(),
            Self::DefaultStore { store } => f
                .debug_struct("DefaultStore")
                .field("store", store)
                .finish(),
        }
    }
}

#[derive(Clone)]
enum WriteRouteSide {
    Vended {
        store: Arc<dyn ObjectStore>,
        multipart: Option<Arc<dyn MultipartStore>>,
    },
    NotIssued {
        store: Arc<dyn ObjectStore>,
        multipart: Option<Arc<dyn MultipartStore>>,
    },
    DefaultStore {
        store: Arc<dyn ObjectStore>,
        multipart: Option<Arc<dyn MultipartStore>>,
    },
}

impl WriteRouteSide {
    fn is_vended(&self) -> bool {
        matches!(self, Self::Vended { .. })
    }

    fn store(&self) -> &Arc<dyn ObjectStore> {
        match self {
            Self::Vended { store, .. }
            | Self::NotIssued { store, .. }
            | Self::DefaultStore { store, .. } => store,
        }
    }

    fn multipart(&self) -> Option<&Arc<dyn MultipartStore>> {
        match self {
            Self::Vended { multipart, .. }
            | Self::NotIssued { multipart, .. }
            | Self::DefaultStore { multipart, .. } => multipart.as_ref(),
        }
    }
}

impl fmt::Debug for WriteRouteSide {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Vended { store, multipart } => f
                .debug_struct("Vended")
                .field("store", store)
                .field("multipart", &multipart.is_some())
                .finish(),
            Self::NotIssued { store, multipart } => f
                .debug_struct("NotIssued")
                .field("store", store)
                .field("multipart", &multipart.is_some())
                .finish(),
            Self::DefaultStore { store, multipart } => f
                .debug_struct("DefaultStore")
                .field("store", store)
                .field("multipart", &multipart.is_some())
                .finish(),
        }
    }
}

#[derive(Clone)]
struct Route {
    prefix: Path,
    prefix_len: usize,
    owner: TableOwnerKey,
    /// Strictly for descending read-route priority ordering.
    read_seq: u64,
    /// Decoupled monotonic sequence embedded in [`RouteReadToken`] to prevent ABA
    /// cache collisions on shadow/unshadow without disturbing `read_seq` priority.
    read_cache_seq: u64,
    write_seq: u64,
    read: ReadRouteSide,
    write: WriteRouteSide,
}

impl fmt::Debug for Route {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Route")
            .field("prefix", &self.prefix)
            .field("prefix_len", &self.prefix_len)
            .field("owner", &self.owner)
            .field("read_seq", &self.read_seq)
            .field("read_cache_seq", &self.read_cache_seq)
            .field("write_seq", &self.write_seq)
            .field("read", &self.read)
            .field("write", &self.write)
            .finish()
    }
}

#[derive(Clone, Debug)]
struct RouteTable {
    /// Sorted by `(prefix_len DESC, read.is_vended() DESC, read_seq DESC)`.
    read: Arc<[Route]>,
    /// Sorted by `(prefix_len DESC, write.is_vended() DESC, write_seq DESC)`.
    write: Arc<[Route]>,
}

impl Default for RouteTable {
    fn default() -> Self {
        Self {
            read: Arc::from([]),
            write: Arc::from([]),
        }
    }
}

/// Selects the highest-priority route matching `location`.
///
/// `routes` is pre-sorted by descending `prefix_len`, then vended routes before
/// non-vended (`NotIssued` / `DefaultStore`) routes, then descending insertion
/// sequence for the corresponding direction, so the first match is guaranteed to
/// be the highest-priority route.
fn select_route<'a>(routes: &'a [Route], location: &Path) -> Option<&'a Route> {
    routes
        .iter()
        .find(|route| location.prefix_matches(&route.prefix))
}

enum ResolvedReadToken {
    Ambient,
    Scoped(RouteReadToken),
    Bypass,
}

fn resolve_route_token(route: &Route, now: &mut Option<tokio::time::Instant>) -> ResolvedReadToken {
    match &route.read {
        ReadRouteSide::Vended { cache_state, .. } => match cache_state.live_epoch(now) {
            Some(credential_epoch) => ResolvedReadToken::Scoped(RouteReadToken {
                read_cache_seq: route.read_cache_seq,
                credential_epoch,
            }),
            None => ResolvedReadToken::Bypass,
        },
        ReadRouteSide::NotIssued { state, .. } => {
            if state.is_failed() {
                ResolvedReadToken::Bypass
            } else {
                ResolvedReadToken::Scoped(RouteReadToken {
                    read_cache_seq: route.read_cache_seq,
                    credential_epoch: 0,
                })
            }
        }
        ReadRouteSide::DefaultStore { .. } => ResolvedReadToken::Ambient,
    }
}

fn build_route_table(mut read_routes: Vec<Route>) -> RouteTable {
    let mut write_routes = read_routes.clone();
    read_routes.sort_by(|a, b| {
        b.prefix_len
            .cmp(&a.prefix_len)
            .then_with(|| b.read.is_vended().cmp(&a.read.is_vended()))
            .then_with(|| b.read_seq.cmp(&a.read_seq))
    });
    write_routes.sort_by(|a, b| {
        b.prefix_len
            .cmp(&a.prefix_len)
            .then_with(|| b.write.is_vended().cmp(&a.write.is_vended()))
            .then_with(|| b.write_seq.cmp(&a.write_seq))
    });
    RouteTable {
        read: Arc::from(read_routes),
        write: Arc::from(write_routes),
    }
}

/// An object store that accesses the locations under registered path prefixes
/// with the object stores registered for the prefix, and all other locations with
/// the default object store.
///
/// Each prefix has an object store for reading and an object store (plus optional
/// [`MultipartStore`]) for writing, so that write credentials are only needed when
/// the location is written, while preserving multipart uploads for both vended and
/// non-vended paths in the same bucket.
pub(crate) struct PrefixRoutingObjectStore {
    store_id: u64,
    default: Arc<dyn ObjectStore>,
    default_multipart: Option<Arc<dyn MultipartStore>>,
    /// Pre-sorted directional route views for O(1)-per-route lookup and lock-free
    /// snapshot sharing in `delete_stream`.
    routes: RwLock<RouteTable>,
    next_seq: AtomicU64,
    next_read_cache_seq: AtomicU64,
}

impl fmt::Debug for PrefixRoutingObjectStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PrefixRoutingObjectStore")
            .field("store_id", &self.store_id)
            .field("default", &self.default)
            .field("default_multipart", &self.default_multipart.is_some())
            .field("routes", &*read_unpoisoned(&self.routes))
            .finish()
    }
}

impl PrefixRoutingObjectStore {
    #[cfg(test)]
    pub(super) fn new(default: Arc<dyn ObjectStore>) -> Self {
        Self::with_multipart(default, None)
    }

    pub(super) fn with_multipart(
        default: Arc<dyn ObjectStore>,
        default_multipart: Option<Arc<dyn MultipartStore>>,
    ) -> Self {
        Self {
            store_id: NEXT_STORE_ID.fetch_add(1, Ordering::Relaxed),
            default,
            default_multipart,
            routes: RwLock::new(RouteTable::default()),
            next_seq: AtomicU64::new(1),
            next_read_cache_seq: AtomicU64::new(1),
        }
    }

    /// Returns the ambient default object store and its multipart upload interface
    /// without inspecting or exposing any vended prefix routes.
    pub(crate) fn default_store_with_multipart(&self) -> StoreWithMultipart {
        (Arc::clone(&self.default), self.default_multipart.clone())
    }

    /// Returns whether any read or write prefix routes are currently installed.
    pub(super) fn has_routes(&self) -> bool {
        let routes = read_unpoisoned(&self.routes);
        !routes.read.is_empty() || !routes.write.is_empty()
    }

    /// Returns the [`MultipartStore`] active for writes under `path`, or `None` when
    /// the resolved route (or default store) does not support multipart uploads.
    pub(crate) fn multipart_for_path(&self, path: &Path) -> Option<Arc<dyn MultipartStore>> {
        let table = read_unpoisoned(&self.routes);
        match select_route(&table.write, path) {
            Some(route) => route.write.multipart().cloned(),
            None => self.default_multipart.clone(),
        }
    }

    pub(super) fn read_route_cache_policy_with_cold_token(
        &self,
        instance_id: u64,
        path: &Path,
    ) -> (RouteCachePolicy, Option<ColdReadRouteToken>) {
        let table = read_unpoisoned(&self.routes);
        let Some(route) = select_route(&table.read, path) else {
            return (RouteCachePolicy::Ambient, None);
        };
        let mut now = None;
        match &route.read {
            ReadRouteSide::Vended { cache_state, .. } => match cache_state.cache_epoch(&mut now) {
                CredentialCacheEpoch::Live(credential_epoch) => (
                    RouteCachePolicy::Scoped(RouteCacheScope::Route {
                        instance_id,
                        store_id: self.store_id,
                        token: RouteReadToken {
                            read_cache_seq: route.read_cache_seq,
                            credential_epoch,
                        },
                    }),
                    None,
                ),
                CredentialCacheEpoch::Uninitialized => (
                    RouteCachePolicy::Bypass,
                    Some(ColdReadRouteToken {
                        instance_id,
                        store_id: self.store_id,
                        read_cache_seq: route.read_cache_seq,
                    }),
                ),
                CredentialCacheEpoch::Bypass => (RouteCachePolicy::Bypass, None),
            },
            ReadRouteSide::NotIssued { state, .. } => {
                if state.is_failed() {
                    (RouteCachePolicy::Bypass, None)
                } else {
                    (
                        RouteCachePolicy::Scoped(RouteCacheScope::Route {
                            instance_id,
                            store_id: self.store_id,
                            token: RouteReadToken {
                                read_cache_seq: route.read_cache_seq,
                                credential_epoch: 0,
                            },
                        }),
                        None,
                    )
                }
            }
            ReadRouteSide::DefaultStore { .. } => (RouteCachePolicy::Ambient, None),
        }
    }

    #[cfg(test)]
    pub(super) fn read_route_cache_policy(
        &self,
        instance_id: u64,
        path: &Path,
    ) -> RouteCachePolicy {
        self.read_route_cache_policy_with_cold_token(instance_id, path)
            .0
    }

    pub(super) fn listing_route_cache_policy(
        &self,
        instance_id: u64,
        prefix: &Path,
    ) -> RouteCachePolicy {
        let table = read_unpoisoned(&self.routes);
        let mut now = None;
        let matching = match select_route(&table.read, prefix) {
            Some(route) => match resolve_route_token(route, &mut now) {
                ResolvedReadToken::Scoped(token) => Some(token),
                ResolvedReadToken::Ambient => None,
                ResolvedReadToken::Bypass => return RouteCachePolicy::Bypass,
            },
            None => None,
        };

        let mut seen_prefixes: HashSet<&Path> = HashSet::new();
        let mut descendants: Vec<RouteReadToken> = Vec::new();
        for route in table.read.iter() {
            if route.prefix == *prefix || !route.prefix.prefix_matches(prefix) {
                continue;
            }
            // `table.read` is priority-sorted by `(prefix_len DESC, read.is_vended() DESC,
            // read_seq DESC)`, so the first route for a given `prefix` is the active winner;
            // shadowed routes at the same prefix cannot serve reads or trigger bypasses.
            if !seen_prefixes.insert(&route.prefix) {
                continue;
            }
            match resolve_route_token(route, &mut now) {
                ResolvedReadToken::Scoped(token) => descendants.push(token),
                ResolvedReadToken::Ambient => {
                    if matching.is_some() {
                        descendants.push(RouteReadToken {
                            read_cache_seq: route.read_cache_seq,
                            credential_epoch: 0,
                        });
                    }
                }
                ResolvedReadToken::Bypass => return RouteCachePolicy::Bypass,
            }
        }

        if descendants.is_empty() {
            match matching {
                Some(token) => RouteCachePolicy::Scoped(RouteCacheScope::Route {
                    instance_id,
                    store_id: self.store_id,
                    token,
                }),
                None => RouteCachePolicy::Ambient,
            }
        } else {
            descendants.sort_unstable();
            RouteCachePolicy::Scoped(RouteCacheScope::Subtree {
                instance_id,
                store_id: self.store_id,
                matching,
                descendants,
            })
        }
    }

    fn underlying_reader<'a>(&'a self, route: Option<&'a Route>) -> &'a Arc<dyn ObjectStore> {
        match route.map(|r| &r.read) {
            Some(ReadRouteSide::Vended { store, .. }) => store,
            Some(ReadRouteSide::NotIssued { .. } | ReadRouteSide::DefaultStore { .. }) | None => {
                &self.default
            }
        }
    }

    pub(super) fn descendant_read_child_prefixes(&self, parent: &Path) -> Vec<DescendantReadChild> {
        let table = read_unpoisoned(&self.routes);
        let parent_underlying = self.underlying_reader(select_route(&table.read, parent));
        let mut seen_prefixes: HashSet<&Path> = HashSet::new();
        let mut seen_children: HashSet<object_store::path::PathPart<'_>> = HashSet::new();
        let mut children = Vec::new();
        for route in table.read.iter() {
            if route.prefix == *parent || !route.prefix.prefix_matches(parent) {
                continue;
            }
            if !seen_prefixes.insert(&route.prefix) {
                continue;
            }
            if Arc::ptr_eq(self.underlying_reader(Some(route)), parent_underlying) {
                continue;
            }
            let Some(next_part) = route
                .prefix
                .prefix_match(parent)
                .and_then(|mut parts| parts.next())
            else {
                continue;
            };
            if seen_children.insert(next_part.clone()) {
                let child_path = Path::from_iter(parent.parts().chain(std::iter::once(next_part)));
                let has_own_reader = !Arc::ptr_eq(
                    self.underlying_reader(select_route(&table.read, &child_path)),
                    parent_underlying,
                );
                children.push(DescendantReadChild {
                    path: child_path,
                    has_own_reader,
                });
            }
        }
        children
    }

    fn next_sequence(&self) -> u64 {
        self.next_seq.fetch_add(1, Ordering::Relaxed)
    }

    fn next_cache_sequence(&self) -> u64 {
        self.next_read_cache_seq.fetch_add(1, Ordering::Relaxed)
    }

    /// Assigns a fresh monotonic `read_cache_seq` to every surviving route whose prefix
    /// is covered by `changed_prefix` (`==` or ancestor), eliminating ABA cache collisions
    /// on shadow/unshadow without altering `read_seq` priority order.
    fn bump_read_cache_seq_for_prefix(&self, routes: &mut [Route], changed_prefix: &Path) {
        for route in routes.iter_mut() {
            if changed_prefix.prefix_matches(&route.prefix) {
                route.read_cache_seq = self.next_cache_sequence();
            }
        }
    }

    fn build_read_side(&self, spec: ReadRouteSpec) -> ReadRouteSide {
        match spec {
            ReadRouteSpec::Vended { store, cache_state } => {
                ReadRouteSide::Vended { store, cache_state }
            }
            ReadRouteSpec::NotIssued(state) => {
                let store: Arc<dyn ObjectStore> = Arc::new(NotIssued {
                    inner: Arc::clone(&self.default),
                    state: Arc::clone(&state),
                });
                ReadRouteSide::NotIssued { store, state }
            }
            ReadRouteSpec::DefaultStore => ReadRouteSide::DefaultStore {
                store: Arc::clone(&self.default),
            },
        }
    }

    fn build_write_side(&self, spec: WriteRouteSpec) -> WriteRouteSide {
        match spec {
            WriteRouteSpec::Vended { store, multipart } => {
                WriteRouteSide::Vended { store, multipart }
            }
            WriteRouteSpec::NotIssued(state) => {
                let store: Arc<dyn ObjectStore> = Arc::new(NotIssued {
                    inner: Arc::clone(&self.default),
                    state: Arc::clone(&state),
                });
                let multipart = self.default_multipart.as_ref().map(|inner| {
                    Arc::new(NotIssued {
                        inner: Arc::clone(inner),
                        state: Arc::clone(&state),
                    }) as Arc<dyn MultipartStore>
                });
                WriteRouteSide::NotIssued { store, multipart }
            }
            WriteRouteSpec::DefaultStore => WriteRouteSide::DefaultStore {
                store: Arc::clone(&self.default),
                multipart: self.default_multipart.clone(),
            },
        }
    }

    /// Installs or replaces the route for `(prefix, owner)` using orthogonal read and write
    /// specifications, without evicting other owners sharing the prefix.
    pub(super) fn set_route(
        &self,
        prefix: Path,
        owner: TableOwnerKey,
        read: ReadRouteSpec,
        write: WriteRouteSpec,
    ) {
        let prefix_len = prefix.parts().count();
        let seq = self.next_sequence();
        let read_cache_seq = self.next_cache_sequence();
        let read = self.build_read_side(read);
        let write = self.build_write_side(write);
        self.push_route(Route {
            prefix,
            prefix_len,
            owner,
            read_seq: seq,
            read_cache_seq,
            write_seq: seq,
            read,
            write,
        });
    }

    /// Updates only the read side of an existing `(prefix, owner)` route in place,
    /// preserving the write side and `write_seq` while bumping `read_cache_seq` on all
    /// affected surviving routes.
    pub(super) fn update_read_side(
        &self,
        prefix: &Path,
        owner: &TableOwnerKey,
        read: ReadRouteSpec,
    ) -> bool {
        let side = self.build_read_side(read);
        self.update_route(prefix, owner, true, |route| {
            route.read = side;
            route.read_seq = self.next_sequence();
        })
    }

    /// Updates only the write side of an existing `(prefix, owner)` route in place,
    /// preserving the read side, `read_seq`, and `read_cache_seq`.
    pub(super) fn update_write_side(
        &self,
        prefix: &Path,
        owner: &TableOwnerKey,
        write: WriteRouteSpec,
    ) -> bool {
        let side = self.build_write_side(write);
        self.update_route(prefix, owner, false, |route| {
            route.write = side;
            route.write_seq = self.next_sequence();
        })
    }

    fn update_route(
        &self,
        prefix: &Path,
        owner: &TableOwnerKey,
        read_changed: bool,
        update: impl FnOnce(&mut Route),
    ) -> bool {
        let mut guard = write_unpoisoned(&self.routes);
        let Some(pos) = guard
            .read
            .iter()
            .position(|x| &x.prefix == prefix && &x.owner == owner)
        else {
            return false;
        };
        let mut updated: Vec<Route> = guard.read.to_vec();
        if let Some(route) = updated.get_mut(pos) {
            update(route);
        }
        if read_changed {
            self.bump_read_cache_seq_for_prefix(&mut updated, prefix);
        }
        *guard = build_route_table(updated);
        true
    }

    fn push_route(&self, route: Route) {
        let mut guard = write_unpoisoned(&self.routes);
        let mut bump_covering = matches!(route.read, ReadRouteSide::DefaultStore { .. });
        let mut updated: Vec<Route> = Vec::with_capacity(guard.read.len() + 1);
        for existing in guard.read.iter() {
            if existing.prefix == route.prefix && existing.owner == route.owner {
                if existing.read.is_vended() && !route.read.is_vended() {
                    bump_covering = true;
                }
            } else {
                updated.push(existing.clone());
            }
        }
        if bump_covering {
            self.bump_read_cache_seq_for_prefix(&mut updated, &route.prefix);
        }
        updated.push(route);
        *guard = build_route_table(updated);
    }

    fn retain_routes(&self, keep: impl Fn(&Route) -> bool) {
        let mut guard = write_unpoisoned(&self.routes);
        if guard.read.iter().all(&keep) {
            return;
        }
        let mut removed_prefixes: Vec<Path> = Vec::new();
        let mut updated: Vec<Route> = Vec::with_capacity(guard.read.len());
        for route in guard.read.iter() {
            if keep(route) {
                updated.push(route.clone());
            } else {
                removed_prefixes.push(route.prefix.clone());
            }
        }
        for removed_prefix in &removed_prefixes {
            self.bump_read_cache_seq_for_prefix(&mut updated, removed_prefix);
        }
        *guard = build_route_table(updated);
    }

    /// Removes the object stores registered for the owner.
    pub(super) fn remove_routes(&self, owner: &TableOwnerKey) {
        self.retain_routes(|route| &route.owner != owner);
    }

    /// Removes the object stores registered for a specific `(prefix, owner)`.
    pub(super) fn remove_route(&self, prefix: &Path, owner: &TableOwnerKey) {
        self.retain_routes(|route| !(&route.prefix == prefix && &route.owner == owner));
    }

    /// Removes all routes belonging to `catalog` and `namespace` (including nested child
    /// namespaces).
    pub(super) fn remove_routes_by_namespace(
        &self,
        catalog: &str,
        namespace: &[String],
        case_insensitive: bool,
    ) {
        self.retain_routes(|route| {
            !route
                .owner
                .matches_namespace(catalog, namespace, case_insensitive)
        });
    }

    /// Whether `prefix` currently resolves to an active vended read route owned by `owner`.
    pub(super) fn is_active_read_route(&self, prefix: &Path, owner: &TableOwnerKey) -> bool {
        let table = read_unpoisoned(&self.routes);
        select_route(&table.read, prefix).is_some_and(|route| {
            route.read.is_vended() && &route.prefix == prefix && &route.owner == owner
        })
    }

    /// Whether `prefix` currently resolves to an active vended write route owned by `owner`.
    pub(super) fn is_active_write_route(&self, prefix: &Path, owner: &TableOwnerKey) -> bool {
        let table = read_unpoisoned(&self.routes);
        select_route(&table.write, prefix).is_some_and(|route| {
            route.write.is_vended() && &route.prefix == prefix && &route.owner == owner
        })
    }

    /// Whether `prefix` currently resolves to an active `DefaultStore` shadow route owned by `owner`.
    pub(super) fn is_active_default_store_route(
        &self,
        prefix: &Path,
        owner: &TableOwnerKey,
    ) -> bool {
        let table = read_unpoisoned(&self.routes);
        select_route(&table.read, prefix).is_some_and(|route| {
            matches!(route.read, ReadRouteSide::DefaultStore { .. })
                && &route.prefix == prefix
                && &route.owner == owner
        }) && select_route(&table.write, prefix).is_some_and(|route| {
            matches!(route.write, WriteRouteSide::DefaultStore { .. })
                && &route.prefix == prefix
                && &route.owner == owner
        })
    }

    fn reader(&self, location: Option<&Path>) -> Arc<dyn ObjectStore> {
        let table = read_unpoisoned(&self.routes);
        select_route(&table.read, location.unwrap_or(&Path::ROOT)).map_or_else(
            || Arc::clone(&self.default),
            |route| Arc::clone(route.read.store()),
        )
    }

    fn writer(&self, location: &Path) -> Arc<dyn ObjectStore> {
        let table = read_unpoisoned(&self.routes);
        select_route(&table.write, location).map_or_else(
            || Arc::clone(&self.default),
            |route| Arc::clone(route.write.store()),
        )
    }

    /// Resolves the writer for two-path operations (`copy_opts` / `rename_opts`),
    /// rejecting operations that cross between different vended write credential routes
    /// or between a vended write route and the default store, while allowing operations
    /// between `NotIssued` / `DefaultStore` routes and the default store (all of which execute
    /// against `self.default`).
    fn same_route_writer(
        &self,
        from: &Path,
        to: &Path,
        operation: &str,
    ) -> Result<Arc<dyn ObjectStore>> {
        let table = read_unpoisoned(&self.routes);
        let from_route = select_route(&table.write, from);
        let to_route = select_route(&table.write, to);
        match (from_route, to_route) {
            (Some(a), Some(b))
                if a.write.is_vended()
                    && b.write.is_vended()
                    && a.write_seq == b.write_seq
                    && Arc::ptr_eq(a.write.store(), b.write.store()) =>
            {
                Ok(Arc::clone(b.write.store()))
            }
            (None, None) => Ok(Arc::clone(&self.default)),
            (Some(a), None) if !a.write.is_vended() => Ok(Arc::clone(a.write.store())),
            (None, Some(b)) if !b.write.is_vended() => Ok(Arc::clone(b.write.store())),
            (Some(a), Some(b)) if !a.write.is_vended() && !b.write.is_vended() => {
                if matches!(b.write, WriteRouteSide::DefaultStore { .. }) {
                    Ok(Arc::clone(a.write.store()))
                } else {
                    Ok(Arc::clone(b.write.store()))
                }
            }
            _ => Err(object_store::Error::NotSupported {
                source: format!(
                    "{operation} across different storage credential routes is not supported"
                )
                .into(),
            }),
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
        let routes = {
            let table = read_unpoisoned(&self.routes);
            if table.write.is_empty() {
                return self.default.delete_stream(locations);
            }
            Arc::clone(&table.write)
        };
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
                    let store = select_route(&routes, &location)
                        .map_or(&default, |route| route.write.store());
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
        self.same_route_writer(from, to, "copy")?
            .copy_opts(from, to, options)
            .await
    }

    async fn rename_opts(&self, from: &Path, to: &Path, options: RenameOptions) -> Result<()> {
        self.same_route_writer(from, to, "rename")?
            .rename_opts(from, to, options)
            .await
    }
}
