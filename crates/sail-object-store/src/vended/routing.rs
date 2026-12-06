// SPDX-License-Identifier: Apache-2.0

use std::collections::HashSet;
use std::fmt;
use std::future::Future;
use std::ops::Range;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, RwLock};

use futures::StreamExt;
use futures::stream::BoxStream;
use object_store::multipart::{MultipartStore, PartId};
use object_store::path::Path;
use object_store::{
    CopyOptions, GetOptions, GetResult, ListResult, MultipartId, MultipartUpload, ObjectMeta,
    ObjectStore, PutMultipartOptions, PutOptions, PutPayload, PutResult, RenameOptions, Result,
    UploadPart,
};
use sail_common_datafusion::catalog::StorageAccess;
use tokio::sync::OnceCell;
use tonic::codegen::Bytes;

use super::credentials::CredentialCacheState;
use super::{read_unpoisoned, write_unpoisoned};

/// The number of locations that are grouped by object store when they are deleted.
const DELETE_GROUP_SIZE: usize = 1000;

static NEXT_STORE_ID: AtomicU64 = AtomicU64::new(1);

/// Identifies a specific active read route and its live credential epoch.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct RouteReadToken {
    pub read_seq: u64,
    pub credential_epoch: u64,
}

impl fmt::Display for RouteReadToken {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}.{}", self.read_seq, self.credential_epoch)
    }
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
    /// or tripped `NotIssued` fallback).
    Bypass,
}

pub(super) type StorePair = (Arc<dyn ObjectStore>, Option<Arc<dyn MultipartStore>>);

fn multipart_route_not_supported() -> object_store::Error {
    object_store::Error::NotSupported {
        source: "multipart upload is not supported for this storage route".into(),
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

pub(super) struct LazyStorePair<F> {
    inner: Arc<LazyStorePairCell<F>>,
}

impl<F> LazyStorePair<F> {
    pub(super) fn new(initializer: F) -> Self {
        Self {
            inner: Arc::new(LazyStorePairCell {
                cell: OnceCell::new(),
                initializer,
            }),
        }
    }
}

impl<F, Fut> LazyStorePair<F>
where
    F: Fn() -> Fut + Send + Sync + 'static,
    Fut: Future<Output = Result<StorePair>> + Send,
{
    async fn store(&self) -> Result<&Arc<dyn ObjectStore>> {
        Ok(&self.inner.get_or_try_init().await?.0)
    }

    async fn multipart(&self) -> Result<&Arc<dyn MultipartStore>> {
        self.inner
            .get_or_try_init()
            .await?
            .1
            .as_ref()
            .ok_or_else(multipart_route_not_supported)
    }

    fn stream<T: 'static>(
        &self,
        f: impl FnOnce(&Arc<dyn ObjectStore>) -> BoxStream<'static, Result<T>> + Send + 'static,
    ) -> BoxStream<'static, Result<T>> {
        let inner = Arc::clone(&self.inner);
        futures::stream::once(async move {
            match inner.get_or_try_init().await {
                Ok((store, _)) => f(store),
                Err(e) => futures::stream::once(async { Err(e) }).boxed(),
            }
        })
        .flatten()
        .boxed()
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
        self.store().await?.put_opts(location, payload, opts).await
    }

    async fn put_multipart_opts(
        &self,
        location: &Path,
        opts: PutMultipartOptions,
    ) -> Result<Box<dyn MultipartUpload>> {
        self.store().await?.put_multipart_opts(location, opts).await
    }

    async fn get_opts(&self, location: &Path, options: GetOptions) -> Result<GetResult> {
        self.store().await?.get_opts(location, options).await
    }

    async fn get_ranges(&self, location: &Path, ranges: &[Range<u64>]) -> Result<Vec<Bytes>> {
        self.store().await?.get_ranges(location, ranges).await
    }

    fn delete_stream(
        &self,
        locations: BoxStream<'static, Result<Path>>,
    ) -> BoxStream<'static, Result<Path>> {
        self.stream(move |store| store.delete_stream(locations))
    }

    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, Result<ObjectMeta>> {
        let prefix = prefix.cloned();
        self.stream(move |store| store.list(prefix.as_ref()))
    }

    fn list_with_offset(
        &self,
        prefix: Option<&Path>,
        offset: &Path,
    ) -> BoxStream<'static, Result<ObjectMeta>> {
        let prefix = prefix.cloned();
        let offset = offset.clone();
        self.stream(move |store| store.list_with_offset(prefix.as_ref(), &offset))
    }

    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> Result<ListResult> {
        self.store().await?.list_with_delimiter(prefix).await
    }

    async fn copy_opts(&self, from: &Path, to: &Path, options: CopyOptions) -> Result<()> {
        self.store().await?.copy_opts(from, to, options).await
    }

    async fn rename_opts(&self, from: &Path, to: &Path, options: RenameOptions) -> Result<()> {
        self.store().await?.rename_opts(from, to, options).await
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
        self.multipart().await?.create_multipart(path).await
    }

    async fn create_multipart_opts(
        &self,
        path: &Path,
        opts: PutMultipartOptions,
    ) -> Result<MultipartId> {
        self.multipart()
            .await?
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
        self.multipart()
            .await?
            .put_part(path, id, part_idx, data)
            .await
    }

    async fn complete_multipart(
        &self,
        path: &Path,
        id: &MultipartId,
        parts: Vec<PartId>,
    ) -> Result<PutResult> {
        self.multipart()
            .await?
            .complete_multipart(path, id, parts)
            .await
    }

    async fn abort_multipart(&self, path: &Path, id: &MultipartId) -> Result<()> {
        self.multipart().await?.abort_multipart(path, id).await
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

fn explain_not_issued(
    reason: &Arc<str>,
    failed: &AtomicBool,
    unreported: &AtomicBool,
    error: object_store::Error,
) -> object_store::Error {
    use object_store::Error;

    let explain = |source| {
        failed.store(true, Ordering::Release);
        unreported.store(true, Ordering::Release);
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

/// Wraps an object store, multipart store, or multipart upload that accesses a location
/// for which the catalog issued no storage credentials with the environment's store,
/// adding the catalog refusal reason to access-related errors and invalidating the
/// negative cache. Other errors, such as an object that is not found, are returned
/// unchanged.
#[derive(Debug)]
struct NotIssued<S> {
    inner: S,
    reason: Arc<str>,
    /// Sticky flag recording that an access-related error occurred, used to invalidate
    /// the negative cache and keep cache bypass active until the route is replaced.
    failed: Arc<AtomicBool>,
    /// Edge-triggered flag drained by worker failure reporting (`take_not_issued_failed`)
    /// without clearing the sticky `failed` flag.
    unreported: Arc<AtomicBool>,
}

impl<S> NotIssued<S> {
    fn explained<T>(&self, result: Result<T>) -> Result<T> {
        result.map_err(|e| explain_not_issued(&self.reason, &self.failed, &self.unreported, e))
    }
}

impl NotIssued<Arc<dyn ObjectStore>> {
    fn explained_stream<T: 'static>(
        &self,
        stream: BoxStream<'static, Result<T>>,
    ) -> BoxStream<'static, Result<T>> {
        let reason = Arc::clone(&self.reason);
        let failed = Arc::clone(&self.failed);
        let unreported = Arc::clone(&self.unreported);
        stream
            .map(move |result| {
                result.map_err(|e| explain_not_issued(&reason, &failed, &unreported, e))
            })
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
            reason: Arc::clone(&self.reason),
            failed: Arc::clone(&self.failed),
            unreported: Arc::clone(&self.unreported),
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
        let reason = Arc::clone(&self.reason);
        let failed = Arc::clone(&self.failed);
        let unreported = Arc::clone(&self.unreported);
        Box::pin(async move {
            part.await
                .map_err(|e| explain_not_issued(&reason, &failed, &unreported, e))
        })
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

#[derive(Clone)]
enum ReadRouteSide {
    Vended {
        store: Arc<dyn ObjectStore>,
        cache_state: Option<Arc<CredentialCacheState>>,
    },
    NotIssued {
        store: Arc<dyn ObjectStore>,
        failed: Arc<AtomicBool>,
        unreported: Arc<AtomicBool>,
        /// `true` when `StorageAccess::Read` itself was declined; `false` when this is
        /// only a cold fallback installed because `StorageAccess::ReadWrite` was declined.
        for_read_access: bool,
    },
}

impl ReadRouteSide {
    fn is_vended(&self) -> bool {
        matches!(self, Self::Vended { .. })
    }

    fn store(&self) -> &Arc<dyn ObjectStore> {
        match self {
            Self::Vended { store, .. } | Self::NotIssued { store, .. } => store,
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
            Self::NotIssued {
                store,
                failed,
                unreported,
                for_read_access,
            } => f
                .debug_struct("NotIssued")
                .field("store", store)
                .field("failed", failed)
                .field("unreported", unreported)
                .field("for_read_access", for_read_access)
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
        failed: Arc<AtomicBool>,
        unreported: Arc<AtomicBool>,
        /// `true` when `StorageAccess::ReadWrite` itself was declined; `false` when this is
        /// only a cold fallback installed because `StorageAccess::Read` was declined.
        for_write_access: bool,
    },
}

impl WriteRouteSide {
    fn is_vended(&self) -> bool {
        matches!(self, Self::Vended { .. })
    }

    fn store(&self) -> &Arc<dyn ObjectStore> {
        match self {
            Self::Vended { store, .. } | Self::NotIssued { store, .. } => store,
        }
    }

    fn multipart(&self) -> Option<&Arc<dyn MultipartStore>> {
        match self {
            Self::Vended { multipart, .. } | Self::NotIssued { multipart, .. } => {
                multipart.as_ref()
            }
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
            Self::NotIssued {
                store,
                multipart,
                failed,
                unreported,
                for_write_access,
            } => f
                .debug_struct("NotIssued")
                .field("store", store)
                .field("multipart", &multipart.is_some())
                .field("failed", failed)
                .field("unreported", unreported)
                .field("for_write_access", for_write_access)
                .finish(),
        }
    }
}

#[derive(Clone)]
struct Route {
    prefix: Path,
    prefix_len: usize,
    owner: String,
    read_seq: u64,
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
/// `not_issued` routes, then descending insertion sequence for the corresponding
/// direction, so the first match is guaranteed to be the highest-priority route.
fn select_route<'a>(routes: &'a [Route], location: &Path) -> Option<&'a Route> {
    routes
        .iter()
        .find(|route| location.prefix_matches(&route.prefix))
}

fn resolve_route_token(route: &Route, now_ms: &mut Option<i64>) -> Option<RouteReadToken> {
    match &route.read {
        ReadRouteSide::Vended {
            cache_state: Some(cs),
            ..
        } => cs
            .live_epoch(now_ms)
            .map(|credential_epoch| RouteReadToken {
                read_seq: route.read_seq,
                credential_epoch,
            }),
        ReadRouteSide::Vended {
            cache_state: None, ..
        } => Some(RouteReadToken {
            read_seq: route.read_seq,
            credential_epoch: 1,
        }),
        ReadRouteSide::NotIssued { failed, .. } => {
            if failed.load(Ordering::Acquire) {
                None
            } else {
                Some(RouteReadToken {
                    read_seq: route.read_seq,
                    credential_epoch: 0,
                })
            }
        }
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
pub(super) struct PrefixRoutingObjectStore {
    store_id: u64,
    default: Arc<dyn ObjectStore>,
    default_multipart: Option<Arc<dyn MultipartStore>>,
    /// Pre-sorted directional route views for O(1)-per-route lookup and lock-free
    /// snapshot sharing in `delete_stream`.
    routes: RwLock<RouteTable>,
    next_seq: AtomicU64,
    multipart_registered: AtomicBool,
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
            multipart_registered: AtomicBool::new(false),
        }
    }

    pub(super) fn read_route_cache_policy(
        &self,
        instance_id: u64,
        path: &Path,
    ) -> RouteCachePolicy {
        let table = read_unpoisoned(&self.routes);
        let Some(route) = select_route(&table.read, path) else {
            return RouteCachePolicy::Ambient;
        };
        let mut now_ms = None;
        match resolve_route_token(route, &mut now_ms) {
            Some(token) => RouteCachePolicy::Scoped(RouteCacheScope::Route {
                instance_id,
                store_id: self.store_id,
                token,
            }),
            None => RouteCachePolicy::Bypass,
        }
    }

    pub(super) fn listing_route_cache_policy(
        &self,
        instance_id: u64,
        prefix: &Path,
    ) -> RouteCachePolicy {
        let table = read_unpoisoned(&self.routes);
        let mut now_ms = None;
        let matching = match select_route(&table.read, prefix) {
            Some(route) => match resolve_route_token(route, &mut now_ms) {
                Some(token) => Some(token),
                None => return RouteCachePolicy::Bypass,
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
            let Some(token) = resolve_route_token(route, &mut now_ms) else {
                return RouteCachePolicy::Bypass;
            };
            descendants.push(token);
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

    pub(super) fn has_default_multipart(&self) -> bool {
        self.default_multipart.is_some()
    }

    pub(super) fn multipart_registered(&self) -> bool {
        self.multipart_registered.load(Ordering::Acquire)
    }

    pub(super) fn mark_multipart_registered(&self) {
        self.multipart_registered.store(true, Ordering::Release);
    }

    fn next_sequence(&self) -> u64 {
        self.next_seq.fetch_add(1, Ordering::Relaxed)
    }

    fn make_not_issued_read_side(
        &self,
        reason: &str,
        failed: Arc<AtomicBool>,
        unreported: Arc<AtomicBool>,
        for_read_access: bool,
    ) -> ReadRouteSide {
        let reason: Arc<str> = Arc::from(reason);
        let store: Arc<dyn ObjectStore> = Arc::new(NotIssued {
            inner: Arc::clone(&self.default),
            reason,
            failed: Arc::clone(&failed),
            unreported: Arc::clone(&unreported),
        });
        ReadRouteSide::NotIssued {
            store,
            failed,
            unreported,
            for_read_access,
        }
    }

    fn make_not_issued_write_side(
        &self,
        reason: &str,
        failed: Arc<AtomicBool>,
        unreported: Arc<AtomicBool>,
        for_write_access: bool,
    ) -> WriteRouteSide {
        let reason: Arc<str> = Arc::from(reason);
        let store: Arc<dyn ObjectStore> = Arc::new(NotIssued {
            inner: Arc::clone(&self.default),
            reason: Arc::clone(&reason),
            failed: Arc::clone(&failed),
            unreported: Arc::clone(&unreported),
        });
        let multipart = self.default_multipart.as_ref().map(|inner| {
            Arc::new(NotIssued {
                inner: Arc::clone(inner),
                reason,
                failed: Arc::clone(&failed),
                unreported: Arc::clone(&unreported),
            }) as Arc<dyn MultipartStore>
        });
        WriteRouteSide::NotIssued {
            store,
            multipart,
            failed,
            unreported,
            for_write_access,
        }
    }

    /// Registers the object stores for a path prefix and owner, replacing any
    /// prior route for the same `(prefix, owner)` without evicting other owners
    /// sharing the prefix.
    #[cfg(test)]
    pub(super) fn set_route(
        &self,
        prefix: Path,
        owner: &str,
        read: Arc<dyn ObjectStore>,
        write: Arc<dyn ObjectStore>,
    ) {
        self.set_route_with_multipart(prefix, owner, read, None, write, None);
    }

    /// Registers vended read and write object stores (plus optional [`MultipartStore`])
    /// for a path prefix and owner.
    pub(super) fn set_route_with_multipart(
        &self,
        prefix: Path,
        owner: &str,
        read: Arc<dyn ObjectStore>,
        read_cache_state: Option<Arc<CredentialCacheState>>,
        write: Arc<dyn ObjectStore>,
        write_multipart: Option<Arc<dyn MultipartStore>>,
    ) {
        let prefix_len = prefix.parts().count();
        let seq = self.next_sequence();
        self.push_route(Route {
            prefix,
            prefix_len,
            owner: owner.to_string(),
            read_seq: seq,
            write_seq: seq,
            read: ReadRouteSide::Vended {
                store: read,
                cache_state: read_cache_state,
            },
            write: WriteRouteSide::Vended {
                store: write,
                multipart: write_multipart,
            },
        });
    }

    /// Registers a hybrid route with vended reads and ambient `NotIssued` writes.
    pub(super) fn set_route_with_write_not_issued(
        &self,
        prefix: Path,
        owner: &str,
        read: Arc<dyn ObjectStore>,
        read_cache_state: Option<Arc<CredentialCacheState>>,
        write_reason: &str,
        write_failed: Arc<AtomicBool>,
    ) {
        let prefix_len = prefix.parts().count();
        let seq = self.next_sequence();
        let write = self.make_not_issued_write_side(
            write_reason,
            write_failed,
            Arc::new(AtomicBool::new(false)),
            true,
        );
        self.push_route(Route {
            prefix,
            prefix_len,
            owner: owner.to_string(),
            read_seq: seq,
            write_seq: seq,
            read: ReadRouteSide::Vended {
                store: read,
                cache_state: read_cache_state,
            },
            write,
        });
    }

    /// Registers a cold single-direction `NotIssued` route for `Read` or `ReadWrite`,
    /// where the opposite direction falls back to the same ambient wrapper and failure flag.
    pub(super) fn set_not_issued_route(
        &self,
        prefix: Path,
        owner: &str,
        access: StorageAccess,
        reason: &str,
        failed: Arc<AtomicBool>,
    ) {
        let prefix_len = prefix.parts().count();
        let seq = self.next_sequence();
        let (for_read, for_write) = match access {
            StorageAccess::Read => (true, false),
            StorageAccess::ReadWrite => (false, true),
        };
        let unreported = Arc::new(AtomicBool::new(false));
        let read = self.make_not_issued_read_side(
            reason,
            Arc::clone(&failed),
            Arc::clone(&unreported),
            for_read,
        );
        let write = self.make_not_issued_write_side(reason, failed, unreported, for_write);
        self.push_route(Route {
            prefix,
            prefix_len,
            owner: owner.to_string(),
            read_seq: seq,
            write_seq: seq,
            read,
            write,
        });
    }

    /// Registers a split `NotIssued` route with independent read and write reasons and
    /// failure flags (used when both directions are declined, and on workers for write-declined routes).
    pub(super) fn set_split_not_issued_route(
        &self,
        prefix: Path,
        owner: &str,
        read_reason: &str,
        read_failed: Arc<AtomicBool>,
        write_reason: &str,
        write_failed: Arc<AtomicBool>,
    ) {
        let prefix_len = prefix.parts().count();
        let seq = self.next_sequence();
        let read = self.make_not_issued_read_side(
            read_reason,
            read_failed,
            Arc::new(AtomicBool::new(false)),
            true,
        );
        let write = self.make_not_issued_write_side(
            write_reason,
            write_failed,
            Arc::new(AtomicBool::new(false)),
            true,
        );
        self.push_route(Route {
            prefix,
            prefix_len,
            owner: owner.to_string(),
            read_seq: seq,
            write_seq: seq,
            read,
            write,
        });
    }

    fn update_route(&self, prefix: &Path, owner: &str, update: impl FnOnce(&mut Route)) -> bool {
        let mut guard = write_unpoisoned(&self.routes);
        let Some(pos) = guard
            .read
            .iter()
            .position(|x| &x.prefix == prefix && x.owner == owner)
        else {
            return false;
        };
        let mut updated: Vec<Route> = guard.read.to_vec();
        if let Some(route) = updated.get_mut(pos) {
            update(route);
        }
        *guard = build_route_table(updated);
        true
    }

    /// Overlays `Write` `NotIssued` in place on an existing route for `(prefix, owner)`,
    /// preserving the route's `read` store and `read_seq` so read routing and multi-owner
    /// read priority are untouched.
    pub(super) fn overlay_write_not_issued(
        &self,
        prefix: &Path,
        owner: &str,
        reason: &str,
        failed: Arc<AtomicBool>,
    ) -> bool {
        self.update_route(prefix, owner, |route| {
            route.write = self.make_not_issued_write_side(
                reason,
                failed,
                Arc::new(AtomicBool::new(false)),
                true,
            );
            route.write_seq = self.next_sequence();
        })
    }

    /// Overlays `Read` `NotIssued` in place on an existing route for `(prefix, owner)`,
    /// preserving the route's `write` side and `write_seq`.
    pub(super) fn overlay_read_not_issued(
        &self,
        prefix: &Path,
        owner: &str,
        reason: &str,
        failed: Arc<AtomicBool>,
    ) -> bool {
        self.update_route(prefix, owner, |route| {
            route.read = self.make_not_issued_read_side(
                reason,
                failed,
                Arc::new(AtomicBool::new(false)),
                true,
            );
            route.read_seq = self.next_sequence();
        })
    }

    /// Restores a vended write store in place on an existing route for `(prefix, owner)`,
    /// preserving the route's `read` store and `read_seq`.
    pub(super) fn restore_vended_write(
        &self,
        prefix: &Path,
        owner: &str,
        write: Arc<dyn ObjectStore>,
        write_multipart: Option<Arc<dyn MultipartStore>>,
    ) -> bool {
        self.update_route(prefix, owner, |route| {
            route.write = WriteRouteSide::Vended {
                store: write,
                multipart: write_multipart,
            };
            route.write_seq = self.next_sequence();
        })
    }

    /// Returns the existing `Write` `NotIssued` failure atomic for `(prefix, owner)` if present,
    /// so upgrading the read side to vended credentials preserves it without resetting a tripped flag.
    pub(super) fn write_not_issued_failed_handle(
        &self,
        prefix: &Path,
        owner: &str,
    ) -> Option<Arc<AtomicBool>> {
        let table = read_unpoisoned(&self.routes);
        table.write.iter().find_map(|route| {
            if &route.prefix == prefix
                && route.owner == owner
                && let WriteRouteSide::NotIssued {
                    failed,
                    for_write_access: true,
                    ..
                } = &route.write
            {
                Some(Arc::clone(failed))
            } else {
                None
            }
        })
    }

    fn push_route(&self, route: Route) {
        let mut guard = write_unpoisoned(&self.routes);
        let mut updated: Vec<Route> = guard
            .read
            .iter()
            .filter(|x| !(x.prefix == route.prefix && x.owner == route.owner))
            .cloned()
            .collect();
        updated.push(route);
        *guard = build_route_table(updated);
    }

    fn retain_routes(&self, keep: impl Fn(&Route) -> bool) {
        let mut guard = write_unpoisoned(&self.routes);
        if guard.read.iter().all(&keep) {
            return;
        }
        let updated: Vec<Route> = guard.read.iter().filter(|r| keep(r)).cloned().collect();
        *guard = build_route_table(updated);
    }

    /// Removes the object stores registered for the owner.
    pub(super) fn remove_routes(&self, owner: &str) {
        self.retain_routes(|route| route.owner != owner);
    }

    /// Removes the object stores registered for a specific `(prefix, owner)`.
    pub(super) fn remove_route(&self, prefix: &Path, owner: &str) {
        self.retain_routes(|route| !(&route.prefix == prefix && route.owner == owner));
    }

    /// Whether `prefix` currently resolves to an active vended read route owned by `owner`.
    pub(super) fn is_active_read_route(&self, prefix: &Path, owner: &str) -> bool {
        let table = read_unpoisoned(&self.routes);
        select_route(&table.read, prefix).is_some_and(|route| {
            route.read.is_vended() && &route.prefix == prefix && route.owner == owner
        })
    }

    /// Whether `prefix` currently resolves to an active vended write route owned by `owner`.
    pub(super) fn is_active_write_route(&self, prefix: &Path, owner: &str) -> bool {
        let table = read_unpoisoned(&self.routes);
        select_route(&table.write, prefix).is_some_and(|route| {
            route.write.is_vended() && &route.prefix == prefix && route.owner == owner
        })
    }

    /// Whether an ambient fallback access for `(prefix, owner, access)` observed an
    /// access-related failure.
    pub(super) fn not_issued_failed(
        &self,
        prefix: &Path,
        owner: &str,
        access: StorageAccess,
    ) -> bool {
        let table = read_unpoisoned(&self.routes);
        match access {
            StorageAccess::Read => table.read.iter().any(|route| {
                &route.prefix == prefix
                    && route.owner == owner
                    && matches!(
                        &route.read,
                        ReadRouteSide::NotIssued {
                            failed,
                            for_read_access: true,
                            ..
                        } if failed.load(Ordering::Acquire)
                    )
            }),
            StorageAccess::ReadWrite => table.write.iter().any(|route| {
                route.owner == owner
                    && route.prefix.prefix_matches(prefix)
                    && (matches!(
                        &route.write,
                        WriteRouteSide::NotIssued {
                            failed,
                            for_write_access: true,
                            ..
                        } if failed.load(Ordering::Acquire)
                    ) || matches!(
                        (&route.read, &route.write),
                        (
                            ReadRouteSide::NotIssued {
                                failed: read_failed,
                                ..
                            },
                            WriteRouteSide::NotIssued {
                                for_write_access: true,
                                ..
                            },
                        ) if read_failed.load(Ordering::Acquire)
                    ))
            }),
        }
    }

    /// Atomically drains the unreported failure flag for an exact `(prefix, owner, access)`
    /// route on a worker, returning `true` iff it had tripped since the last drain while
    /// keeping the sticky `failed` state intact for cache bypass.
    pub(super) fn take_not_issued_failed(
        &self,
        prefix: &Path,
        owner: &str,
        access: StorageAccess,
    ) -> bool {
        let table = read_unpoisoned(&self.routes);
        let mut drained = false;
        match access {
            StorageAccess::Read => {
                for route in table.read.iter() {
                    if &route.prefix == prefix
                        && route.owner == owner
                        && let ReadRouteSide::NotIssued {
                            unreported,
                            for_read_access: true,
                            ..
                        } = &route.read
                        && unreported.swap(false, Ordering::AcqRel)
                    {
                        drained = true;
                    }
                }
            }
            StorageAccess::ReadWrite => {
                for route in table.write.iter() {
                    if &route.prefix == prefix
                        && route.owner == owner
                        && let WriteRouteSide::NotIssued {
                            unreported,
                            for_write_access: true,
                            ..
                        } = &route.write
                        && unreported.swap(false, Ordering::AcqRel)
                    {
                        drained = true;
                    }
                }
            }
        }
        drained
    }

    /// Marks the matching `NotIssued` side(s) for `(prefix, owner, access)` as failed so
    /// cluster-mode invalidation has exact parity with local-mode atomic failure flags.
    pub(super) fn mark_not_issued_failed(
        &self,
        prefix: &Path,
        owner: &str,
        access: StorageAccess,
    ) -> bool {
        let table = read_unpoisoned(&self.routes);
        let mut marked = false;
        match access {
            StorageAccess::Read => {
                for route in table.read.iter() {
                    if &route.prefix == prefix
                        && route.owner == owner
                        && let ReadRouteSide::NotIssued {
                            failed,
                            for_read_access: true,
                            ..
                        } = &route.read
                    {
                        failed.store(true, Ordering::Release);
                        marked = true;
                    }
                }
            }
            StorageAccess::ReadWrite => {
                for route in table.write.iter() {
                    if route.owner == owner
                        && (route.prefix == *prefix
                            || route.prefix.prefix_matches(prefix)
                            || prefix.prefix_matches(&route.prefix))
                        && let WriteRouteSide::NotIssued {
                            failed,
                            for_write_access: true,
                            ..
                        } = &route.write
                    {
                        failed.store(true, Ordering::Release);
                        marked = true;
                    }
                }
            }
        }
        marked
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
    /// between `NotIssued` routes and the default store (all of which execute against
    /// `self.default`).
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
                Ok(Arc::clone(b.write.store()))
            }
            _ => Err(object_store::Error::NotSupported {
                source: format!(
                    "{operation} across different storage credential routes is not supported"
                )
                .into(),
            }),
        }
    }

    fn multipart_writer(&self, location: &Path) -> Result<Arc<dyn MultipartStore>> {
        let table = read_unpoisoned(&self.routes);
        match select_route(&table.write, location) {
            Some(route) => route
                .write
                .multipart()
                .cloned()
                .ok_or_else(multipart_route_not_supported),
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
