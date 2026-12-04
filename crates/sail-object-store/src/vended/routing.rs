// SPDX-License-Identifier: Apache-2.0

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
use tokio::sync::OnceCell;
use tonic::codegen::Bytes;

use super::{read_unpoisoned, write_unpoisoned};

/// The number of locations that are grouped by object store when they are deleted.
pub(super) const DELETE_GROUP_SIZE: usize = 1000;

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

pub(super) fn explain_not_issued(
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

/// Wraps an object store, multipart store, or multipart upload that accesses a location
/// for which the catalog issued no storage credentials with the environment's store,
/// adding the catalog refusal reason to access-related errors and invalidating the
/// negative cache. Other errors, such as an object that is not found, are returned
/// unchanged.
#[derive(Debug)]
struct NotIssued<S> {
    inner: S,
    reason: Arc<str>,
    /// Whether an access-related error occurred, after which the catalog is asked for
    /// credentials again when the table is next used.
    failed: Arc<AtomicBool>,
}

impl<S> NotIssued<S> {
    fn explained<T>(&self, result: Result<T>) -> Result<T> {
        result.map_err(|e| explain_not_issued(&self.reason, &self.failed, e))
    }
}

impl NotIssued<Arc<dyn ObjectStore>> {
    fn explained_stream<T: 'static>(
        &self,
        stream: BoxStream<'static, Result<T>>,
    ) -> BoxStream<'static, Result<T>> {
        let reason = Arc::clone(&self.reason);
        let failed = Arc::clone(&self.failed);
        stream
            .map(move |result| result.map_err(|e| explain_not_issued(&reason, &failed, e)))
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
        Box::pin(async move {
            part.await
                .map_err(|e| explain_not_issued(&reason, &failed, e))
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
pub(super) struct PrefixRoutingObjectStore {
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
    #[cfg(test)]
    pub(super) fn new(default: Arc<dyn ObjectStore>) -> Self {
        Self::with_multipart(default, None)
    }

    pub(super) fn with_multipart(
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

    pub(super) fn has_default_multipart(&self) -> bool {
        self.default_multipart.is_some()
    }

    pub(super) fn multipart_registered(&self) -> bool {
        self.multipart_registered.load(Ordering::Acquire)
    }

    pub(super) fn mark_multipart_registered(&self) {
        self.multipart_registered.store(true, Ordering::Release);
    }

    fn routes(&self) -> Arc<[Route]> {
        Arc::clone(&read_unpoisoned(&self.routes))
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
        self.set_route_with_multipart(prefix, owner, read, write, None);
    }

    /// Registers the object stores and optional [`MultipartStore`] for a path
    /// prefix and owner, replacing any prior route for the same `(prefix, owner)`
    /// without evicting other owners sharing the prefix.
    pub(super) fn set_route_with_multipart(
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
    pub(super) fn set_not_issued_route(&self, prefix: Path, owner: &str, reason: &str) {
        let failed = Arc::new(AtomicBool::new(false));
        let reason: Arc<str> = Arc::from(reason);
        let store: Arc<dyn ObjectStore> = Arc::new(NotIssued {
            inner: Arc::clone(&self.default),
            reason: Arc::clone(&reason),
            failed: Arc::clone(&failed),
        });
        let write_multipart = self.default_multipart.as_ref().map(|inner| {
            Arc::new(NotIssued {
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
        let mut guard = write_unpoisoned(&self.routes);
        let mut updated: Vec<Route> = guard
            .iter()
            .filter(|x| !(x.prefix == route.prefix && x.owner == route.owner))
            .cloned()
            .collect();
        updated.push(route);
        sort_routes(&mut updated);
        *guard = Arc::from(updated);
    }

    fn retain_routes(&self, keep: impl Fn(&Route) -> bool) {
        let mut guard = write_unpoisoned(&self.routes);
        if guard.iter().all(&keep) {
            return;
        }
        let updated: Vec<Route> = guard.iter().filter(|r| keep(r)).cloned().collect();
        *guard = Arc::from(updated);
    }

    /// Removes the object stores registered for the owner.
    pub(super) fn remove_routes(&self, owner: &str) {
        self.retain_routes(|route| route.owner != owner);
    }

    /// Removes the object stores registered for a specific `(prefix, owner)`.
    pub(super) fn remove_route(&self, prefix: &Path, owner: &str) {
        self.retain_routes(|route| !(&route.prefix == prefix && route.owner == owner));
    }

    /// Whether the path prefix has a vended route registered for the owner.
    #[cfg(test)]
    pub(super) fn has_route(&self, prefix: &Path, owner: &str) -> bool {
        self.routes().iter().any(|route| {
            route.not_issued_failed.is_none() && &route.prefix == prefix && route.owner == owner
        })
    }

    /// Whether `prefix` currently resolves to an active vended route owned by `owner`.
    ///
    /// Returns `false` if another owner holds a higher-priority route for `prefix`
    /// (such as a more recently registered route on the same prefix) or if the active
    /// route is a `not_issued` route.
    pub(super) fn is_active_route(&self, prefix: &Path, owner: &str) -> bool {
        let routes = self.routes();
        select_route(&routes, prefix).is_some_and(|route| {
            route.not_issued_failed.is_none() && &route.prefix == prefix && route.owner == owner
        })
    }

    /// Whether an access to the path prefix failed without credentials issued for the
    /// owner, in a way that missing access can cause.
    pub(super) fn not_issued_failed(&self, prefix: &Path, owner: &str) -> bool {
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

    /// Resolves the writer for two-path operations (`copy_opts` / `rename_opts`),
    /// rejecting operations that cross between different credential routes or between
    /// a vended route and the default store.
    fn same_route_writer(
        &self,
        from: &Path,
        to: &Path,
        operation: &str,
    ) -> Result<Arc<dyn ObjectStore>> {
        let routes = self.routes();
        let from_route = select_route(&routes, from);
        let to_route = select_route(&routes, to);
        let same_route = match (from_route, to_route) {
            (Some(a), Some(b)) => a.seq == b.seq && Arc::ptr_eq(&a.write, &b.write),
            (None, None) => true,
            _ => false,
        };
        if !same_route {
            return Err(object_store::Error::NotSupported {
                source: format!(
                    "{operation} across different storage credential routes is not supported"
                )
                .into(),
            });
        }
        Ok(to_route.map_or_else(
            || Arc::clone(&self.default),
            |route| Arc::clone(&route.write),
        ))
    }

    fn multipart_writer(&self, location: &Path) -> Result<Arc<dyn MultipartStore>> {
        let routes = self.routes();
        match select_route(&routes, location) {
            Some(route) => route
                .write_multipart
                .clone()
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
