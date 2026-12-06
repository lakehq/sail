// SPDX-License-Identifier: Apache-2.0

//! Scoping of file cache keys to the object store that holds the files.
//!
//! The file metadata, file statistics, and file listing caches are keyed by object paths, which
//! do not include the object store. Without a scope, the same path in different stores (for
//! example, two S3 buckets) would share cache entries.
//!
//! The scope also includes the session ID for `memory` URLs, since each session has its own
//! object store registry, which creates a new, empty in-memory store for such a URL. Without the
//! session ID, the same path in the in-memory stores of different sessions would share cache
//! entries, even though the caches themselves can be shared across sessions.
//!
//! When a session has active catalog-vended storage routes registered in [`VendedObjectStores`],
//! the scope also incorporates the active route's [`RouteCachePolicy`] (session store instance,
//! routing store, route cache sequence, and live credential epoch / subtree). That isolates cache
//! entries across sessions holding different credentials or permissions, prevents cross-endpoint
//! collisions when two tables share a bucket name on different endpoints, immediately invalidates
//! stale entries on credential rotation, expiry, or route replacement, and bypasses caches when a
//! route is uninitialized, expired, invalidated, or mid-transition, while leaving ambient
//! (non-vended) sessions on the shared URL scope with zero extra allocation.

use std::borrow::Cow;
use std::fmt;
use std::ops::Range;
use std::sync::Arc;

use bytes::Bytes;
use datafusion::catalog::Session;
use datafusion::common::{DataFusionError, Result, TableReference};
use datafusion::datasource::physical_plan::parquet::file_format::ObjectStoreFetch;
use datafusion::datasource::physical_plan::parquet::metadata::{
    CachedParquetMetaData, DFParquetMetadata,
};
use datafusion::datasource::physical_plan::parquet::{
    DefaultParquetFileReaderFactory, ParquetFileReaderFactory,
};
use datafusion::execution::cache::cache_manager::{CachedFileMetadataEntry, FileMetadataCache};
use datafusion::execution::object_store::ObjectStoreUrl;
use datafusion::execution::{SessionState, TaskContext};
use datafusion::parquet::arrow::arrow_reader::ArrowReaderOptions;
use datafusion::parquet::arrow::async_reader::AsyncFileReader;
use datafusion::parquet::errors::{ParquetError, Result as ParquetResult};
use datafusion::parquet::file::metadata::{
    PageIndexPolicy, ParquetMetaData, ParquetMetaDataReader,
};
use datafusion::physical_plan::metrics::ExecutionPlanMetricsSet;
use datafusion::prelude::SessionConfig;
use datafusion_common::encryption::FileDecryptionProperties;
use datafusion_datasource::PartitionedFile;
use futures::FutureExt;
use futures::future::BoxFuture;
use object_store::path::{Path, PathPart};
use object_store::{ObjectMeta, ObjectStore};
use sail_common_datafusion::scan::ParquetMetadataFetcher;
use sail_object_store::{ColdReadRouteToken, RouteReadToken, VendedObjectStores};
pub use sail_object_store::{RouteCachePolicy, RouteCacheScope};
use url::Url;

/// Session or task context used to compute cache isolation scopes.
pub trait CacheScopeContext {
    fn cache_session_id(&self) -> Cow<'_, str>;
    fn vended_object_stores(&self) -> Option<Arc<VendedObjectStores>>;
}

impl CacheScopeContext for dyn Session + '_ {
    fn cache_session_id(&self) -> Cow<'_, str> {
        Cow::Borrowed(self.session_id())
    }

    fn vended_object_stores(&self) -> Option<Arc<VendedObjectStores>> {
        self.config().get_extension::<VendedObjectStores>()
    }
}

impl CacheScopeContext for SessionState {
    fn cache_session_id(&self) -> Cow<'_, str> {
        Cow::Borrowed(self.session_id())
    }

    fn vended_object_stores(&self) -> Option<Arc<VendedObjectStores>> {
        self.config().get_extension::<VendedObjectStores>()
    }
}

impl CacheScopeContext for TaskContext {
    fn cache_session_id(&self) -> Cow<'_, str> {
        Cow::Owned(self.session_id())
    }

    fn vended_object_stores(&self) -> Option<Arc<VendedObjectStores>> {
        self.session_config().get_extension::<VendedObjectStores>()
    }
}

impl<T: CacheScopeContext + ?Sized> CacheScopeContext for &T {
    fn cache_session_id(&self) -> Cow<'_, str> {
        (**self).cache_session_id()
    }

    fn vended_object_stores(&self) -> Option<Arc<VendedObjectStores>> {
        (**self).vended_object_stores()
    }
}

impl<T: CacheScopeContext + ?Sized> CacheScopeContext for Arc<T> {
    fn cache_session_id(&self) -> Cow<'_, str> {
        (**self).cache_session_id()
    }

    fn vended_object_stores(&self) -> Option<Arc<VendedObjectStores>> {
        (**self).vended_object_stores()
    }
}

/// Returns whether a value fetched after observing `(pre_version, pre_policy)` may be stored in
/// cache after observing `(post_version, post_policy)`.
///
/// Both snapshots must be quiescent (even `policy_version`), non-`Bypass`, and identical. Only
/// [`RouteCacheScope::Route`] is exempt from `post_version == pre_version`, because an unrelated
/// route mutation advances the session-wide `policy_version` while any change affecting this route
/// (or its ancestors) advances its `read_cache_seq` or `credential_epoch`. `Ambient` and `Subtree`
/// scopes strictly require `post_version == pre_version`.
#[inline]
pub fn can_cache_after_policy_check(
    pre_version: u64,
    pre_policy: &RouteCachePolicy,
    post_version: u64,
    post_policy: &RouteCachePolicy,
) -> bool {
    (pre_version | post_version) & 1 == 0
        && !matches!(pre_policy, RouteCachePolicy::Bypass)
        && post_policy == pre_policy
        && (matches!(
            pre_policy,
            RouteCachePolicy::Scoped(RouteCacheScope::Route { .. })
        ) || post_version == pre_version)
}

/// Returns whether a value fetched after observing `(pre_version, pre_policy)` — along with an
/// optional cold-route token `pre_cold` captured from the same atomic
/// [`VendedObjectStores::read_route_cache_snapshot`] call — may be stored in cache after
/// observing `(post_version, post_policy)`.
///
/// In addition to [`can_cache_after_policy_check`], this permits caching the initial cold-worker
/// transition from [`RouteCachePolicy::Bypass`] on an uninitialized (`credential_epoch == 0`)
/// vended route to `credential_epoch == 1` on the exact same
/// `(instance_id, store_id, read_cache_seq)` when both `pre_version` and `post_version` are even.
/// Capturing `pre_cold` in the same snapshot prevents tearing between policy and cold-token
/// reads, and matching `store_id` ensures a replaced routing store cannot satisfy a stale cold
/// token. Mid-flight rotations (`credential_epoch > 1`), route or store replacements, and expired
/// or invalidated routes are rejected.
#[inline]
fn can_cache_after_read_fetch(
    pre_version: u64,
    pre_policy: &RouteCachePolicy,
    pre_cold: Option<ColdReadRouteToken>,
    post_version: u64,
    post_policy: &RouteCachePolicy,
) -> bool {
    if can_cache_after_policy_check(pre_version, pre_policy, post_version, post_policy) {
        return true;
    }
    if !matches!(pre_policy, RouteCachePolicy::Bypass) || (pre_version | post_version) & 1 != 0 {
        return false;
    }
    let Some(cold) = pre_cold else {
        return false;
    };
    matches!(
        post_policy,
        RouteCachePolicy::Scoped(RouteCacheScope::Route {
            instance_id,
            store_id,
            token: RouteReadToken {
                read_cache_seq,
                credential_epoch: 1,
            },
        }) if *instance_id == cold.instance_id
            && *store_id == cold.store_id
            && *read_cache_seq == cold.read_cache_seq
    )
}

/// Returns the base cache scope of the object store at `object_store_url` in `ctx`.
/// Only `memory` URLs include the session ID in the base scope.
fn base_cache_scope<'a, C: CacheScopeContext + ?Sized>(
    object_store_url: &'a ObjectStoreUrl,
    ctx: &C,
) -> Cow<'a, str> {
    let url = object_store_url.as_str();
    if url.starts_with("memory:") {
        Cow::Owned(format!("{url} session {}", ctx.cache_session_id()))
    } else {
        Cow::Borrowed(url)
    }
}

#[inline]
fn resolve_cache_scope<'a, C: CacheScopeContext + ?Sized>(
    object_store_url: &'a ObjectStoreUrl,
    ctx: &C,
    policy: &RouteCachePolicy,
) -> Option<Cow<'a, str>> {
    match policy {
        RouteCachePolicy::Ambient => Some(base_cache_scope(object_store_url, ctx)),
        RouteCachePolicy::Scoped(route) => {
            let base = base_cache_scope(object_store_url, ctx);
            Some(Cow::Owned(format!("{base} {route}")))
        }
        RouteCachePolicy::Bypass => None,
    }
}

#[inline]
fn sample_read_policy(
    vended: Option<&VendedObjectStores>,
    object_store_url: &ObjectStoreUrl,
    path: &Path,
) -> (u64, RouteCachePolicy) {
    let Some(vended) = vended else {
        return (0, RouteCachePolicy::Ambient);
    };
    let (version, policy, _) = vended.read_route_cache_snapshot(object_store_url.as_ref(), path);
    (version, policy)
}

#[inline]
fn sample_listing_policy(
    vended: Option<&VendedObjectStores>,
    object_store_url: &ObjectStoreUrl,
    prefix: &Path,
) -> (u64, RouteCachePolicy) {
    let Some(vended) = vended else {
        return (0, RouteCachePolicy::Ambient);
    };
    let policy_version = vended.policy_version();
    if policy_version & 1 == 1 {
        return (policy_version, RouteCachePolicy::Bypass);
    }
    let policy = vended.listing_route_cache_policy(object_store_url.as_ref(), prefix);
    (policy_version, policy)
}

/// Returns `(policy_version, RouteCachePolicy)` for reading `path` in the object store at
/// `object_store_url` in `ctx`, sampling `policy_version()` before `read_route_cache_policy`.
pub fn read_route_cache_policy_with_version<C: CacheScopeContext + ?Sized>(
    object_store_url: &ObjectStoreUrl,
    ctx: &C,
    path: &Path,
) -> (u64, RouteCachePolicy) {
    let vended = ctx.vended_object_stores();
    sample_read_policy(vended.as_deref(), object_store_url, path)
}

/// Returns `(policy_version, RouteCachePolicy, Option<Path>)` for `path` in the object store at
/// `object_store_url` in `ctx`, sampling `policy_version()` before `read_route_cache_policy`.
///
/// Callers can pair the returned snapshot with [`read_route_cache_policy_with_version`] and
/// [`can_cache_after_policy_check`] to guard `FileStatisticsCache` insertions across `.await`.
pub fn try_scoped_path_with_policy<C: CacheScopeContext + ?Sized>(
    object_store_url: &ObjectStoreUrl,
    ctx: &C,
    path: &Path,
) -> (u64, RouteCachePolicy, Option<Path>) {
    let (policy_version, policy) =
        read_route_cache_policy_with_version(object_store_url, ctx, path);
    let scoped = resolve_cache_scope(object_store_url, ctx, &policy)
        .map(|scope| prefixed(PathPart::from(scope.as_ref()), path));
    (policy_version, policy, scoped)
}

/// Returns a cache key for `path` in the object store at `object_store_url` in `ctx`,
/// isolated by any active vended read route covering `path`, or `None` when the cache
/// must be bypassed.
///
/// This scopes the file statistics cache (DataFusion's `FileStatisticsCache`) keys.
pub fn try_scoped_path<C: CacheScopeContext + ?Sized>(
    object_store_url: &ObjectStoreUrl,
    ctx: &C,
    path: &Path,
) -> Option<Path> {
    try_scoped_path_with_policy(object_store_url, ctx, path).2
}

/// Returns `path` with `scope` as its first part.
fn prefixed(scope: PathPart<'_>, path: &Path) -> Path {
    std::iter::once(scope).chain(path.parts()).collect()
}

/// Returns `(policy_version, is_route_scoped, Option<TableReference>)` for listing `prefix` in the
/// object store at `object_store_url` in `ctx`, sampling `policy_version()` before
/// `listing_route_cache_policy`.
///
/// `is_route_scoped` is `true` only for [`RouteCacheScope::Route`].
pub fn try_listing_table_ref_for_prefix_with_version<C: CacheScopeContext + ?Sized>(
    object_store_url: &ObjectStoreUrl,
    prefix: &Path,
    ctx: &C,
) -> (u64, bool, Option<TableReference>) {
    let vended = ctx.vended_object_stores();
    let (policy_version, policy) =
        sample_listing_policy(vended.as_deref(), object_store_url, prefix);
    let is_route_scoped = matches!(
        policy,
        RouteCachePolicy::Scoped(RouteCacheScope::Route { .. })
    );
    let table_ref = resolve_cache_scope(object_store_url, ctx, &policy)
        .map(|scope| TableReference::bare(scope.as_ref()));
    (policy_version, is_route_scoped, table_ref)
}

/// Returns the table reference that scopes file listing cache entries under `prefix` in the
/// object store at `object_store_url` in `ctx`, or `None` when the listing cache must be
/// bypassed.
///
/// Listing paths key DataFusion's `ListFilesCache` by this table reference and the listed prefix,
/// so every listing of a prefix must use this reference for the same store.
pub fn try_listing_table_ref_for_prefix<C: CacheScopeContext + ?Sized>(
    object_store_url: &ObjectStoreUrl,
    prefix: &Path,
    ctx: &C,
) -> Option<TableReference> {
    try_listing_table_ref_for_prefix_with_version(object_store_url, prefix, ctx).2
}

fn vended_table_cache_scope_for_stores(
    vended: Option<&VendedObjectStores>,
    table_url: &Url,
) -> (u64, RouteCachePolicy) {
    let Some(vended) = vended else {
        return (0, RouteCachePolicy::Ambient);
    };
    let policy_version = vended.policy_version();
    if policy_version & 1 == 1 {
        return (policy_version, RouteCachePolicy::Bypass);
    }
    if vended.routes_version() == 0 {
        return (policy_version, RouteCachePolicy::Ambient);
    }
    let Ok(prefix) = Path::from_url_path(table_url.path()) else {
        return (policy_version, RouteCachePolicy::Bypass);
    };
    let policy = vended.listing_route_cache_policy(table_url, &prefix);
    (policy_version, policy)
}

/// Returns the `(policy_version, RouteCachePolicy)` snapshot for a table root URL in `config`,
/// sampling `policy_version()` before `listing_route_cache_policy`.
///
/// When no vended routes are installed, returns [`RouteCachePolicy::Ambient`] directly.
/// Otherwise, unparseable URL paths fail closed to [`RouteCachePolicy::Bypass`].
pub fn vended_table_cache_scope_with_version(
    config: &SessionConfig,
    table_url: &Url,
) -> (u64, RouteCachePolicy) {
    let vended = config.get_extension::<VendedObjectStores>();
    vended_table_cache_scope_for_stores(vended.as_deref(), table_url)
}

/// Pre-encoded object-store cache scope shared by Parquet metadata helpers.
#[derive(Clone)]
struct FileMetadataScope {
    object_store_url: ObjectStoreUrl,
    /// Single-segment pre-encoded base scope path (avoiding re-percent-encoding on every lookup).
    base_prefix: Path,
    vended: Option<Arc<VendedObjectStores>>,
}

impl fmt::Debug for FileMetadataScope {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("FileMetadataScope")
            .field("object_store_url", &self.object_store_url)
            .field("base_prefix", &self.base_prefix)
            .field("has_vended", &self.vended.is_some())
            .finish()
    }
}

impl FileMetadataScope {
    fn new<C: CacheScopeContext + ?Sized>(object_store_url: &ObjectStoreUrl, ctx: &C) -> Self {
        let base_scope = base_cache_scope(object_store_url, ctx);
        let base_prefix = Path::from_iter([PathPart::from(base_scope.as_ref())]);
        Self {
            object_store_url: object_store_url.clone(),
            base_prefix,
            vended: ctx.vended_object_stores(),
        }
    }

    #[inline]
    fn sample_read_snapshot(
        &self,
        path: &Path,
    ) -> (u64, RouteCachePolicy, Option<ColdReadRouteToken>) {
        match self.vended.as_deref() {
            Some(vended) => vended.read_route_cache_snapshot(self.object_store_url.as_ref(), path),
            None => (0, RouteCachePolicy::Ambient, None),
        }
    }

    fn scoped_key_for_policy(&self, policy: &RouteCachePolicy, key: &Path) -> Option<Path> {
        match policy {
            RouteCachePolicy::Ambient => {
                let part = PathPart::parse(self.base_prefix.as_ref())
                    .unwrap_or_else(|_| PathPart::from(self.base_prefix.as_ref()));
                Some(prefixed(part, key))
            }
            RouteCachePolicy::Scoped(route) => {
                let buf = format!("{} {route}", self.base_prefix.as_ref());
                let part = PathPart::parse(&buf).unwrap_or_else(|_| PathPart::from(buf.as_str()));
                Some(prefixed(part, key))
            }
            RouteCachePolicy::Bypass => None,
        }
    }
}

async fn fetch_scoped_parquet_metadata_inner(
    scope: &FileMetadataScope,
    metadata_cache: &FileMetadataCache,
    store: &dyn ObjectStore,
    object_meta: &ObjectMeta,
    metadata_size_hint: Option<usize>,
    page_index_policy: Option<PageIndexPolicy>,
    decryption_properties: Option<Arc<FileDecryptionProperties>>,
) -> Result<Arc<ParquetMetaData>> {
    let cache_metadata = decryption_properties.is_none();
    let (pre_version, pre_policy, raw_pre_cold) = scope.sample_read_snapshot(&object_meta.location);
    let pre_scoped_key = if cache_metadata {
        scope.scoped_key_for_policy(&pre_policy, &object_meta.location)
    } else {
        None
    };
    let pre_cold = if cache_metadata { raw_pre_cold } else { None };

    // Explicitly resolve `None` -> `Optional` when caching so `DFParquetMetadata` with
    // `with_file_metadata_cache(None)` does not silently downgrade `None` to `Skip`.
    let effective_policy = page_index_policy.unwrap_or_else(|| {
        if pre_scoped_key.is_some() || pre_cold.is_some() {
            PageIndexPolicy::Optional
        } else {
            PageIndexPolicy::Skip
        }
    });

    if let Some(scoped_key) = pre_scoped_key.as_ref()
        && let Some(cached) = metadata_cache.get(scoped_key)
        && cached.is_valid_for(object_meta)
        && let Some(cached_parquet) = cached
            .file_metadata
            .as_any()
            .downcast_ref::<CachedParquetMetaData>()
    {
        let cached_metadata = Arc::clone(cached_parquet.parquet_metadata());
        let has_page_index = cached_metadata
            .page_index()
            .is_some_and(|page_index| page_index.is_complete());
        if has_page_index || effective_policy == PageIndexPolicy::Skip {
            return Ok(cached_metadata);
        }

        // Partial cache hit: cached footer lacks page index while caller requested it.
        // Upgrade using public `ParquetMetaDataReader` + `ObjectStoreFetch` with the same
        // pre-/post-`.await` policy guard before writing back to the cache.
        let metadata = Arc::try_unwrap(cached_metadata).unwrap_or_else(|shared| (*shared).clone());
        let mut reader = ParquetMetaDataReader::new_with_metadata(metadata)
            .with_page_index_policy(effective_policy);
        let fetch = ObjectStoreFetch::new(store, object_meta);
        reader
            .load_page_index(fetch)
            .await
            .map_err(DataFusionError::from)?;
        let upgraded = Arc::new(reader.finish().map_err(DataFusionError::from)?);

        let (post_version, post_policy, _) = scope.sample_read_snapshot(&object_meta.location);
        if can_cache_after_policy_check(pre_version, &pre_policy, post_version, &post_policy) {
            metadata_cache.put(
                scoped_key,
                CachedFileMetadataEntry::new(
                    object_meta.clone(),
                    Arc::new(CachedParquetMetaData::new(Arc::clone(&upgraded))),
                ),
            );
        }
        return Ok(upgraded);
    }

    let metadata = DFParquetMetadata::new(store, object_meta)
        .with_metadata_size_hint(metadata_size_hint)
        .with_decryption_properties(decryption_properties)
        .with_file_metadata_cache(None)
        .with_page_index_policy(Some(effective_policy))
        .fetch_metadata()
        .await?;

    if pre_scoped_key.is_some() || pre_cold.is_some() {
        let (post_version, post_policy, _) = scope.sample_read_snapshot(&object_meta.location);
        if can_cache_after_read_fetch(
            pre_version,
            &pre_policy,
            pre_cold,
            post_version,
            &post_policy,
        ) && let Some(scoped_key) = pre_scoped_key
            .or_else(|| scope.scoped_key_for_policy(&post_policy, &object_meta.location))
        {
            metadata_cache.put(
                &scoped_key,
                CachedFileMetadataEntry::new(
                    object_meta.clone(),
                    Arc::new(CachedParquetMetaData::new(Arc::clone(&metadata))),
                ),
            );
        }
    }

    Ok(metadata)
}

/// Fetches [`ParquetMetaData`] through `metadata_cache` scoped to `object_store_url` and `ctx`,
/// enforcing pre-/post-`.await` `(policy_version, RouteCachePolicy)` checks on the async stack
/// so bypassed, rotated, or mid-transition fetches never pollute the shared cache.
pub async fn fetch_scoped_parquet_metadata<C: CacheScopeContext + ?Sized>(
    store: &dyn ObjectStore,
    object_store_url: &ObjectStoreUrl,
    ctx: &C,
    metadata_cache: &FileMetadataCache,
    object_meta: &ObjectMeta,
    metadata_size_hint: Option<usize>,
    page_index_policy: Option<PageIndexPolicy>,
    decryption_properties: Option<Arc<FileDecryptionProperties>>,
) -> Result<Arc<ParquetMetaData>> {
    let scope = FileMetadataScope::new(object_store_url, ctx);
    fetch_scoped_parquet_metadata_inner(
        &scope,
        metadata_cache,
        store,
        object_meta,
        metadata_size_hint,
        page_index_policy,
        decryption_properties,
    )
    .await
}

/// [`ParquetFileReaderFactory`] that delegates byte reads (and `ParquetFileMetrics`) to
/// [`DefaultParquetFileReaderFactory`] while routing Parquet footer reads through
/// stack-scoped, policy-guarded [`FileMetadataCache`] access.
#[derive(Debug)]
pub struct ScopedParquetFileReaderFactory {
    store: Arc<dyn ObjectStore>,
    inner: DefaultParquetFileReaderFactory,
    scope: FileMetadataScope,
    metadata_cache: Arc<FileMetadataCache>,
}

impl ScopedParquetFileReaderFactory {
    pub fn new<C: CacheScopeContext + ?Sized>(
        store: Arc<dyn ObjectStore>,
        object_store_url: &ObjectStoreUrl,
        ctx: &C,
        metadata_cache: Arc<FileMetadataCache>,
    ) -> Self {
        let inner = DefaultParquetFileReaderFactory::new(Arc::clone(&store));
        let scope = FileMetadataScope::new(object_store_url, ctx);
        Self {
            store,
            inner,
            scope,
            metadata_cache,
        }
    }
}

impl ParquetFileReaderFactory for ScopedParquetFileReaderFactory {
    fn create_reader(
        &self,
        partition_index: usize,
        partitioned_file: PartitionedFile,
        metadata_size_hint: Option<usize>,
        metrics: &ExecutionPlanMetricsSet,
    ) -> Result<Box<dyn AsyncFileReader + Send>> {
        let object_meta = partitioned_file.object_meta.clone();
        let inner = self.inner.create_reader(
            partition_index,
            partitioned_file,
            metadata_size_hint,
            metrics,
        )?;
        Ok(Box::new(ScopedParquetFileReader {
            inner,
            store: Arc::clone(&self.store),
            object_meta,
            metadata_size_hint,
            scope: self.scope.clone(),
            metadata_cache: Arc::clone(&self.metadata_cache),
        }))
    }
}

struct ScopedParquetFileReader {
    inner: Box<dyn AsyncFileReader + Send>,
    store: Arc<dyn ObjectStore>,
    object_meta: ObjectMeta,
    metadata_size_hint: Option<usize>,
    scope: FileMetadataScope,
    metadata_cache: Arc<FileMetadataCache>,
}

impl AsyncFileReader for ScopedParquetFileReader {
    fn get_bytes(&mut self, range: Range<u64>) -> BoxFuture<'_, ParquetResult<Bytes>> {
        self.inner.get_bytes(range)
    }

    fn get_byte_ranges(
        &mut self,
        ranges: Vec<Range<u64>>,
    ) -> BoxFuture<'_, ParquetResult<Vec<Bytes>>> {
        self.inner.get_byte_ranges(ranges)
    }

    fn get_metadata<'a>(
        &'a mut self,
        options: Option<&'a ArrowReaderOptions>,
    ) -> BoxFuture<'a, ParquetResult<Arc<ParquetMetaData>>> {
        async move {
            // `ArrowReaderOptions::file_decryption_properties()` in `parquet` 60 is gated
            // behind the `encryption` feature, which is not enabled in this workspace.
            let file_decryption_properties = None;
            let page_index_policy = options.map(|o| o.column_index_policy());

            fetch_scoped_parquet_metadata_inner(
                &self.scope,
                self.metadata_cache.as_ref(),
                self.store.as_ref(),
                &self.object_meta,
                self.metadata_size_hint,
                page_index_policy,
                file_decryption_properties,
            )
            .await
            .map_err(|e| {
                ParquetError::General(format!(
                    "Failed to fetch metadata for file {}: {e}",
                    self.object_meta.location,
                ))
            })
        }
        .boxed()
    }
}

/// [`ParquetMetadataFetcher`] backed by a scoped [`FileMetadataCache`] with pre-/post-`.await`
/// policy-version guards for scan planning.
#[derive(Debug, Clone)]
pub struct ScopedParquetMetadataFetcher {
    scope: FileMetadataScope,
    metadata_cache: Arc<FileMetadataCache>,
}

impl ScopedParquetMetadataFetcher {
    pub fn new<C: CacheScopeContext + ?Sized>(
        object_store_url: &ObjectStoreUrl,
        ctx: &C,
        metadata_cache: Arc<FileMetadataCache>,
    ) -> Self {
        Self {
            scope: FileMetadataScope::new(object_store_url, ctx),
            metadata_cache,
        }
    }
}

impl ParquetMetadataFetcher for ScopedParquetMetadataFetcher {
    fn fetch_metadata<'a>(
        &'a self,
        store: &'a Arc<dyn ObjectStore>,
        object_meta: &'a ObjectMeta,
        metadata_size_hint: Option<usize>,
        page_index_policy: Option<PageIndexPolicy>,
    ) -> BoxFuture<'a, Result<Arc<ParquetMetaData>>> {
        async move {
            fetch_scoped_parquet_metadata_inner(
                &self.scope,
                self.metadata_cache.as_ref(),
                store.as_ref(),
                object_meta,
                metadata_size_hint,
                page_index_policy,
                None,
            )
            .await
        }
        .boxed()
    }
}

#[cfg(test)]
#[expect(clippy::unwrap_used)]
mod tests {
    use std::any::Any;

    use datafusion::arrow::array::{ArrayRef, Int64Array};
    use datafusion::arrow::datatypes::{DataType, Field, Schema};
    use datafusion::arrow::record_batch::RecordBatch;
    use datafusion::common::HashMap;
    use datafusion::datasource::listing::ListingTableUrl;
    use datafusion::execution::cache::cache_manager::{
        CacheManager, CacheManagerConfig, FileMetadata,
    };
    use datafusion::execution::object_store::{DefaultObjectStoreRegistry, ObjectStoreRegistry};
    use datafusion::parquet::arrow::ArrowWriter;
    use object_store::memory::InMemory;
    use object_store::{ObjectStoreExt, PutPayload};
    use sail_common_datafusion::catalog::{
        S3Endpoint, StorageAccess, StorageCredential, TableStorageCredentials,
    };
    use sail_object_store::{
        ScopedRouteInstall, StorageCredentialFetch, StorageRouteTarget, TableOwnerKey,
        VendedRegistryTarget, VendedStoreFactory,
    };

    use super::*;

    fn try_listing_table_ref<C: CacheScopeContext + ?Sized>(
        url: &ListingTableUrl,
        ctx: &C,
    ) -> Option<TableReference> {
        try_listing_table_ref_for_prefix(&url.object_store(), url.prefix(), ctx)
    }

    fn vended_table_cache_scope<C: CacheScopeContext + ?Sized>(
        ctx: &C,
        table_url: &Url,
    ) -> RouteCachePolicy {
        let vended = ctx.vended_object_stores();
        vended_table_cache_scope_for_stores(vended.as_deref(), table_url).1
    }

    fn scoped_metadata_key(scope: &FileMetadataScope, path: &Path) -> Option<Path> {
        scope.scoped_key_for_policy(&scope.sample_read_snapshot(path).1, path)
    }

    fn minimal_parquet_bytes() -> Bytes {
        let schema = Arc::new(Schema::new(vec![Field::new("x", DataType::Int64, false)]));
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![Arc::new(Int64Array::from(vec![1_i64, 2])) as ArrayRef],
        )
        .unwrap();
        let mut buf = Vec::new();
        let mut writer = ArrowWriter::try_new(&mut buf, schema, None).unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();
        Bytes::from(buf)
    }

    struct TestScope<'a> {
        session_id: &'a str,
        vended: Option<Arc<VendedObjectStores>>,
    }

    impl<'a> TestScope<'a> {
        fn new(session_id: &'a str) -> Self {
            Self {
                session_id,
                vended: None,
            }
        }

        fn with_vended(session_id: &'a str, vended: Arc<VendedObjectStores>) -> Self {
            Self {
                session_id,
                vended: Some(vended),
            }
        }
    }

    impl CacheScopeContext for TestScope<'_> {
        fn cache_session_id(&self) -> Cow<'_, str> {
            Cow::Borrowed(self.session_id)
        }

        fn vended_object_stores(&self) -> Option<Arc<VendedObjectStores>> {
            self.vended.clone()
        }
    }

    struct TestFileMetadata;

    impl FileMetadata for TestFileMetadata {
        fn as_any(&self) -> &dyn Any {
            self
        }

        fn memory_size(&self) -> usize {
            1
        }

        fn extra_info(&self) -> HashMap<String, String> {
            HashMap::new()
        }
    }

    fn test_metadata_entry(path: &Path) -> CachedFileMetadataEntry {
        CachedFileMetadataEntry::new(
            ObjectMeta {
                location: path.clone(),
                last_modified: chrono::DateTime::<chrono::Utc>::UNIX_EPOCH,
                size: 100,
                e_tag: None,
                version: None,
            },
            Arc::new(TestFileMetadata),
        )
    }

    fn s3_creds_and_fetch(
        key: &str,
        secret: &str,
        endpoint_url: &str,
        expires_at_ms: Option<i64>,
    ) -> (TableStorageCredentials, StorageCredentialFetch) {
        let creds = TableStorageCredentials {
            credential: StorageCredential::S3 {
                access_key_id: key.to_string(),
                secret_access_key: secret.to_string(),
                session_token: None,
                endpoint: Some(S3Endpoint {
                    url: Some(endpoint_url.to_string()),
                    region: Some("us-east-1".to_string()),
                    path_style_access: Some(true),
                }),
            },
            expires_at_ms,
            access: StorageAccess::Read,
        };
        let fetch: StorageCredentialFetch = Arc::new({
            let creds = creds.clone();
            move |_| {
                let creds = creds.clone();
                Box::pin(async move { Ok(creds) })
            }
        });
        (creds, fetch)
    }

    fn test_owner() -> TableOwnerKey {
        TableOwnerKey::new("cat", ["db"], "tbl", false)
    }

    fn vended_stores_with_route(
        bucket_url: &Url,
        route_url: &Url,
        owner: &TableOwnerKey,
        endpoint_url: &str,
    ) -> (Arc<VendedObjectStores>, Arc<DefaultObjectStoreRegistry>) {
        let registry = Arc::new(DefaultObjectStoreRegistry::new());
        registry.register_store(bucket_url, Arc::new(InMemory::new()));
        let factory: VendedStoreFactory =
            Arc::new(|_| Ok(Arc::new(InMemory::new()) as Arc<dyn ObjectStore>));
        let target =
            VendedRegistryTarget::Generic(Arc::clone(&registry) as Arc<dyn ObjectStoreRegistry>);
        let stores = Arc::new(VendedObjectStores::with_factory(target, factory));
        let (initial, fetch) = s3_creds_and_fetch("key", "secret", endpoint_url, None);
        stores
            .install_all(
                owner,
                vec![ScopedRouteInstall::new(
                    StorageRouteTarget::from_url(route_url).unwrap(),
                    initial,
                    fetch,
                )],
            )
            .unwrap();
        (stores, registry)
    }

    #[test]
    fn scoped_paths_differ_only_by_object_store() -> Result<()> {
        let bucket_a = ObjectStoreUrl::parse("s3://bucket-a")?;
        let bucket_b = ObjectStoreUrl::parse("s3://bucket-b")?;
        let path = Path::from("warehouse/table/data.parquet");
        let other = Path::from("warehouse/table/other.parquet");
        let s = TestScope::new("s");
        assert_eq!(
            try_scoped_path(&bucket_a, &s, &path),
            try_scoped_path(&bucket_a, &s, &path)
        );
        assert_ne!(
            try_scoped_path(&bucket_a, &s, &path),
            try_scoped_path(&bucket_b, &s, &path)
        );
        assert_ne!(
            try_scoped_path(&bucket_a, &s, &path),
            try_scoped_path(&bucket_a, &s, &other)
        );
        assert_ne!(try_scoped_path(&bucket_a, &s, &path).unwrap(), path);
        Ok(())
    }

    #[test]
    fn listing_table_ref_matches_prefix_helper_and_differs_by_object_store() -> Result<()> {
        let bucket_a = ListingTableUrl::parse("s3://bucket-a/data/")?;
        let bucket_b = ListingTableUrl::parse("s3://bucket-b/data/")?;
        let s = TestScope::new("s");
        assert_eq!(
            try_listing_table_ref(&bucket_a, &s),
            try_listing_table_ref_for_prefix(&bucket_a.object_store(), bucket_a.prefix(), &s)
        );
        assert_ne!(
            try_listing_table_ref(&bucket_a, &s),
            try_listing_table_ref(&bucket_b, &s)
        );
        Ok(())
    }

    #[test]
    fn only_memory_scopes_differ_by_session_without_vended_routes() -> Result<()> {
        let path = Path::from("warehouse/table/data.parquet");
        let memory = ObjectStoreUrl::parse("memory://")?;
        let a = TestScope::new("a");
        let b = TestScope::new("b");
        assert_eq!(
            try_scoped_path(&memory, &a, &path),
            try_scoped_path(&memory, &a, &path)
        );
        assert_ne!(
            try_scoped_path(&memory, &a, &path),
            try_scoped_path(&memory, &b, &path)
        );
        let memory = ListingTableUrl::parse("memory:///data/")?;
        assert_ne!(
            try_listing_table_ref(&memory, &a),
            try_listing_table_ref(&memory, &b)
        );
        for url in ["s3://bucket", "file:///"] {
            let object_store_url = ObjectStoreUrl::parse(url)?;
            assert_eq!(
                try_scoped_path(&object_store_url, &a, &path),
                try_scoped_path(&object_store_url, &b, &path)
            );
            let listing_url = ListingTableUrl::parse(format!("{url}/data/"))?;
            assert_eq!(
                try_listing_table_ref(&listing_url, &a),
                try_listing_table_ref(&listing_url, &b)
            );
        }
        Ok(())
    }

    #[test]
    fn scoped_file_metadata_fetches_keep_object_stores_apart() -> Result<()> {
        let shared =
            CacheManager::try_new(&CacheManagerConfig::default())?.get_file_metadata_cache();
        let s = TestScope::new("s");
        let bucket_a_url = ObjectStoreUrl::parse("s3://bucket-a")?;
        let bucket_b_url = ObjectStoreUrl::parse("s3://bucket-b")?;
        let bucket_a = FileMetadataScope::new(&bucket_a_url, &s);
        let bucket_b = FileMetadataScope::new(&bucket_b_url, &s);
        let path = Path::from("warehouse/table/data.parquet");
        let key_a = scoped_metadata_key(&bucket_a, &path).unwrap();
        let key_b = scoped_metadata_key(&bucket_b, &path).unwrap();
        assert_ne!(key_a, key_b);
        assert_ne!(key_a, path);

        let store_a = InMemory::new();
        let store_b = InMemory::new();
        futures::executor::block_on(async {
            store_a
                .put(&path, PutPayload::from(minimal_parquet_bytes()))
                .await
                .unwrap();
            store_b
                .put(&path, PutPayload::from(minimal_parquet_bytes()))
                .await
                .unwrap();
            let meta_a = store_a.head(&path).await.unwrap();
            let meta_b = store_b.head(&path).await.unwrap();

            fetch_scoped_parquet_metadata(
                &store_a,
                &bucket_a_url,
                &s,
                shared.as_ref(),
                &meta_a,
                None,
                None,
                None,
            )
            .await
            .unwrap();
            assert!(shared.contains_key(&key_a));
            assert!(!shared.contains_key(&key_b));
            assert!(!shared.contains_key(&path));

            fetch_scoped_parquet_metadata(
                &store_b,
                &bucket_b_url,
                &s,
                shared.as_ref(),
                &meta_b,
                None,
                None,
                None,
            )
            .await
            .unwrap();
            assert!(shared.contains_key(&key_a));
            assert!(shared.contains_key(&key_b));
            assert_eq!(shared.len(), 2);
        });
        Ok(())
    }

    #[test]
    fn can_cache_after_policy_and_read_fetch_matrix() {
        let route = |instance_id, store_id, read_cache_seq, credential_epoch| {
            RouteCachePolicy::Scoped(RouteCacheScope::Route {
                instance_id,
                store_id,
                token: RouteReadToken {
                    read_cache_seq,
                    credential_epoch,
                },
            })
        };
        let r1 = route(1, 2, 7, 1);
        let r2 = route(1, 2, 7, 2);
        let r_seq = route(1, 2, 8, 1);
        let r_store = route(1, 9, 7, 1);
        let r_inst = route(9, 2, 7, 1);
        let sub = RouteCachePolicy::Scoped(RouteCacheScope::Subtree {
            instance_id: 1,
            store_id: 2,
            matching: None,
            descendants: vec![RouteReadToken {
                read_cache_seq: 7,
                credential_epoch: 1,
            }],
        });
        let amb = RouteCachePolicy::Ambient;
        let byp = RouteCachePolicy::Bypass;
        let c = || ColdReadRouteToken {
            instance_id: 1,
            store_id: 2,
            read_cache_seq: 7,
        };

        let policy_cases = [
            ("route bump", 2, &r1, 4, &r1, true),
            ("route seq change", 2, &r1, 4, &r_seq, false),
            ("odd pre version", 3, &r1, 4, &r1, false),
            ("odd post version", 2, &r1, 3, &r1, false),
            ("bypass rejected", 2, &byp, 2, &byp, false),
            ("ambient same ver", 2, &amb, 2, &amb, true),
            ("ambient bump", 2, &amb, 4, &amb, false),
            ("subtree same ver", 2, &sub, 2, &sub, true),
            ("subtree bump", 2, &sub, 4, &sub, false),
        ];
        for (label, pre_v, pre_p, post_v, post_p, expected) in policy_cases {
            assert_eq!(
                can_cache_after_policy_check(pre_v, pre_p, post_v, post_p),
                expected,
                "policy_check: {label}"
            );
        }

        let read_fetch_cases = [
            ("cold 0->1 bump", 2, &byp, Some(c()), 4, &r1, true),
            ("cold 0->1 same", 2, &byp, Some(c()), 2, &r1, true),
            ("warm route", 2, &r1, None, 4, &r1, true),
            ("0->2 rotation", 2, &byp, Some(c()), 6, &r2, false),
            ("seq change", 2, &byp, Some(c()), 4, &r_seq, false),
            ("store_id mismatch", 2, &byp, Some(c()), 4, &r_store, false),
            ("inst_id mismatch", 2, &byp, Some(c()), 4, &r_inst, false),
            ("1->Byp->2 none", 2, &byp, None, 4, &r2, false),
            ("none epoch 1", 2, &byp, None, 4, &r1, false),
            ("odd pre ver", 3, &byp, Some(c()), 4, &r1, false),
            ("odd post ver", 2, &byp, Some(c()), 5, &r1, false),
            ("non-Bypass pre", 2, &amb, Some(c()), 4, &r1, false),
            ("Bypass post", 2, &byp, Some(c()), 4, &byp, false),
            ("Subtree post", 2, &byp, Some(c()), 4, &sub, false),
            ("Ambient post", 2, &byp, Some(c()), 4, &amb, false),
        ];
        for (label, pre_v, pre_p, pre_cold, post_v, post_p, expected) in read_fetch_cases {
            assert_eq!(
                can_cache_after_read_fetch(pre_v, pre_p, pre_cold, post_v, post_p),
                expected,
                "read_fetch: {label}"
            );
        }
    }

    #[test]
    fn vended_routes_isolate_caches_across_sessions_replaces_and_subtrees() -> Result<()> {
        let bucket_url = Url::parse("s3://shared-bucket").unwrap();
        let object_store_url = ObjectStoreUrl::parse("s3://shared-bucket")?;
        let table_url = Url::parse("s3://shared-bucket/warehouse/table").unwrap();
        let table_listing_url = ListingTableUrl::parse("s3://shared-bucket/warehouse/table/")?;
        let parent_listing_url = ListingTableUrl::parse("s3://shared-bucket/warehouse/")?;
        let file_path = Path::from("warehouse/table/part-0.parquet");
        let sibling_path = Path::from("warehouse/other/part-0.parquet");
        let owner = test_owner();
        let table_target = StorageRouteTarget::from_url(&table_url).unwrap();

        let (vended_a, _registry_a) =
            vended_stores_with_route(&bucket_url, &table_url, &owner, "http://127.0.0.1:9001");
        let (vended_b, _registry_b) =
            vended_stores_with_route(&bucket_url, &table_url, &owner, "http://127.0.0.1:9002");

        let ambient = TestScope::new("ambient");
        let scope_a = TestScope::with_vended("sess-a", Arc::clone(&vended_a));
        let scope_b = TestScope::with_vended("sess-b", Arc::clone(&vended_b));

        // Vended sessions isolate from each other and from ambient for the routed path.
        assert_ne!(
            try_scoped_path(&object_store_url, &scope_a, &file_path),
            try_scoped_path(&object_store_url, &ambient, &file_path)
        );
        assert_ne!(
            try_scoped_path(&object_store_url, &scope_a, &file_path),
            try_scoped_path(&object_store_url, &scope_b, &file_path)
        );
        // Unrouted sibling path still shares ambient scope.
        assert_eq!(
            try_scoped_path(&object_store_url, &scope_a, &sibling_path),
            try_scoped_path(&object_store_url, &ambient, &sibling_path)
        );

        // Listing scope isolates both table prefix and parent subtree containing descendant route.
        assert_ne!(
            try_listing_table_ref(&table_listing_url, &scope_a),
            try_listing_table_ref(&table_listing_url, &ambient)
        );
        assert_ne!(
            try_listing_table_ref(&table_listing_url, &scope_a),
            try_listing_table_ref(&table_listing_url, &scope_b)
        );
        assert_ne!(
            try_listing_table_ref(&parent_listing_url, &scope_a),
            try_listing_table_ref(&parent_listing_url, &ambient)
        );
        assert_ne!(
            vended_table_cache_scope(&scope_a, &table_url),
            vended_table_cache_scope(&scope_b, &table_url)
        );
        assert_eq!(
            vended_table_cache_scope(&ambient, &table_url),
            RouteCachePolicy::Ambient
        );

        // SessionConfig helper returns matching policy and fails closed on unparseable URL paths.
        let config_a = SessionConfig::new().with_extension(Arc::clone(&vended_a));
        let (ver_a, pol_a) = vended_table_cache_scope_with_version(&config_a, &table_url);
        assert_eq!(ver_a & 1, 0);
        assert_eq!(pol_a, vended_table_cache_scope(&scope_a, &table_url));
        let malformed_url = Url::parse("s3://shared-bucket/warehouse/%ff/table").unwrap();
        assert_eq!(
            vended_table_cache_scope_with_version(&config_a, &malformed_url).1,
            RouteCachePolicy::Bypass
        );
        // Without any vended routes installed, ambient caching applies without path parsing.
        let empty_registry = Arc::new(DefaultObjectStoreRegistry::new());
        let empty_factory: VendedStoreFactory =
            Arc::new(|_| Ok(Arc::new(InMemory::new()) as Arc<dyn ObjectStore>));
        let empty_vended = Arc::new(VendedObjectStores::with_factory(
            VendedRegistryTarget::Generic(empty_registry as Arc<dyn ObjectStoreRegistry>),
            empty_factory,
        ));
        let empty_config = SessionConfig::new().with_extension(empty_vended);
        assert_eq!(
            vended_table_cache_scope_with_version(&empty_config, &malformed_url),
            (0, RouteCachePolicy::Ambient)
        );

        // Shared FileMetadataCache isolates entries across sessions.
        let shared =
            CacheManager::try_new(&CacheManagerConfig::default())?.get_file_metadata_cache();
        let meta_ambient = FileMetadataScope::new(&object_store_url, &ambient);
        let meta_a = FileMetadataScope::new(&object_store_url, &scope_a);
        let meta_b = FileMetadataScope::new(&object_store_url, &scope_b);

        let key_a = scoped_metadata_key(&meta_a, &file_path).unwrap();
        let key_b = scoped_metadata_key(&meta_b, &file_path).unwrap();
        let key_ambient = scoped_metadata_key(&meta_ambient, &file_path).unwrap();
        let sibling_key_ambient = scoped_metadata_key(&meta_ambient, &sibling_path).unwrap();
        let sibling_key_a = scoped_metadata_key(&meta_a, &sibling_path).unwrap();
        let sibling_key_b = scoped_metadata_key(&meta_b, &sibling_path).unwrap();
        assert_ne!(key_a, key_b);
        assert_ne!(key_a, key_ambient);
        assert_eq!(sibling_key_ambient, sibling_key_a);
        assert_eq!(sibling_key_ambient, sibling_key_b);

        shared.put(&key_a, test_metadata_entry(&file_path));
        shared.put(&sibling_key_ambient, test_metadata_entry(&sibling_path));
        assert!(shared.contains_key(&key_a));
        assert!(!shared.contains_key(&key_b));
        assert!(!shared.contains_key(&key_ambient));
        assert!(shared.contains_key(&sibling_key_ambient));
        assert!(shared.contains_key(&sibling_key_a));
        // Scoped cache keys must single-encode `base_prefix` without `%252F` double-encoding.
        for raw_key in shared.list_entries().into_keys() {
            assert!(
                !raw_key.as_ref().contains("%252F"),
                "unexpected double-encoded scope key: {raw_key}"
            );
        }

        // Cold-installing an expired credential puts cache helpers into Bypass without inserting.
        let (expired_creds, expired_fetch) = s3_creds_and_fetch(
            "expired-key",
            "expired-secret",
            "http://127.0.0.1:9001",
            Some(1),
        );
        vended_a.remove(&owner);
        vended_a
            .install_all(
                &owner,
                vec![ScopedRouteInstall::new(
                    table_target,
                    expired_creds,
                    expired_fetch,
                )],
            )
            .unwrap();
        assert_eq!(
            try_scoped_path(&object_store_url, &scope_a, &file_path),
            None
        );
        assert_eq!(try_listing_table_ref(&table_listing_url, &scope_a), None);
        assert_eq!(try_listing_table_ref(&parent_listing_url, &scope_a), None);
        assert_eq!(
            vended_table_cache_scope(&scope_a, &table_url),
            RouteCachePolicy::Bypass
        );
        assert!(scoped_metadata_key(&meta_a, &file_path).is_none());

        let entries_before = shared.len();
        let expired_store = InMemory::new();
        futures::executor::block_on(async {
            expired_store
                .put(&file_path, PutPayload::from(minimal_parquet_bytes()))
                .await
                .unwrap();
            let meta = expired_store.head(&file_path).await.unwrap();
            fetch_scoped_parquet_metadata(
                &expired_store,
                &object_store_url,
                &scope_a,
                shared.as_ref(),
                &meta,
                None,
                None,
                None,
            )
            .await
            .unwrap();
        });
        assert_eq!(shared.len(), entries_before);

        // Removing the route reverts session A to ambient scope.
        vended_a.remove(&owner);
        assert_eq!(
            vended_table_cache_scope(&scope_a, &table_url),
            RouteCachePolicy::Ambient
        );
        assert_eq!(
            try_scoped_path(&object_store_url, &scope_a, &file_path),
            try_scoped_path(&object_store_url, &ambient, &file_path)
        );
        Ok(())
    }
}
