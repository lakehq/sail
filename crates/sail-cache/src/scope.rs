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
use std::sync::{Arc, Mutex};

use bytes::Bytes;
use datafusion::catalog::Session;
use datafusion::common::{DataFusionError, HashMap, Result, TableReference};
use datafusion::datasource::physical_plan::parquet::file_format::ObjectStoreFetch;
use datafusion::datasource::physical_plan::parquet::metadata::{
    CachedParquetMetaData, DFParquetMetadata,
};
use datafusion::datasource::physical_plan::parquet::{
    DefaultParquetFileReaderFactory, ParquetAccessPlan, ParquetFileReaderFactory,
    ParquetRowSelection,
};
use datafusion::execution::cache::TableScopedPath;
use datafusion::execution::cache::cache_manager::{
    CachedFileMetadataEntry, FileMetadataCache, ListFilesCache,
};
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
use sail_common_datafusion::extension::{SessionExtension, SessionExtensionAccessor};
use sail_common_datafusion::scan::ParquetMetadataFetcher;
use sail_object_store::{ColdReadRouteToken, RouteReadToken, VendedObjectStores};
pub use sail_object_store::{RouteCachePolicy, RouteCacheScope};
use tokio::sync::watch;
use url::Url;

use crate::file_listing_cache::MokaFileListingCache;
use crate::file_range_cache::{FileRangeCacheKey, MokaFileRangeCache};

/// Session or task context used to compute cache isolation scopes.
pub trait CacheScopeContext {
    fn cache_session_id(&self) -> Cow<'_, str>;
    fn vended_object_stores(&self) -> Option<Arc<VendedObjectStores>>;
    fn file_range_cache(&self) -> Option<Arc<MokaFileRangeCache>> {
        None
    }
    fn metadata_single_flight(&self) -> Option<Arc<ParquetMetadataSingleFlight>> {
        None
    }
}

/// Adapter allowing any [`SessionExtensionAccessor`] to participate in cache scoping.
pub struct SessionExtensionCacheScope<'a, C: SessionExtensionAccessor + ?Sized>(pub &'a C);

impl<C: SessionExtensionAccessor + ?Sized> CacheScopeContext for SessionExtensionCacheScope<'_, C> {
    fn cache_session_id(&self) -> Cow<'_, str> {
        Cow::Owned(format!("env:{:p}", Arc::as_ptr(&self.0.runtime_env())))
    }

    fn vended_object_stores(&self) -> Option<Arc<VendedObjectStores>> {
        self.0
            .session_config()
            .get_extension::<VendedObjectStores>()
    }

    fn file_range_cache(&self) -> Option<Arc<MokaFileRangeCache>> {
        self.0
            .session_config()
            .get_extension::<MokaFileRangeCache>()
    }

    fn metadata_single_flight(&self) -> Option<Arc<ParquetMetadataSingleFlight>> {
        self.0
            .session_config()
            .get_extension::<ParquetMetadataSingleFlight>()
    }
}

impl CacheScopeContext for dyn Session + '_ {
    fn cache_session_id(&self) -> Cow<'_, str> {
        Cow::Borrowed(self.session_id())
    }

    fn vended_object_stores(&self) -> Option<Arc<VendedObjectStores>> {
        self.config().get_extension::<VendedObjectStores>()
    }

    fn file_range_cache(&self) -> Option<Arc<MokaFileRangeCache>> {
        self.config().get_extension::<MokaFileRangeCache>()
    }

    fn metadata_single_flight(&self) -> Option<Arc<ParquetMetadataSingleFlight>> {
        self.config().get_extension::<ParquetMetadataSingleFlight>()
    }
}

impl CacheScopeContext for SessionState {
    fn cache_session_id(&self) -> Cow<'_, str> {
        Cow::Borrowed(self.session_id())
    }

    fn vended_object_stores(&self) -> Option<Arc<VendedObjectStores>> {
        self.config().get_extension::<VendedObjectStores>()
    }

    fn file_range_cache(&self) -> Option<Arc<MokaFileRangeCache>> {
        self.config().get_extension::<MokaFileRangeCache>()
    }

    fn metadata_single_flight(&self) -> Option<Arc<ParquetMetadataSingleFlight>> {
        self.config().get_extension::<ParquetMetadataSingleFlight>()
    }
}

impl CacheScopeContext for TaskContext {
    fn cache_session_id(&self) -> Cow<'_, str> {
        Cow::Owned(self.session_id())
    }

    fn vended_object_stores(&self) -> Option<Arc<VendedObjectStores>> {
        self.session_config().get_extension::<VendedObjectStores>()
    }

    fn file_range_cache(&self) -> Option<Arc<MokaFileRangeCache>> {
        self.session_config().get_extension::<MokaFileRangeCache>()
    }

    fn metadata_single_flight(&self) -> Option<Arc<ParquetMetadataSingleFlight>> {
        self.session_config()
            .get_extension::<ParquetMetadataSingleFlight>()
    }
}

impl<T: CacheScopeContext + ?Sized> CacheScopeContext for &T {
    fn cache_session_id(&self) -> Cow<'_, str> {
        (**self).cache_session_id()
    }

    fn vended_object_stores(&self) -> Option<Arc<VendedObjectStores>> {
        (**self).vended_object_stores()
    }

    fn file_range_cache(&self) -> Option<Arc<MokaFileRangeCache>> {
        (**self).file_range_cache()
    }

    fn metadata_single_flight(&self) -> Option<Arc<ParquetMetadataSingleFlight>> {
        (**self).metadata_single_flight()
    }
}

impl<T: CacheScopeContext + ?Sized> CacheScopeContext for Arc<T> {
    fn cache_session_id(&self) -> Cow<'_, str> {
        (**self).cache_session_id()
    }

    fn vended_object_stores(&self) -> Option<Arc<VendedObjectStores>> {
        (**self).vended_object_stores()
    }

    fn file_range_cache(&self) -> Option<Arc<MokaFileRangeCache>> {
        (**self).file_range_cache()
    }

    fn metadata_single_flight(&self) -> Option<Arc<ParquetMetadataSingleFlight>> {
        (**self).metadata_single_flight()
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

fn canonical_object_store_url_str(object_store_url: &ObjectStoreUrl) -> Cow<'_, str> {
    let raw = object_store_url.as_str();
    let scheme = AsRef::<Url>::as_ref(object_store_url).scheme();
    let canonical = sail_common_datafusion::catalog::canonical_storage_scheme(scheme);
    if canonical.as_ref() == scheme {
        Cow::Borrowed(raw)
    } else if let Some(after_scheme) = raw.strip_prefix(scheme) {
        Cow::Owned(format!("{canonical}{after_scheme}"))
    } else {
        Cow::Borrowed(raw)
    }
}

/// Returns the base cache scope of the object store at `object_store_url` in `ctx`.
/// Only `memory` URLs include the session ID in the base scope.
fn base_cache_scope<'a, C: CacheScopeContext + ?Sized>(
    object_store_url: &'a ObjectStoreUrl,
    ctx: &C,
) -> Cow<'a, str> {
    let url = canonical_object_store_url_str(object_store_url);
    if url.starts_with("memory:") {
        Cow::Owned(format!("{url} session {}", ctx.cache_session_id()))
    } else {
        url
    }
}

/// Returns the base cache scope of the object store at `object_store_url` in the session with
/// `session_id`. Only `memory` URLs include the session ID in the base scope.
pub(crate) fn base_cache_scope_for_session<'a>(
    object_store_url: &'a ObjectStoreUrl,
    session_id: &str,
) -> Cow<'a, str> {
    let url = canonical_object_store_url_str(object_store_url);
    if url.starts_with("memory:") {
        Cow::Owned(format!("{url} session {session_id}"))
    } else {
        url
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

/// Returns `(policy_version, RouteCachePolicy)` for listing `prefix` in the object store at
/// `object_store_url` in `ctx`, sampling `policy_version()` before `listing_route_cache_policy`.
pub fn listing_route_cache_policy_with_version<C: CacheScopeContext + ?Sized>(
    object_store_url: &ObjectStoreUrl,
    ctx: &C,
    prefix: &Path,
) -> (u64, RouteCachePolicy) {
    let vended = ctx.vended_object_stores();
    sample_listing_policy(vended.as_deref(), object_store_url, prefix)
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

const HEAD_CACHE_SCHEMA: &str = "head";

/// Returns the table reference that scopes single-file `HEAD` cache entries at `path` in the
/// object store at `object_store_url` in `ctx`, namespaced separately from directory listing
/// entries so `HEAD` results never collide with or poison recursive directory listings.
pub fn try_head_table_ref_for_path_with_version<C: CacheScopeContext + ?Sized>(
    object_store_url: &ObjectStoreUrl,
    path: &Path,
    ctx: &C,
) -> (u64, bool, Option<TableReference>) {
    let (policy_version, is_route_scoped, table_ref) =
        try_listing_table_ref_for_prefix_with_version(object_store_url, path, ctx);
    let head_ref = table_ref.map(|table_ref| match table_ref {
        TableReference::Bare { table } => TableReference::partial(HEAD_CACHE_SCHEMA, table),
        other => other,
    });
    (policy_version, is_route_scoped, head_ref)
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

/// Returns the uniform [`TableReference`] that scopes file listing cache entries across the
/// entire subtree under `prefix` in the object store at `object_store_url` in `ctx`, or `None`
/// when the listing cache must be bypassed, a route transition is in flight, or descendant
/// routes split the subtree (`RouteCacheScope::Subtree`).
pub fn try_uniform_listing_table_ref_for_subtree<C: CacheScopeContext + ?Sized>(
    object_store_url: &ObjectStoreUrl,
    prefix: &Path,
    ctx: &C,
) -> Option<TableReference> {
    let vended = ctx.vended_object_stores();
    let (policy_version, policy) =
        sample_listing_policy(vended.as_deref(), object_store_url, prefix);
    if policy_version & 1 == 1
        || matches!(
            policy,
            RouteCachePolicy::Bypass | RouteCachePolicy::Scoped(RouteCacheScope::Subtree { .. })
        )
    {
        return None;
    }
    resolve_cache_scope(object_store_url, ctx, &policy).map(|s| TableReference::bare(s.as_ref()))
}

/// Extracts the base object-store scope from a bare listing-cache [`TableReference`], stripping
/// any trailing `" vended <instance_id>:<store_id>:<token>"` suffix.
pub(crate) fn extract_base_listing_scope(table: &TableReference) -> Option<&str> {
    let raw = match table {
        TableReference::Bare { table } => table.as_ref(),
        TableReference::Partial { schema, table } if schema.as_ref() == HEAD_CACHE_SCHEMA => {
            table.as_ref()
        }
        _ => return None,
    };
    if let Some((base, suffix)) = raw.rsplit_once(" vended ") {
        let mut parts = suffix.splitn(3, ':');
        if let (Some(inst), Some(store), Some(rest)) = (parts.next(), parts.next(), parts.next())
            && !inst.is_empty()
            && inst.bytes().all(|b| b.is_ascii_digit())
            && !store.is_empty()
            && store.bytes().all(|b| b.is_ascii_digit())
            && !rest.is_empty()
        {
            return Some(base);
        }
    }
    Some(raw)
}

/// Normalizes a base listing-cache scope string strictly for invalidation equivalence matching,
/// canonicalizing cloud scheme aliases (including Azure container-only and qualified schemes plus
/// public Blob/DFS host aliases while preserving Fabric private-link endpoints) and
/// ASCII-lowercasing non-`memory:` authorities while keeping `memory:` authorities and session IDs
/// case-sensitive.
pub(crate) fn invalidation_scope_key(base_scope: &str) -> Cow<'_, str> {
    if base_scope.starts_with("memory:") {
        return Cow::Borrowed(base_scope);
    }
    let Some((scheme, after_slashes)) = base_scope.split_once("://") else {
        return Cow::Borrowed(base_scope);
    };
    if scheme.eq_ignore_ascii_case("memory") {
        return Cow::Owned(format!("memory://{after_slashes}"));
    }
    let (authority, tail) = match after_slashes.split_once('/') {
        Some((authority, tail)) => (authority, Some(tail)),
        None => (after_slashes, None),
    };
    let (userinfo, host_port) = match authority.rsplit_once('@') {
        Some((user, hp)) => (Some(user), hp),
        None => (None, authority),
    };
    let username = userinfo.map_or("", |u| u.split_once(':').map_or(u, |(name, _)| name));
    let canonical_scheme: Cow<'_, str> = if scheme.eq_ignore_ascii_case("s3")
        || scheme.eq_ignore_ascii_case("s3a")
        || scheme.eq_ignore_ascii_case("s3n")
    {
        Cow::Borrowed("s3")
    } else if scheme.eq_ignore_ascii_case("gs") || scheme.eq_ignore_ascii_case("gcs") {
        Cow::Borrowed("gs")
    } else if scheme.eq_ignore_ascii_case("az")
        || scheme.eq_ignore_ascii_case("abfs")
        || scheme.eq_ignore_ascii_case("abfss")
        || scheme.eq_ignore_ascii_case("wasb")
        || scheme.eq_ignore_ascii_case("wasbs")
        || ((scheme.eq_ignore_ascii_case("azure") || scheme.eq_ignore_ascii_case("adl"))
            && username.is_empty())
    {
        Cow::Borrowed("az")
    } else if scheme.bytes().all(|b| !b.is_ascii_uppercase()) {
        Cow::Borrowed(scheme)
    } else {
        Cow::Owned(scheme.to_ascii_lowercase())
    };
    let rewritten_authority = if canonical_scheme.as_ref() == "https"
        || (canonical_scheme.as_ref() == "az" && !username.is_empty())
    {
        let (host, port) = if host_port.starts_with('[') {
            (host_port, None)
        } else {
            match host_port.split_once(':') {
                Some((h, p)) => (h, Some(p)),
                None => (host_port, None),
            }
        };
        let lower_host: Cow<'_, str> = if host.bytes().any(|b| b.is_ascii_uppercase()) {
            Cow::Owned(host.to_ascii_lowercase())
        } else {
            Cow::Borrowed(host)
        };
        if let Some((account, domain)) = lower_host.split_once('.')
            && let Some(service) = domain.strip_prefix("dfs.")
            && matches!(service, "core.windows.net" | "fabric.microsoft.com")
        {
            let port_lower;
            let (colon, port_str) = match port {
                Some(p) => {
                    port_lower = p.to_ascii_lowercase();
                    (":", port_lower.as_str())
                }
                None => ("", ""),
            };
            Some(match userinfo {
                Some(user) => format!(
                    "{}@{account}.blob.{service}{colon}{port_str}",
                    user.to_ascii_lowercase()
                ),
                None => format!("{account}.blob.{service}{colon}{port_str}"),
            })
        } else {
            None
        }
    } else {
        None
    };
    if rewritten_authority.is_none()
        && canonical_scheme.as_ref() == scheme
        && !authority.bytes().any(|b| b.is_ascii_uppercase())
    {
        return Cow::Borrowed(base_scope);
    }
    let norm_authority = rewritten_authority.unwrap_or_else(|| authority.to_ascii_lowercase());
    match tail {
        Some(tail) => Cow::Owned(format!("{canonical_scheme}://{norm_authority}/{tail}")),
        None => Cow::Owned(format!("{canonical_scheme}://{norm_authority}")),
    }
}

/// Prunes duplicate and descendant paths when an ancestor path is already present.
///
/// Component-wise lexicographical sorting places every descendant immediately after its
/// ancestor (before any sibling sharing a string prefix such as `db-other`), and root `""` first.
fn prune_prefixes(mut paths: Vec<Path>) -> Vec<Path> {
    paths.sort_by(|a, b| a.parts().cmp(b.parts()));
    let mut pruned: Vec<Path> = Vec::with_capacity(paths.len());
    for path in paths {
        if path.as_ref().is_empty() {
            return vec![path];
        }
        if !pruned.last().is_some_and(|anc| path.prefix_matches(anc)) {
            pruned.push(path);
        }
    }
    pruned
}

/// Returns `true` when `a` and `b` are equal or one is an ancestor of the other.
#[inline]
pub(crate) fn paths_overlap(a: &Path, b: &Path) -> bool {
    a.prefix_matches(b) || b.prefix_matches(a)
}

/// Returns `true` when `key` is unscoped or its extracted invalidation scope matches
/// `target_invalidation_scope` and its path overlaps `prefix`.
#[inline]
pub(crate) fn key_matches_prefix(
    key: &TableScopedPath,
    target_invalidation_scope: &str,
    prefix: &Path,
) -> bool {
    key.table.as_ref().is_none_or(|t| {
        extract_base_listing_scope(t)
            .is_some_and(|b| invalidation_scope_key(b).as_ref() == target_invalidation_scope)
    }) && paths_overlap(&key.path, prefix)
}

/// Pre-grouped, ancestor-pruned prefix matcher for single-pass batch invalidation.
pub(crate) struct ScopedPrefixMatcher {
    by_scope: HashMap<String, Vec<Path>>,
    unscoped: Vec<Path>,
}

impl ScopedPrefixMatcher {
    pub(crate) fn new(targets: &[(ObjectStoreUrl, Path)], session_id: &str) -> Option<Self> {
        if targets.is_empty() {
            return None;
        }
        let mut by_scope: HashMap<String, Vec<Path>> = HashMap::new();
        for (url, prefix) in targets {
            let base = base_cache_scope_for_session(url, session_id);
            by_scope
                .entry(invalidation_scope_key(base.as_ref()).into_owned())
                .or_default()
                .push(prefix.clone());
        }
        let mut all_prefixes = Vec::new();
        for prefixes in by_scope.values_mut() {
            *prefixes = prune_prefixes(std::mem::take(prefixes));
            all_prefixes.extend(prefixes.iter().cloned());
        }
        let unscoped = prune_prefixes(all_prefixes);
        Some(Self { by_scope, unscoped })
    }

    pub(crate) fn matches(&self, key: &TableScopedPath) -> bool {
        let prefixes = match &key.table {
            Some(scope) => {
                let Some(base) = extract_base_listing_scope(scope) else {
                    return false;
                };
                let norm = invalidation_scope_key(base);
                match self.by_scope.get(norm.as_ref()) {
                    Some(prefixes) => prefixes,
                    None => return false,
                }
            }
            None => &self.unscoped,
        };
        prefixes
            .iter()
            .any(|prefix| paths_overlap(&key.path, prefix))
    }
}

#[derive(Clone)]
enum ListingCacheTarget {
    Moka(Arc<MokaFileListingCache>),
    Generic(Arc<ListFilesCache>),
}

impl fmt::Debug for ListingCacheTarget {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Moka(_) => f.write_str("Moka(..)"),
            Self::Generic(_) => f.write_str("Generic(..)"),
        }
    }
}

impl ListingCacheTarget {
    fn resolve(context: &TaskContext) -> Option<Self> {
        let runtime_cache = context.runtime_env().cache_manager.get_list_files_cache()?;
        let target = match context
            .session_config()
            .get_extension::<MokaFileListingCache>()
            .filter(|moka| std::ptr::addr_eq(Arc::as_ptr(moka), Arc::as_ptr(&runtime_cache)))
        {
            Some(moka) => Self::Moka(moka),
            None => Self::Generic(runtime_cache),
        };
        Some(target)
    }

    fn invalidate(&self, targets: &[(ObjectStoreUrl, Path)], session_id: &str) {
        match self {
            Self::Moka(cache) => cache.invalidate_prefixes(targets, session_id),
            Self::Generic(cache) => match targets {
                [] => {}
                [(url, prefix)] => {
                    let base = base_cache_scope_for_session(url, session_id);
                    let target_scope = invalidation_scope_key(base.as_ref());
                    for key in cache.list_entries().into_keys() {
                        if key_matches_prefix(&key, target_scope.as_ref(), prefix) {
                            cache.remove(&key);
                        }
                    }
                }
                _ => {
                    if let Some(matcher) = ScopedPrefixMatcher::new(targets, session_id) {
                        for key in cache.list_entries().into_keys() {
                            if matcher.matches(&key) {
                                cache.remove(&key);
                            }
                        }
                    }
                }
            },
        }
    }
}

/// Resolved file listing cache handle + session ID that can be moved into a completion-preserving
/// task to invalidate locations discovered before or after a storage mutation.
#[derive(Clone, Debug)]
pub struct ListingCacheScope {
    target: ListingCacheTarget,
    session_id: String,
}

impl ListingCacheScope {
    /// Resolves the listing cache scope from `context`, or returns `None` when no file listing
    /// cache is configured on the runtime.
    pub fn resolve(context: &TaskContext) -> Option<Self> {
        let target = ListingCacheTarget::resolve(context)?;
        Some(Self {
            target,
            session_id: context.session_id(),
        })
    }

    /// Parses `location` and invalidates overlapping cached file listings immediately.
    pub fn invalidate_location(&self, location: &str) {
        if let Ok(target) = sail_object_store::parse_object_store_location(location) {
            self.target.invalidate(&[target], &self.session_id);
        }
    }

    /// Parses `location` and returns an RAII guard that invalidates overlapping cached file
    /// listings when dropped.
    pub fn guard_location(&self, location: &str) -> Option<ListingCacheGuard> {
        self.guard_locations([location])
    }

    /// Parses `locations` and returns an RAII guard that invalidates overlapping cached file
    /// listings across all valid locations in a single cache pass when dropped.
    pub fn guard_locations<I, S>(&self, locations: I) -> Option<ListingCacheGuard>
    where
        I: IntoIterator<Item = S>,
        S: AsRef<str>,
    {
        let targets: Arc<[(ObjectStoreUrl, Path)]> = locations
            .into_iter()
            .filter_map(|location| {
                sail_object_store::parse_object_store_location(location.as_ref()).ok()
            })
            .collect();
        if targets.is_empty() {
            return None;
        }
        Some(ListingCacheGuard(ListingCacheInvalidation {
            target: self.target.clone(),
            session_id: self.session_id.clone(),
            targets,
        }))
    }
}

/// Captured file listing cache invalidation handle for one or more `(object_store_url, prefix)`
/// targets.
///
/// Uses [`MokaFileListingCache::invalidate_prefixes`] directly when attached to the session
/// config and matching the runtime cache (avoiding `list_entries()` cloning), falling back
/// to the generic [`ListFilesCache`] trait otherwise.
#[derive(Clone, Debug)]
pub struct ListingCacheInvalidation {
    target: ListingCacheTarget,
    session_id: String,
    targets: Arc<[(ObjectStoreUrl, Path)]>,
}

/// RAII guard that invalidates overlapping file listing cache entries when dropped.
///
/// Ensures cache invalidation runs on every exit path (success, error, or panic)
/// after storage mutations may have already occurred.
#[must_use = "the guard invalidates the cache when dropped; bind it to keep it alive across the mutation"]
#[derive(Debug)]
pub struct ListingCacheGuard(ListingCacheInvalidation);

impl Drop for ListingCacheGuard {
    fn drop(&mut self) {
        self.0
            .target
            .invalidate(&self.0.targets, &self.0.session_id);
    }
}

impl ListingCacheInvalidation {
    /// Captures the listing cache invalidation handle for `(object_store_url, prefix)`,
    /// or returns `None` when no file listing cache is configured on the runtime.
    pub fn new(
        context: &TaskContext,
        object_store_url: ObjectStoreUrl,
        prefix: Path,
    ) -> Option<Self> {
        Self::from_targets(context, vec![(object_store_url, prefix)])
    }

    /// Captures the listing cache invalidation handle for multiple `(object_store_url, prefix)`
    /// targets, or returns `None` when no file listing cache is configured or `targets` is empty.
    pub fn from_targets(
        context: &TaskContext,
        targets: Vec<(ObjectStoreUrl, Path)>,
    ) -> Option<Self> {
        if targets.is_empty() {
            return None;
        }
        let target = ListingCacheTarget::resolve(context)?;
        Some(Self {
            target,
            session_id: context.session_id(),
            targets: Arc::from(targets),
        })
    }

    /// Captures the listing cache invalidation handle for a local filesystem `path`, or
    /// returns `None` when no file listing cache is configured or `path` is invalid.
    ///
    /// Call [`Self::guard`] right before mutating storage so pre-mutation validation errors do
    /// not trigger cache eviction.
    pub fn from_local_path(context: &TaskContext, path: &std::path::Path) -> Option<Self> {
        let target = ListingCacheTarget::resolve(context)?;
        let (object_store_url, prefix) =
            sail_object_store::parse_local_object_store_path(path).ok()?;
        Some(Self {
            target,
            session_id: context.session_id(),
            targets: Arc::from([(object_store_url, prefix)]),
        })
    }

    /// Arms this handle as an RAII [`ListingCacheGuard`].
    pub fn guard(self) -> ListingCacheGuard {
        ListingCacheGuard(self)
    }

    /// Parses `location` and returns an RAII guard that invalidates overlapping cached file
    /// listings when dropped, or `None` when no file listing cache is configured or `location`
    /// cannot be parsed.
    pub fn for_location(context: &TaskContext, location: &str) -> Option<ListingCacheGuard> {
        Self::for_locations(context, [location])
    }

    /// Parses `locations` and returns an RAII guard that invalidates overlapping cached file
    /// listings across all valid locations in a single cache pass when dropped, or `None` when
    /// no file listing cache is configured or no valid locations are provided.
    pub fn for_locations<I, S>(context: &TaskContext, locations: I) -> Option<ListingCacheGuard>
    where
        I: IntoIterator<Item = S>,
        S: AsRef<str>,
    {
        let target = ListingCacheTarget::resolve(context)?;
        let targets: Arc<[(ObjectStoreUrl, Path)]> = locations
            .into_iter()
            .filter_map(|location| {
                sail_object_store::parse_object_store_location(location.as_ref()).ok()
            })
            .collect();
        if targets.is_empty() {
            return None;
        }
        Some(ListingCacheGuard(Self {
            target,
            session_id: context.session_id(),
            targets,
        }))
    }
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

/// Returns `(policy_version, RouteCachePolicy, Option<Path>)` for a table root URL in `ctx`,
/// decoding the URL path via [`Path::from_url_path`] and sampling the subtree/listing-aware
/// vended route policy so descendant route changes cannot reuse stale table-level cache entries.
pub fn try_scoped_table_path_with_policy<C: CacheScopeContext + ?Sized>(
    object_store_url: &ObjectStoreUrl,
    ctx: &C,
    table_url: &Url,
) -> (u64, RouteCachePolicy, Option<Path>) {
    let vended = ctx.vended_object_stores();
    let (policy_version, policy) =
        vended_table_cache_scope_for_stores(vended.as_deref(), table_url);
    // Bypass table-level caching for ephemeral `memory:` stores so global caches can never
    // reuse entries if a dropped runtime's address or session state is recycled.
    if table_url.scheme().eq_ignore_ascii_case("memory")
        || object_store_url.as_str().starts_with("memory://")
    {
        return (policy_version, RouteCachePolicy::Bypass, None);
    }
    let Ok(decoded_path) = Path::from_url_path(table_url.path()) else {
        return (policy_version, RouteCachePolicy::Bypass, None);
    };
    let scoped = resolve_cache_scope(object_store_url, ctx, &policy)
        .map(|scope| prefixed(PathPart::from(scope.as_ref()), &decoded_path));
    (policy_version, policy, scoped)
}

/// Pre-encoded object-store cache scope shared by Parquet metadata helpers.
#[derive(Clone)]
struct FileMetadataScope {
    object_store_url: ObjectStoreUrl,
    /// Single-segment pre-encoded base scope path (avoiding re-percent-encoding on every lookup).
    base_prefix: Path,
    vended: Option<Arc<VendedObjectStores>>,
    /// When `true`, callers guarantee that data file paths are immutable by protocol
    /// (e.g. Delta Lake / Iceberg data files) and may be cached on remote object stores
    /// even when `ObjectMeta` omits `e_tag` and `version`.
    immutable_files: bool,
}

impl fmt::Debug for FileMetadataScope {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("FileMetadataScope")
            .field("object_store_url", &self.object_store_url)
            .field("base_prefix", &self.base_prefix)
            .field("has_vended", &self.vended.is_some())
            .field("immutable_files", &self.immutable_files)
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
            immutable_files: false,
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

fn is_local_or_memory_store(url: &ObjectStoreUrl) -> bool {
    let url = url.as_str();
    url.starts_with("memory://") || url.starts_with("file://")
}

/// Returns `true` when `object_meta` carries a non-empty `e_tag` or `version` validator
/// capable of distinguishing same-second, same-size overwrites on remote object stores.
pub fn has_object_validator(object_meta: &ObjectMeta) -> bool {
    object_meta.e_tag.as_deref().is_some_and(|s| !s.is_empty())
        || object_meta
            .version
            .as_deref()
            .is_some_and(|s| !s.is_empty())
}

/// Strong validation for cached [`ObjectMeta`] entries: requires matching `size`,
/// `last_modified`, `e_tag`, and `version`.
pub fn object_meta_matches_cached(cached: &ObjectMeta, current: &ObjectMeta) -> bool {
    cached.size == current.size
        && cached.last_modified == current.last_modified
        && cached.e_tag == current.e_tag
        && cached.version == current.version
}

/// Returns `true` when file metadata or statistics caches should bypass `object_meta`
/// because a remote object store did not provide a non-empty `e_tag` or `version` validator.
pub fn should_bypass_unvalidated_remote_cache(
    url: &ObjectStoreUrl,
    object_meta: &ObjectMeta,
) -> bool {
    !is_local_or_memory_store(url) && !has_object_validator(object_meta)
}

// Coordinate planning and execution by file identity, regardless of the requested indexes.
// Otherwise a late footer-only read can overwrite a concurrently cached page index.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct InFlightMetadataKey {
    scoped_key: Path,
    size: u64,
    last_modified_secs: i64,
    last_modified_nanos: u32,
    e_tag: Option<String>,
    version: Option<String>,
    policy_version: u64,
}

impl InFlightMetadataKey {
    fn new(scoped_key: &Path, object_meta: &ObjectMeta, policy_version: u64) -> Self {
        Self {
            scoped_key: scoped_key.clone(),
            size: object_meta.size,
            last_modified_secs: object_meta.last_modified.timestamp(),
            last_modified_nanos: object_meta.last_modified.timestamp_subsec_nanos(),
            e_tag: object_meta.e_tag.clone(),
            version: object_meta.version.clone(),
            policy_version,
        }
    }
}

#[derive(Clone)]
enum InFlightState {
    Pending,
    Ready(Option<Arc<ParquetMetaData>>),
}

/// Coalesces concurrent Parquet metadata and page-index upgrades for the same scoped file key
/// so multi-partition scans read and decode each file's page index once.
#[derive(Default)]
pub struct ParquetMetadataSingleFlight {
    in_flight: Mutex<HashMap<InFlightMetadataKey, watch::Receiver<InFlightState>>>,
}

impl fmt::Debug for ParquetMetadataSingleFlight {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ParquetMetadataSingleFlight")
            .finish_non_exhaustive()
    }
}

impl SessionExtension for ParquetMetadataSingleFlight {
    fn name() -> &'static str {
        "parquet metadata single-flight"
    }
}

enum InFlightAcquire<'a> {
    Leader(InFlightGuard<'a>),
    Waiter(watch::Receiver<InFlightState>),
}

struct InFlightGuard<'a> {
    single_flight: &'a ParquetMetadataSingleFlight,
    key: InFlightMetadataKey,
    tx: Option<watch::Sender<InFlightState>>,
    result: Option<Arc<ParquetMetaData>>,
}

impl InFlightGuard<'_> {
    fn finish(mut self, metadata: Arc<ParquetMetaData>) {
        self.result = Some(metadata);
    }
}

impl Drop for InFlightGuard<'_> {
    fn drop(&mut self) {
        let mut map = self
            .single_flight
            .in_flight
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        map.remove(&self.key);
        drop(map);
        if let Some(tx) = self.tx.take() {
            let _ = tx.send(InFlightState::Ready(self.result.take()));
        }
    }
}

impl ParquetMetadataSingleFlight {
    fn acquire(&self, key: InFlightMetadataKey) -> InFlightAcquire<'_> {
        let mut map = self.in_flight.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(rx) = map.get(&key) {
            return InFlightAcquire::Waiter(rx.clone());
        }
        let (tx, rx) = watch::channel(InFlightState::Pending);
        map.insert(key.clone(), rx);
        InFlightAcquire::Leader(InFlightGuard {
            single_flight: self,
            key,
            tx: Some(tx),
            result: None,
        })
    }
}

/// Controls whether a [`ParquetFileReaderFactory`] upgrades [`PageIndexPolicy::Skip`] metadata
/// requests to [`PageIndexPolicy::Optional`] so page indexes are loaded once and shared through
/// [`FileMetadataCache`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum PageIndexCacheMode {
    /// Forward the [`PageIndexPolicy`] passed to `AsyncFileReader::get_metadata` unchanged.
    #[default]
    RespectRequest,
    /// Upgrade `PageIndexPolicy::Skip` to [`PageIndexPolicy::Optional`] only when the
    /// [`PartitionedFile`] carries an external row selection (`ParquetRowSelection` or
    /// `ParquetAccessPlan`).
    OnRowSelection,
    /// Upgrade `PageIndexPolicy::Skip` to [`PageIndexPolicy::Optional`] for every file open on
    /// this scan.
    Optional,
}

impl PageIndexCacheMode {
    pub fn for_scan(enable_page_index: bool, has_predicate: bool) -> Self {
        if !enable_page_index {
            Self::RespectRequest
        } else if has_predicate {
            Self::Optional
        } else {
            Self::OnRowSelection
        }
    }

    pub fn should_load_page_index(self, partitioned_file: &PartitionedFile) -> bool {
        match self {
            Self::RespectRequest => false,
            Self::OnRowSelection => {
                partitioned_file
                    .extensions
                    .get::<ParquetRowSelection>()
                    .is_some()
                    || partitioned_file
                        .extensions
                        .get::<ParquetAccessPlan>()
                        .is_some()
            }
            Self::Optional => true,
        }
    }
}

/// Wraps a [`ParquetFileReaderFactory`] and upgrades [`PageIndexPolicy::Skip`] metadata requests
/// to [`PageIndexPolicy::Optional`] according to [`PageIndexCacheMode`].
#[derive(Debug)]
pub struct PageIndexParquetReaderFactory {
    inner: Arc<dyn ParquetFileReaderFactory>,
    mode: PageIndexCacheMode,
}

impl PageIndexParquetReaderFactory {
    pub fn new(inner: Arc<dyn ParquetFileReaderFactory>, mode: PageIndexCacheMode) -> Self {
        Self { inner, mode }
    }
}

impl ParquetFileReaderFactory for PageIndexParquetReaderFactory {
    fn create_reader(
        &self,
        partition_index: usize,
        partitioned_file: PartitionedFile,
        metadata_size_hint: Option<usize>,
        metrics: &ExecutionPlanMetricsSet,
    ) -> Result<Box<dyn AsyncFileReader + Send>> {
        let load_page_index = self.mode.should_load_page_index(&partitioned_file);
        let inner = self.inner.create_reader(
            partition_index,
            partitioned_file,
            metadata_size_hint,
            metrics,
        )?;
        if !load_page_index {
            return Ok(inner);
        }
        Ok(Box::new(PageIndexParquetReader { inner }))
    }
}

struct PageIndexParquetReader {
    inner: Box<dyn AsyncFileReader + Send>,
}

impl AsyncFileReader for PageIndexParquetReader {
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
            match options {
                Some(opts) if opts.column_index_policy() == PageIndexPolicy::Skip => {
                    let upgraded = opts
                        .clone()
                        .with_page_index_policy(PageIndexPolicy::Optional);
                    self.inner.get_metadata(Some(&upgraded)).await
                }
                other => self.inner.get_metadata(other).await,
            }
        }
        .boxed()
    }
}

fn metadata_needs_page_index_load(metadata: &ParquetMetaData, policy: PageIndexPolicy) -> bool {
    if policy == PageIndexPolicy::Skip {
        return false;
    }
    let has_column = metadata
        .page_index()
        .is_some_and(|idx| idx.has_column_indexes());
    let has_offset = metadata
        .page_index()
        .is_some_and(|idx| idx.has_offset_indexes());
    if has_column && has_offset {
        return false;
    }
    if policy == PageIndexPolicy::Required {
        return true;
    }
    let needs_column = !has_column
        && metadata.row_groups().iter().any(|rg| {
            rg.columns()
                .iter()
                .any(|col| col.column_index_offset().is_some())
        });
    let needs_offset = !has_offset
        && metadata.row_groups().iter().any(|rg| {
            rg.columns()
                .iter()
                .any(|col| col.offset_index_offset().is_some())
        });
    needs_column || needs_offset
}

fn lookup_cached_parquet_metadata(
    metadata_cache: &FileMetadataCache,
    scoped_key: &Path,
    object_meta: &ObjectMeta,
) -> Option<Arc<ParquetMetaData>> {
    let cached = metadata_cache.get(scoped_key)?;
    if !cached.is_valid_for(object_meta) || !object_meta_matches_cached(&cached.meta, object_meta) {
        return None;
    }
    let cached_parquet = cached
        .file_metadata
        .as_any()
        .downcast_ref::<CachedParquetMetaData>()?;
    Some(Arc::clone(cached_parquet.parquet_metadata()))
}

async fn fetch_scoped_parquet_metadata_inner(
    scope: &FileMetadataScope,
    metadata_cache: &FileMetadataCache,
    store: &dyn ObjectStore,
    object_meta: &ObjectMeta,
    metadata_size_hint: Option<usize>,
    page_index_policy: Option<PageIndexPolicy>,
    decryption_properties: Option<Arc<FileDecryptionProperties>>,
    single_flight: Option<&ParquetMetadataSingleFlight>,
) -> Result<Arc<ParquetMetaData>> {
    loop {
        let cache_metadata = decryption_properties.is_none()
            && (scope.immutable_files
                || !should_bypass_unvalidated_remote_cache(&scope.object_store_url, object_meta));
        let (pre_version, pre_policy, raw_pre_cold) =
            scope.sample_read_snapshot(&object_meta.location);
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

        let mut cached_hit = pre_scoped_key
            .as_ref()
            .and_then(|key| lookup_cached_parquet_metadata(metadata_cache, key, object_meta));
        if let Some(cached_metadata) = cached_hit.as_ref()
            && !metadata_needs_page_index_load(cached_metadata, effective_policy)
        {
            return Ok(Arc::clone(cached_metadata));
        }

        let mut in_flight_guard = None;
        if let (Some(sf), Some(scoped_key)) = (single_flight, pre_scoped_key.as_ref()) {
            // A route key already includes its sequence and credential epoch.
            // Unrelated route changes must not create a second leader for it.
            let version = match pre_policy {
                RouteCachePolicy::Scoped(RouteCacheScope::Route { .. }) => 0,
                _ => pre_version,
            };
            let key = InFlightMetadataKey::new(scoped_key, object_meta, version);
            match sf.acquire(key) {
                InFlightAcquire::Leader(guard) => {
                    cached_hit =
                        lookup_cached_parquet_metadata(metadata_cache, scoped_key, object_meta);
                    if let Some(cached_metadata) = cached_hit.as_ref()
                        && !metadata_needs_page_index_load(cached_metadata, effective_policy)
                    {
                        let (post_version, post_policy, _) =
                            scope.sample_read_snapshot(&object_meta.location);
                        if can_cache_after_policy_check(
                            pre_version,
                            &pre_policy,
                            post_version,
                            &post_policy,
                        ) {
                            guard.finish(Arc::clone(cached_metadata));
                        }
                        return Ok(Arc::clone(cached_metadata));
                    }
                    in_flight_guard = Some(guard);
                }
                InFlightAcquire::Waiter(mut rx) => {
                    let _ = rx
                        .wait_for(|state| matches!(state, InFlightState::Ready(_)))
                        .await;
                    let shared = match &*rx.borrow() {
                        InFlightState::Ready(Some(metadata)) => Some(Arc::clone(metadata)),
                        _ => None,
                    };
                    // When the leader was planning, retry against its newly cached
                    // footer to upgrade it if this scan needs the page index.
                    if let Some(metadata) = shared
                        && !metadata_needs_page_index_load(&metadata, effective_policy)
                    {
                        let (post_version, post_policy, _) =
                            scope.sample_read_snapshot(&object_meta.location);
                        if can_cache_after_policy_check(
                            pre_version,
                            &pre_policy,
                            post_version,
                            &post_policy,
                        ) {
                            return Ok(metadata);
                        }
                    }
                    continue;
                }
            }
        }

        if let (Some(scoped_key), Some(cached_metadata)) = (pre_scoped_key.as_ref(), cached_hit) {
            // Partial cache hit: cached footer lacks page index while caller requested it.
            // Upgrade using public `ParquetMetaDataReader` + `ObjectStoreFetch` with the same
            // pre-/post-`.await` policy guard before writing back to the cache.
            let metadata =
                Arc::try_unwrap(cached_metadata).unwrap_or_else(|shared| (*shared).clone());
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
                if let Some(guard) = in_flight_guard {
                    guard.finish(Arc::clone(&upgraded));
                }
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
                if let Some(guard) = in_flight_guard {
                    guard.finish(Arc::clone(&metadata));
                }
            }
        }

        return Ok(metadata);
    }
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
    let single_flight = ctx.metadata_single_flight();
    fetch_scoped_parquet_metadata_inner(
        &scope,
        metadata_cache,
        store,
        object_meta,
        metadata_size_hint,
        page_index_policy,
        decryption_properties,
        single_flight.as_deref(),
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
    range_cache: Option<Arc<MokaFileRangeCache>>,
    single_flight: Arc<ParquetMetadataSingleFlight>,
    page_index_mode: PageIndexCacheMode,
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
        let range_cache = ctx.file_range_cache();
        let single_flight = ctx.metadata_single_flight().unwrap_or_default();
        Self {
            store,
            inner,
            scope,
            metadata_cache,
            range_cache,
            single_flight,
            page_index_mode: PageIndexCacheMode::RespectRequest,
        }
    }

    /// Marks the scanned files as protocol-immutable (e.g. Delta Lake or Iceberg data files),
    /// allowing remote metadata and byte-range caching when `ObjectMeta` omits `e_tag`/`version`.
    pub fn with_immutable_files(mut self, immutable_files: bool) -> Self {
        self.scope.immutable_files = immutable_files;
        self
    }

    /// Controls whether execution-time `PageIndexPolicy::Skip` requests upgrade to
    /// `PageIndexPolicy::Optional` so page indexes are loaded once and cached.
    pub fn with_page_index_mode(mut self, mode: PageIndexCacheMode) -> Self {
        self.page_index_mode = mode;
        self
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
        let load_page_index = self
            .page_index_mode
            .should_load_page_index(&partitioned_file);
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
            range_cache: self.range_cache.clone(),
            single_flight: Arc::clone(&self.single_flight),
            load_page_index,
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
    range_cache: Option<Arc<MokaFileRangeCache>>,
    single_flight: Arc<ParquetMetadataSingleFlight>,
    load_page_index: bool,
}

fn should_bypass_range_cache(
    url: &ObjectStoreUrl,
    object_meta: &ObjectMeta,
    immutable_files: bool,
) -> bool {
    is_local_or_memory_store(url) || (!immutable_files && !has_object_validator(object_meta))
}

impl AsyncFileReader for ScopedParquetFileReader {
    fn get_bytes(&mut self, range: Range<u64>) -> BoxFuture<'_, ParquetResult<Bytes>> {
        async move {
            let Some(cache) = self.range_cache.as_ref() else {
                return self.inner.get_bytes(range).await;
            };
            if should_bypass_range_cache(
                &self.scope.object_store_url,
                &self.object_meta,
                self.scope.immutable_files,
            ) {
                return self.inner.get_bytes(range).await;
            }
            let (pre_version, pre_policy, pre_cold) =
                self.scope.sample_read_snapshot(&self.object_meta.location);
            let pre_scoped_key = self
                .scope
                .scoped_key_for_policy(&pre_policy, &self.object_meta.location);
            if let Some(scoped_key) = pre_scoped_key.as_ref() {
                let key = FileRangeCacheKey::new(scoped_key, &self.object_meta, &range);
                if let Some(bytes) = cache.get(&key) {
                    return Ok(bytes);
                }
            }
            let bytes = self.inner.get_bytes(range.clone()).await?;
            if pre_scoped_key.is_some() || pre_cold.is_some() {
                let (post_version, post_policy, _) =
                    self.scope.sample_read_snapshot(&self.object_meta.location);
                if can_cache_after_read_fetch(
                    pre_version,
                    &pre_policy,
                    pre_cold,
                    post_version,
                    &post_policy,
                ) && let Some(scoped_key) = pre_scoped_key.or_else(|| {
                    self.scope
                        .scoped_key_for_policy(&post_policy, &self.object_meta.location)
                }) {
                    let key = FileRangeCacheKey::new(&scoped_key, &self.object_meta, &range);
                    cache.insert(key, bytes.clone());
                }
            }
            Ok(bytes)
        }
        .boxed()
    }

    fn get_byte_ranges(
        &mut self,
        ranges: Vec<Range<u64>>,
    ) -> BoxFuture<'_, ParquetResult<Vec<Bytes>>> {
        async move {
            let Some(cache) = self.range_cache.as_ref() else {
                return self.inner.get_byte_ranges(ranges).await;
            };
            if ranges.is_empty()
                || should_bypass_range_cache(
                    &self.scope.object_store_url,
                    &self.object_meta,
                    self.scope.immutable_files,
                )
            {
                return self.inner.get_byte_ranges(ranges).await;
            }
            let (pre_version, pre_policy, pre_cold) =
                self.scope.sample_read_snapshot(&self.object_meta.location);
            let pre_scoped_key = self
                .scope
                .scoped_key_for_policy(&pre_policy, &self.object_meta.location);
            if pre_scoped_key.is_none() && pre_cold.is_none() {
                return self.inner.get_byte_ranges(ranges).await;
            }

            let mut results: Vec<Option<Bytes>> = vec![None; ranges.len()];
            let mut missing_indices: Vec<usize> = Vec::new();
            let mut missing_ranges: Vec<Range<u64>> = Vec::new();

            if let Some(scoped_key) = pre_scoped_key.as_ref() {
                for (idx, range) in ranges.iter().enumerate() {
                    let key = FileRangeCacheKey::new(scoped_key, &self.object_meta, range);
                    if let Some(bytes) = cache.get(&key) {
                        results[idx] = Some(bytes);
                    } else {
                        missing_indices.push(idx);
                        missing_ranges.push(range.clone());
                    }
                }
            } else {
                for (idx, range) in ranges.iter().enumerate() {
                    missing_indices.push(idx);
                    missing_ranges.push(range.clone());
                }
            }

            if !missing_ranges.is_empty() {
                let had_cache_hits = missing_ranges.len() < ranges.len();
                let fetched = self.inner.get_byte_ranges(missing_ranges.clone()).await?;
                let (post_version, post_policy, _) =
                    self.scope.sample_read_snapshot(&self.object_meta.location);
                let policy_valid = can_cache_after_read_fetch(
                    pre_version,
                    &pre_policy,
                    pre_cold,
                    post_version,
                    &post_policy,
                );
                if !policy_valid && had_cache_hits {
                    // The read route changed while fetching missing ranges; discard hits from the
                    // previous route and refetch the entire batch consistently.
                    return self.inner.get_byte_ranges(ranges).await;
                }
                let cache_scoped_key = if policy_valid {
                    pre_scoped_key.or_else(|| {
                        self.scope
                            .scoped_key_for_policy(&post_policy, &self.object_meta.location)
                    })
                } else {
                    None
                };

                for ((idx, range), bytes) in
                    missing_indices.into_iter().zip(missing_ranges).zip(fetched)
                {
                    if let Some(scoped_key) = cache_scoped_key.as_ref() {
                        let key = FileRangeCacheKey::new(scoped_key, &self.object_meta, &range);
                        cache.insert(key, bytes.clone());
                    }
                    results[idx] = Some(bytes);
                }
            }

            results
                .into_iter()
                .map(|entry| {
                    entry.ok_or_else(|| {
                        ParquetError::General("Missing cached byte range entry".to_string())
                    })
                })
                .collect()
        }
        .boxed()
    }

    fn get_metadata<'a>(
        &'a mut self,
        options: Option<&'a ArrowReaderOptions>,
    ) -> BoxFuture<'a, ParquetResult<Arc<ParquetMetaData>>> {
        async move {
            // `ArrowReaderOptions::file_decryption_properties()` in `parquet` 60 is gated
            // behind the `encryption` feature, which is not enabled in this workspace.
            let file_decryption_properties = None;
            let page_index_policy = match options.map(|o| o.column_index_policy()) {
                Some(PageIndexPolicy::Skip) if self.load_page_index => {
                    Some(PageIndexPolicy::Optional)
                }
                other => other,
            };

            fetch_scoped_parquet_metadata_inner(
                &self.scope,
                self.metadata_cache.as_ref(),
                self.store.as_ref(),
                &self.object_meta,
                self.metadata_size_hint,
                page_index_policy,
                file_decryption_properties,
                Some(self.single_flight.as_ref()),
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
    single_flight: Option<Arc<ParquetMetadataSingleFlight>>,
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
            single_flight: ctx.metadata_single_flight(),
        }
    }

    /// Marks the scanned files as protocol-immutable (e.g. Delta Lake or Iceberg data files),
    /// allowing remote metadata caching when `ObjectMeta` omits `e_tag`/`version`.
    pub fn with_immutable_files(mut self, immutable_files: bool) -> Self {
        self.scope.immutable_files = immutable_files;
        self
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
                self.single_flight.as_deref(),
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
    use std::sync::atomic::{AtomicUsize, Ordering};

    use datafusion::arrow::array::{ArrayRef, Int64Array};
    use datafusion::arrow::datatypes::{DataType, Field, Schema};
    use datafusion::arrow::record_batch::RecordBatch;
    use datafusion::datasource::listing::ListingTableUrl;
    use datafusion::execution::cache::Cache;
    use datafusion::execution::cache::cache_manager::{
        CacheManager, CacheManagerConfig, CachedFileList, FileMetadata,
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

    fn task_context_with_cache(
        runtime_cache: Option<Arc<MokaFileListingCache>>,
        extension_cache: Option<Arc<MokaFileListingCache>>,
    ) -> Result<TaskContext> {
        use datafusion::execution::runtime_env::RuntimeEnvBuilder;

        let cache_config = match runtime_cache {
            Some(cache) => CacheManagerConfig::default()
                .with_list_files_cache(Some(cache as Arc<ListFilesCache>)),
            None => CacheManagerConfig::default().with_list_files_cache_limit(0),
        };
        let runtime_env = RuntimeEnvBuilder::new()
            .with_cache_manager(cache_config)
            .build_arc()?;
        let session_config = match extension_cache {
            Some(ext) => SessionConfig::new().with_extension(ext),
            None => SessionConfig::new(),
        };
        Ok(TaskContext::new(
            None,
            "s1".to_string(),
            session_config,
            std::collections::HashMap::new(),
            std::collections::HashMap::new(),
            std::collections::HashMap::new(),
            std::collections::HashMap::new(),
            runtime_env,
        ))
    }

    #[test]
    fn listing_cache_invalidation_selects_moka_only_when_matching_runtime_cache() -> Result<()> {
        let s3 = ObjectStoreUrl::parse("s3://bucket-a")?;
        let prefix = Path::from("warehouse/t");

        let ctx_none = task_context_with_cache(None, None)?;
        assert!(ListingCacheInvalidation::new(&ctx_none, s3.clone(), prefix.clone()).is_none());

        let runtime_cache = Arc::new(MokaFileListingCache::new(None, None));
        let ctx_matching = task_context_with_cache(
            Some(Arc::clone(&runtime_cache)),
            Some(Arc::clone(&runtime_cache)),
        )?;
        assert!(matches!(
            ListingCacheInvalidation::new(&ctx_matching, s3.clone(), prefix.clone())
                .map(|inv| inv.target),
            Some(ListingCacheTarget::Moka(_))
        ));

        let ctx_generic = task_context_with_cache(Some(Arc::clone(&runtime_cache)), None)?;
        assert!(matches!(
            ListingCacheInvalidation::new(&ctx_generic, s3.clone(), prefix.clone())
                .map(|inv| inv.target),
            Some(ListingCacheTarget::Generic(_))
        ));

        let other_cache = Arc::new(MokaFileListingCache::new(None, None));
        let ctx_mismatch =
            task_context_with_cache(Some(Arc::clone(&runtime_cache)), Some(other_cache))?;
        assert!(matches!(
            ListingCacheInvalidation::new(&ctx_mismatch, s3, prefix).map(|inv| inv.target),
            Some(ListingCacheTarget::Generic(_))
        ));
        Ok(())
    }

    #[test]
    fn prune_prefixes_collapses_descendants_duplicates_and_root() {
        let pruned = prune_prefixes(vec![
            Path::from("warehouse/db/t1/p=1"),
            Path::from("warehouse/db/t2"),
            Path::from("warehouse/db"),
            Path::from("warehouse/db"),
            Path::from("warehouse/db-other"),
            Path::from("warehouse/db_other/t3"),
        ]);
        assert_eq!(
            pruned,
            vec![
                Path::from("warehouse/db"),
                Path::from("warehouse/db-other"),
                Path::from("warehouse/db_other/t3"),
            ]
        );
        assert_eq!(
            prune_prefixes(vec![
                Path::from("warehouse/db"),
                Path::default(),
                Path::from("other"),
            ]),
            vec![Path::default()]
        );
    }

    #[test]
    fn for_locations_filters_invalid_urls_and_evicts_via_generic_fallback() -> Result<()> {
        let cache = Arc::new(MokaFileListingCache::new(None, None));
        let ctx = task_context_with_cache(Some(Arc::clone(&cache)), None)?;
        let s3_a = ObjectStoreUrl::parse("s3://bucket-a")?;
        let s3_b = ObjectStoreUrl::parse("s3://bucket-b")?;
        let put = |url: &ObjectStoreUrl, path: &str| {
            let key = TableScopedPath {
                table: Some(TableReference::bare(
                    base_cache_scope_for_session(url, "s1").as_ref(),
                )),
                path: Path::from(path),
            };
            cache.put(&key, CachedFileList::new(vec![]));
            key
        };
        let hit_a = put(&s3_a, "warehouse/db/t1/p=1");
        let sibling_a = put(&s3_a, "warehouse/db_other");
        let hit_b = put(&s3_b, "ext/t2");

        assert!(
            ListingCacheInvalidation::for_locations(&ctx, ["", "urn:foo", "s3://[bad/path"])
                .is_none()
        );
        drop(ListingCacheInvalidation::for_locations(
            &ctx,
            [
                "",
                "urn:foo",
                "s3://[bad/path",
                "s3://bucket-a/warehouse/db",
                "s3://bucket-b/ext/t2",
            ],
        ));
        assert!(!cache.contains_key(&hit_a));
        assert!(!cache.contains_key(&hit_b));
        assert!(cache.contains_key(&sibling_a));
        Ok(())
    }

    #[test]
    fn scheme_only_fill_scope_preserves_case_and_skips_non_memory_session_id() -> Result<()> {
        struct CountingScope {
            calls: AtomicUsize,
        }

        impl CacheScopeContext for CountingScope {
            fn cache_session_id(&self) -> Cow<'_, str> {
                self.calls.fetch_add(1, Ordering::Relaxed);
                Cow::Borrowed("counted-session")
            }

            fn vended_object_stores(&self) -> Option<Arc<VendedObjectStores>> {
                None
            }
        }

        let ctx = CountingScope {
            calls: AtomicUsize::new(0),
        };
        let path = Path::from("warehouse/table/part-0.parquet");
        for (raw, expected) in [
            ("s3://my-bucket", "s3://my-bucket/"),
            ("s3a://MY-Bucket", "s3://MY-Bucket/"),
            ("s3n://MY-BUCKET", "s3://MY-BUCKET/"),
            (
                "abfss://Cont@Acct.dfs.core.windows.net",
                "abfs://Cont@Acct.dfs.core.windows.net/",
            ),
            (
                "wasbs://Cont@Acct.blob.core.windows.net",
                "wasb://Cont@Acct.blob.core.windows.net/",
            ),
            ("gcs://Mixed-GCS-Bucket", "gs://Mixed-GCS-Bucket/"),
            ("file:///", "file:///"),
        ] {
            let url = ObjectStoreUrl::parse(raw)?;
            let base = base_cache_scope(&url, &ctx);
            assert_eq!(base.as_ref(), expected);
            if raw.starts_with("s3://") || raw == "file:///" {
                assert!(
                    matches!(base, Cow::Borrowed(_)),
                    "expected borrowed Cow for {raw}"
                );
            }
            assert_eq!(
                try_listing_table_ref_for_prefix(&url, &path, &ctx),
                Some(TableReference::bare(expected))
            );
            assert_eq!(
                try_uniform_listing_table_ref_for_subtree(&url, &path, &ctx),
                Some(TableReference::bare(expected))
            );
            let _ = try_scoped_path(&url, &ctx, &path);
            let _ = FileMetadataScope::new(&url, &ctx);
        }
        assert_eq!(
            ctx.calls.load(Ordering::Relaxed),
            0,
            "non-memory URLs must never invoke cache_session_id()"
        );

        let mem = ObjectStoreUrl::parse("memory://MixedCaseMem")?;
        let mem_base = base_cache_scope(&mem, &ctx);
        assert_eq!(
            mem_base.as_ref(),
            "memory://MixedCaseMem/ session counted-session"
        );
        assert_eq!(ctx.calls.load(Ordering::Relaxed), 1);

        // Also confirm `TaskContext` (whose `cache_session_id` owns a String) resolves canonical
        // non-memory scopes as borrowed slices.
        let task_ctx = task_context_with_cache(None, None)?;
        let canonical_s3 = ObjectStoreUrl::parse("s3://Mixed-Bucket")?;
        assert!(matches!(
            base_cache_scope(&canonical_s3, &task_ctx),
            Cow::Borrowed("s3://Mixed-Bucket/")
        ));
        Ok(())
    }

    #[test]
    fn uniform_subtree_listing_ref_matches_route_and_rejects_subtree_or_bypass() -> Result<()> {
        let bucket_url = Url::parse("s3://shared-bucket").unwrap();
        let object_store_url = ObjectStoreUrl::parse("s3://shared-bucket")?;
        let table_url = Url::parse("s3://shared-bucket/warehouse/table").unwrap();
        let table_prefix = Path::from("warehouse/table");
        let parent_prefix = Path::from("warehouse");
        let owner = test_owner();

        let ambient = TestScope::new("s1");
        assert_eq!(
            try_uniform_listing_table_ref_for_subtree(&object_store_url, &table_prefix, &ambient),
            Some(TableReference::bare("s3://shared-bucket/"))
        );

        let (vended, _reg) =
            vended_stores_with_route(&bucket_url, &table_url, &owner, "http://127.0.0.1:9001");
        let scoped = TestScope::with_vended("s1", Arc::clone(&vended));

        // Uniform vended `Route` returns the exact key written by `list_with_cache`, without any
        // double `"vended "` prefix.
        let uniform =
            try_uniform_listing_table_ref_for_subtree(&object_store_url, &table_prefix, &scoped)
                .unwrap();
        assert_eq!(
            Some(uniform.clone()),
            try_listing_table_ref_for_prefix(&object_store_url, &table_prefix, &scoped)
        );
        let TableReference::Bare { table: raw } = &uniform else {
            return Err(DataFusionError::Internal(
                "expected bare TableReference".to_string(),
            ));
        };
        assert!(raw.starts_with("s3://shared-bucket/ vended "));
        assert!(!raw.contains("vended vended"));

        // Parent `warehouse` has descendant route `warehouse/table` (`RouteCacheScope::Subtree`),
        // so `try_listing_table_ref_for_prefix` scopes it as `:sub:`, whereas
        // `try_uniform_listing_table_ref_for_subtree` rejects it (`None`).
        assert!(
            try_listing_table_ref_for_prefix(&object_store_url, &parent_prefix, &scoped).is_some()
        );
        assert_eq!(
            try_uniform_listing_table_ref_for_subtree(&object_store_url, &parent_prefix, &scoped),
            None
        );

        // Expired (`Bypass`) route returns `None`.
        let (expired_creds, expired_fetch) =
            s3_creds_and_fetch("k", "s", "http://127.0.0.1:9001", Some(1));
        vended.remove(&owner);
        vended
            .install_all(
                &owner,
                vec![ScopedRouteInstall::new(
                    StorageRouteTarget::from_url(&table_url).unwrap(),
                    expired_creds,
                    expired_fetch,
                )],
            )
            .unwrap();
        assert_eq!(
            try_uniform_listing_table_ref_for_subtree(&object_store_url, &table_prefix, &scoped),
            None
        );
        Ok(())
    }

    #[test]
    fn generic_fallback_invalidation_evicts_vended_aliases_and_mixed_case() -> Result<()> {
        let cache = Arc::new(MokaFileListingCache::new(None, None));
        let ctx = task_context_with_cache(Some(Arc::clone(&cache)), None)?;
        let put_raw = |raw_table: Option<&str>, path: &str| {
            let key = TableScopedPath {
                table: raw_table.map(TableReference::bare),
                path: Path::from(path),
            };
            cache.put(&key, CachedFileList::new(vec![]));
            key
        };

        // Verbatim mixed-case fill keys across ambient, Route, NotIssued (epoch 0), and Subtree.
        let s3_ambient = put_raw(Some("s3://MY-BUCKET/"), "warehouse/t1");
        let s3_route = put_raw(Some("s3://MY-BUCKET/ vended 1:2:3.1"), "warehouse/t1/p=1");
        let s3_not_issued = put_raw(Some("s3://my-bucket/ vended 1:2:4.0"), "warehouse/t1");
        let s3_subtree = put_raw(Some("s3://MY-BUCKET/ vended 1:2:sub::3.1,4.0"), "warehouse");
        let s3_sibling = put_raw(Some("s3://MY-BUCKET/ vended 1:2:3.1"), "warehouse/t2");
        let mem_upper = put_raw(Some("memory://StoreA/ session s1 vended 1:1:1.1"), "t1");
        let mem_lower = put_raw(Some("memory://storea/ session s1 vended 1:1:1.1"), "t1");
        let mem_other_sess = put_raw(Some("memory://StoreA/ session s2"), "t1");

        // Single-target generic fallback invalidation via `s3n://my-bucket/...`.
        drop(ListingCacheInvalidation::for_location(
            &ctx,
            "s3n://my-bucket/warehouse/t1",
        ));
        assert!(!cache.contains_key(&s3_ambient));
        assert!(!cache.contains_key(&s3_route));
        assert!(!cache.contains_key(&s3_not_issued));
        assert!(!cache.contains_key(&s3_subtree));
        assert!(cache.contains_key(&s3_sibling));

        // Multi-target generic fallback across cloud scheme aliases, cross-scheme/DFS-vs-Blob
        // Azure aliases, Fabric private-link non-collision, and case-sensitive memory.
        let abfs_dfs_hit = put_raw(
            Some("abfs://Cont@Acct.DFS.core.windows.net/ vended 2:1:5.1"),
            "dir/a",
        );
        let wasb_blob_hit = put_raw(Some("wasb://Cont@Acct.blob.core.windows.net/"), "dir/a");
        let azure_cont_hit = put_raw(Some("azure://Cont/"), "dir/b");
        let https_blob_hit = put_raw(
            Some("https://acct.blob.fabric.microsoft.com/"),
            "cont/dir/d",
        );
        let fabric_plink_blob = put_raw(
            Some("https://workspace.z28.blob.fabric.microsoft.com/"),
            "cont/dir/e",
        );
        let gs_hit = put_raw(Some("gs://GCS-Bucket/ vended 3:1:1.1"), "dir/c");

        drop(ListingCacheInvalidation::for_locations(
            &ctx,
            [
                "wasbs://cont@acct.blob.core.windows.net/dir/a",
                "abfss://cont/dir/b",
                "gcs://gcs-bucket/dir/c",
                "https://acct.dfs.fabric.microsoft.com/cont/dir/d",
                "https://workspace.z28.dfs.fabric.microsoft.com/cont/dir/e",
                "memory://StoreA/t1",
            ],
        ));
        assert!(!cache.contains_key(&abfs_dfs_hit));
        assert!(!cache.contains_key(&wasb_blob_hit));
        assert!(!cache.contains_key(&azure_cont_hit));
        assert!(!cache.contains_key(&https_blob_hit));
        assert!(cache.contains_key(&fabric_plink_blob));
        assert!(!cache.contains_key(&gs_hit));
        assert!(!cache.contains_key(&mem_upper));
        assert!(cache.contains_key(&mem_lower));
        assert!(cache.contains_key(&mem_other_sess));
        Ok(())
    }

    #[test]
    fn invalidation_scope_key_aligns_azure_aliases_and_preserves_borrowed_fast_paths() {
        for borrowed in [
            "memory://StoreA/ session s1",
            "s3://my-bucket/",
            "gs://my-gcs/",
            "file:///",
            "az://container/",
            "az://cont@acct.blob.core.windows.net/",
            "https://acct.blob.core.windows.net/",
            "https://workspace.z28.dfs.fabric.microsoft.com/",
        ] {
            assert!(
                matches!(invalidation_scope_key(borrowed), Cow::Borrowed(s) if s == borrowed),
                "expected Cow::Borrowed for {borrowed}"
            );
        }

        // Container-only Azure aliases (without userinfo@) normalize to `az://<container>/`.
        for scheme in ["az", "azure", "adl", "abfs", "abfss", "wasb", "wasbs"] {
            assert_eq!(
                invalidation_scope_key(&format!("{scheme}://Container/")).as_ref(),
                "az://container/"
            );
        }
        // `azure://` and `adl://` with non-empty `userinfo@` do not collapse to `az://`.
        assert_eq!(
            invalidation_scope_key("azure://user@acct.dfs.core.windows.net/").as_ref(),
            "azure://user@acct.dfs.core.windows.net/"
        );
        assert_eq!(
            invalidation_scope_key("adl://user@acct.dfs.core.windows.net/").as_ref(),
            "adl://user@acct.dfs.core.windows.net/"
        );

        // Public Azure & Fabric DFS vs Blob hostnames normalize identically across schemes/cases.
        for service in ["core.windows.net", "fabric.microsoft.com"] {
            let expected_az = format!("az://cont@acct.blob.{service}/");
            for raw in [
                format!("az://Cont@Acct.DFS.{service}/"),
                format!("abfs://Cont@Acct.DFS.{service}/"),
                format!("abfss://cont@acct.dfs.{service}/"),
                format!("wasb://Cont@Acct.blob.{service}/"),
                format!("wasbs://cont@acct.dfs.{service}/"),
            ] {
                assert_eq!(invalidation_scope_key(&raw).as_ref(), expected_az);
            }
            assert_eq!(
                invalidation_scope_key(&format!("https://Acct.DFS.{service}/")).as_ref(),
                format!("https://acct.blob.{service}/")
            );
        }

        // Fabric private links preserve `.dfs.` vs `.blob.` distinctness.
        assert_ne!(
            invalidation_scope_key("https://workspace.z28.dfs.fabric.microsoft.com/"),
            invalidation_scope_key("https://workspace.z28.blob.fabric.microsoft.com/")
        );
        assert_ne!(
            invalidation_scope_key("abfs://cont@workspace.z28.dfs.fabric.microsoft.com/"),
            invalidation_scope_key("az://cont@workspace.z28.blob.fabric.microsoft.com/")
        );
    }

    #[test]
    fn scoped_file_range_cache_hits_misses_metadata_and_route_rotation() -> Result<()> {
        futures::executor::block_on(async {
            use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

            use datafusion::execution::cache::cache_manager::{CacheManager, CacheManagerConfig};
            use datafusion::execution::object_store::DefaultObjectStoreRegistry;
            use object_store::memory::InMemory;
            use object_store::{
                GetOptions, GetResult, ListResult, ObjectStoreExt, PutOptions, PutPayload,
                PutResult,
            };

            #[derive(Debug)]
            struct CountingRangeStore {
                inner: Arc<InMemory>,
                get_calls: Arc<AtomicUsize>,
            }

            impl std::fmt::Display for CountingRangeStore {
                fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                    f.write_str("CountingRangeStore")
                }
            }

            #[async_trait::async_trait]
            impl ObjectStore for CountingRangeStore {
                async fn put_opts(
                    &self,
                    location: &Path,
                    payload: PutPayload,
                    opts: PutOptions,
                ) -> object_store::Result<PutResult> {
                    self.inner.put_opts(location, payload, opts).await
                }

                async fn put_multipart_opts(
                    &self,
                    location: &Path,
                    opts: object_store::PutMultipartOptions,
                ) -> object_store::Result<Box<dyn object_store::MultipartUpload>> {
                    self.inner.put_multipart_opts(location, opts).await
                }

                async fn get_opts(
                    &self,
                    location: &Path,
                    options: GetOptions,
                ) -> object_store::Result<GetResult> {
                    self.get_calls.fetch_add(1, Ordering::SeqCst);
                    self.inner.get_opts(location, options).await
                }

                fn delete_stream(
                    &self,
                    locations: futures::stream::BoxStream<'static, object_store::Result<Path>>,
                ) -> futures::stream::BoxStream<'static, object_store::Result<Path>>
                {
                    self.inner.delete_stream(locations)
                }

                fn list(
                    &self,
                    prefix: Option<&Path>,
                ) -> futures::stream::BoxStream<'static, object_store::Result<ObjectMeta>>
                {
                    self.inner.list(prefix)
                }

                async fn list_with_delimiter(
                    &self,
                    prefix: Option<&Path>,
                ) -> object_store::Result<ListResult> {
                    self.inner.list_with_delimiter(prefix).await
                }

                async fn copy_opts(
                    &self,
                    from: &Path,
                    to: &Path,
                    options: object_store::CopyOptions,
                ) -> object_store::Result<()> {
                    self.inner.copy_opts(from, to, options).await
                }
            }

            struct RotatingStore {
                inner: Arc<dyn ObjectStore>,
                rotate: Arc<dyn Fn() + Send + Sync>,
            }

            impl std::fmt::Debug for RotatingStore {
                fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                    f.debug_struct("RotatingStore").finish()
                }
            }

            impl std::fmt::Display for RotatingStore {
                fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                    f.write_str("RotatingStore")
                }
            }

            #[async_trait::async_trait]
            impl ObjectStore for RotatingStore {
                async fn put_opts(
                    &self,
                    location: &Path,
                    payload: PutPayload,
                    opts: PutOptions,
                ) -> object_store::Result<PutResult> {
                    self.inner.put_opts(location, payload, opts).await
                }

                async fn put_multipart_opts(
                    &self,
                    location: &Path,
                    opts: object_store::PutMultipartOptions,
                ) -> object_store::Result<Box<dyn object_store::MultipartUpload>> {
                    self.inner.put_multipart_opts(location, opts).await
                }

                async fn get_opts(
                    &self,
                    location: &Path,
                    options: GetOptions,
                ) -> object_store::Result<GetResult> {
                    let res = self.inner.get_opts(location, options).await;
                    (self.rotate)();
                    res
                }

                fn delete_stream(
                    &self,
                    locations: futures::stream::BoxStream<'static, object_store::Result<Path>>,
                ) -> futures::stream::BoxStream<'static, object_store::Result<Path>>
                {
                    self.inner.delete_stream(locations)
                }

                fn list(
                    &self,
                    prefix: Option<&Path>,
                ) -> futures::stream::BoxStream<'static, object_store::Result<ObjectMeta>>
                {
                    self.inner.list(prefix)
                }

                async fn list_with_delimiter(
                    &self,
                    prefix: Option<&Path>,
                ) -> object_store::Result<ListResult> {
                    self.inner.list_with_delimiter(prefix).await
                }

                async fn copy_opts(
                    &self,
                    from: &Path,
                    to: &Path,
                    options: object_store::CopyOptions,
                ) -> object_store::Result<()> {
                    self.inner.copy_opts(from, to, options).await
                }
            }

            struct RangeScope {
                session_id: String,
                vended: Option<Arc<VendedObjectStores>>,
                range_cache: Arc<MokaFileRangeCache>,
            }

            impl CacheScopeContext for RangeScope {
                fn cache_session_id(&self) -> Cow<'_, str> {
                    Cow::Borrowed(&self.session_id)
                }

                fn vended_object_stores(&self) -> Option<Arc<VendedObjectStores>> {
                    self.vended.clone()
                }

                fn file_range_cache(&self) -> Option<Arc<MokaFileRangeCache>> {
                    Some(Arc::clone(&self.range_cache))
                }
            }

            let inner = Arc::new(InMemory::new());
            let file_path = Path::from("warehouse/t1/part-0.parquet");
            inner
                .put(&file_path, Bytes::from_static(b"0123456789abcdef").into())
                .await?;
            let meta = inner.head(&file_path).await?;
            let get_calls = Arc::new(AtomicUsize::new(0));
            let store: Arc<dyn ObjectStore> = Arc::new(CountingRangeStore {
                inner: Arc::clone(&inner),
                get_calls: Arc::clone(&get_calls),
            });

            let url = ObjectStoreUrl::parse("s3://range-test-bucket/")?;
            let range_cache = Arc::new(MokaFileRangeCache::new(
                Some(1800),
                Some(1024 * 1024),
                Some(1024 * 1024),
            ));
            let metadata_cache =
                CacheManager::try_new(&CacheManagerConfig::default())?.get_file_metadata_cache();
            let scope = RangeScope {
                session_id: "sess-1".to_string(),
                vended: None,
                range_cache: Arc::clone(&range_cache),
            };
            let factory = ScopedParquetFileReaderFactory::new(
                Arc::clone(&store),
                &url,
                &scope,
                Arc::clone(&metadata_cache),
            );
            let metrics = ExecutionPlanMetricsSet::new();

            // 1. Repeated single-range get_bytes hits cache.
            let mut reader =
                factory.create_reader(0, PartitionedFile::from(meta.clone()), None, &metrics)?;
            assert_eq!(reader.get_bytes(0..4).await?, Bytes::from_static(b"0123"));
            assert_eq!(get_calls.load(Ordering::SeqCst), 1);
            assert_eq!(reader.get_bytes(0..4).await?, Bytes::from_static(b"0123"));
            assert_eq!(get_calls.load(Ordering::SeqCst), 1);

            // 2. Mixed hit/miss batch preserves order and fetches only missing ranges.
            let batch = reader
                .get_byte_ranges(vec![0..4, 8..12, 0..4, 4..8])
                .await?;
            assert_eq!(
                batch,
                vec![
                    Bytes::from_static(b"0123"),
                    Bytes::from_static(b"89ab"),
                    Bytes::from_static(b"0123"),
                    Bytes::from_static(b"4567"),
                ]
            );
            let calls_after_mixed = get_calls.load(Ordering::SeqCst);
            assert!(calls_after_mixed >= 2);
            let batch2 = reader
                .get_byte_ranges(vec![0..4, 8..12, 0..4, 4..8])
                .await?;
            assert_eq!(batch2, batch);
            assert_eq!(get_calls.load(Ordering::SeqCst), calls_after_mixed);

            // 3. Changed object metadata (e_tag or version) prevents reuse.
            let mut changed_meta = meta.clone();
            changed_meta.e_tag = Some("new-etag".to_string());
            let mut changed_reader =
                factory.create_reader(0, PartitionedFile::from(changed_meta), None, &metrics)?;
            assert_eq!(
                changed_reader.get_bytes(0..4).await?,
                Bytes::from_static(b"0123")
            );
            assert_eq!(get_calls.load(Ordering::SeqCst), calls_after_mixed + 1);

            let mut versioned_meta = meta.clone();
            versioned_meta.e_tag = None;
            versioned_meta.version = Some("v1".to_string());
            let mut versioned_reader_v1 = factory.create_reader(
                0,
                PartitionedFile::from(versioned_meta.clone()),
                None,
                &metrics,
            )?;
            assert_eq!(
                versioned_reader_v1.get_bytes(0..4).await?,
                Bytes::from_static(b"0123")
            );
            let calls_after_v1 = get_calls.load(Ordering::SeqCst);
            assert_eq!(
                versioned_reader_v1.get_bytes(0..4).await?,
                Bytes::from_static(b"0123")
            );
            assert_eq!(get_calls.load(Ordering::SeqCst), calls_after_v1);
            versioned_meta.version = Some("v2".to_string());
            let mut versioned_reader_v2 =
                factory.create_reader(0, PartitionedFile::from(versioned_meta), None, &metrics)?;
            assert_eq!(
                versioned_reader_v2.get_bytes(0..4).await?,
                Bytes::from_static(b"0123")
            );
            assert_eq!(get_calls.load(Ordering::SeqCst), calls_after_v1 + 1);

            // 3b. Missing both e_tag and version (e.g. after cluster FileScanConfig proto
            // serialization) bypasses the range cache so stale bytes are never served.
            let mut unvalidated_meta = meta.clone();
            unvalidated_meta.e_tag = None;
            unvalidated_meta.version = None;
            let calls_before_unvalidated = get_calls.load(Ordering::SeqCst);
            let mut unvalidated_reader = factory.create_reader(
                0,
                PartitionedFile::from(unvalidated_meta.clone()),
                None,
                &metrics,
            )?;
            assert_eq!(
                unvalidated_reader.get_bytes(0..4).await?,
                Bytes::from_static(b"0123")
            );
            assert_eq!(
                unvalidated_reader.get_bytes(0..4).await?,
                Bytes::from_static(b"0123")
            );
            assert_eq!(
                get_calls.load(Ordering::SeqCst),
                calls_before_unvalidated + 2
            );
            let batch_unvalidated = unvalidated_reader.get_byte_ranges(vec![0..4, 4..8]).await?;
            assert_eq!(
                batch_unvalidated,
                vec![Bytes::from_static(b"0123"), Bytes::from_static(b"4567")]
            );
            let calls_after_unvalidated_batch = get_calls.load(Ordering::SeqCst);
            assert!(calls_after_unvalidated_batch > calls_before_unvalidated + 2);
            let batch_unvalidated_2 = unvalidated_reader.get_byte_ranges(vec![0..4, 4..8]).await?;
            assert_eq!(batch_unvalidated_2, batch_unvalidated);
            assert!(get_calls.load(Ordering::SeqCst) > calls_after_unvalidated_batch);

            // 4. Route rotation during a miss discards earlier hits and refetches the full batch.
            let registry = Arc::new(DefaultObjectStoreRegistry::new());
            registry.register_store(url.as_ref(), Arc::new(InMemory::new()));
            let store_v1 = Arc::new(InMemory::new());
            store_v1
                .put(&file_path, Bytes::from_static(b"AAAA_BBBB_CCCC_D").into())
                .await?;
            let store_v2 = Arc::new(InMemory::new());
            store_v2
                .put(&file_path, Bytes::from_static(b"1111_2222_3333_4").into())
                .await?;
            let vended_meta = store_v1.head(&file_path).await?;
            let route_stores = Arc::new(std::sync::Mutex::new(vec![
                Arc::clone(&store_v1),
                Arc::clone(&store_v2),
            ]));
            let factory_fn: VendedStoreFactory = Arc::new(move |_| {
                let mut guard = route_stores.lock().unwrap_or_else(|e| e.into_inner());
                let next = if guard.len() > 1 {
                    guard.remove(0)
                } else {
                    Arc::clone(&guard[0])
                };
                Ok(next as Arc<dyn ObjectStore>)
            });
            let vended = Arc::new(VendedObjectStores::with_factory(
                VendedRegistryTarget::Generic(Arc::clone(&registry) as Arc<dyn ObjectStoreRegistry>),
                factory_fn,
            ));
            let owner = test_owner();
            let route_url = Url::parse("s3://range-test-bucket/warehouse/t1/")
                .map_err(|e| DataFusionError::External(Box::new(e)))?;
            let (cred_v1, fetch_v1) = s3_creds_and_fetch("k1", "s1", "http://ep1.test", None);
            vended.install_all(
                &owner,
                vec![ScopedRouteInstall::new(
                    StorageRouteTarget::from_url(&route_url)?,
                    cred_v1,
                    fetch_v1,
                )],
            )?;

            let routing_store = registry.get_store(url.as_ref())?;
            let vended_scope = RangeScope {
                session_id: "sess-vended".to_string(),
                vended: Some(Arc::clone(&vended)),
                range_cache: Arc::clone(&range_cache),
            };
            let vended_factory = ScopedParquetFileReaderFactory::new(
                Arc::clone(&routing_store),
                &url,
                &vended_scope,
                Arc::clone(&metadata_cache),
            );
            let mut vended_reader = vended_factory.create_reader(
                0,
                PartitionedFile::from(vended_meta.clone()),
                None,
                &metrics,
            )?;
            assert_eq!(
                vended_reader.get_bytes(0..4).await?,
                Bytes::from_static(b"AAAA")
            );

            let vended_for_hook = Arc::clone(&vended);
            let owner_for_hook = owner.clone();
            let route_url_for_hook = route_url.clone();
            let rotated = Arc::new(AtomicBool::new(false));
            let rotating_store: Arc<dyn ObjectStore> = Arc::new(RotatingStore {
                inner: Arc::clone(&routing_store),
                rotate: Arc::new(move || {
                    if !rotated.swap(true, Ordering::SeqCst) {
                        let (cred_v2, fetch_v2) =
                            s3_creds_and_fetch("k2", "s2", "http://ep2.test", None);
                        if let Ok(target) = StorageRouteTarget::from_url(&route_url_for_hook) {
                            let _ = vended_for_hook.install_all(
                                &owner_for_hook,
                                vec![ScopedRouteInstall::new(target, cred_v2, fetch_v2)],
                            );
                        }
                    }
                }),
            });
            let rotating_factory = ScopedParquetFileReaderFactory::new(
                rotating_store,
                &url,
                &vended_scope,
                Arc::clone(&metadata_cache),
            );
            let mut rotating_reader = rotating_factory.create_reader(
                0,
                PartitionedFile::from(vended_meta),
                None,
                &metrics,
            )?;
            let rotated_batch = rotating_reader.get_byte_ranges(vec![0..4, 5..9]).await?;
            assert_eq!(
                rotated_batch,
                vec![Bytes::from_static(b"1111"), Bytes::from_static(b"2222")]
            );
            Ok(())
        })
    }

    #[test]
    fn file_range_cache_bypasses_local_memory_and_unvalidated_objects() -> Result<()> {
        let with_etag = ObjectMeta {
            location: Path::from("warehouse/t/part-0.parquet"),
            last_modified: chrono::Utc::now(),
            size: 16,
            e_tag: Some("etag-1".to_string()),
            version: None,
        };
        let with_version = ObjectMeta {
            e_tag: None,
            version: Some("v1".to_string()),
            ..with_etag.clone()
        };
        let unvalidated = ObjectMeta {
            e_tag: None,
            version: None,
            ..with_etag.clone()
        };
        let empty_validators = ObjectMeta {
            e_tag: Some(String::new()),
            version: Some(String::new()),
            ..with_etag.clone()
        };

        let s3 = ObjectStoreUrl::parse("s3://bucket/")?;
        assert!(should_bypass_range_cache(
            &ObjectStoreUrl::parse("file:///")?,
            &with_etag,
            false
        ));
        assert!(should_bypass_range_cache(
            &ObjectStoreUrl::parse("memory:///")?,
            &with_etag,
            false
        ));
        assert!(!should_bypass_range_cache(&s3, &with_etag, false));
        assert!(!should_bypass_range_cache(&s3, &with_version, false));
        assert!(should_bypass_range_cache(&s3, &unvalidated, false));
        assert!(should_bypass_range_cache(&s3, &empty_validators, false));
        assert!(!should_bypass_range_cache(&s3, &unvalidated, true));
        assert!(should_bypass_range_cache(
            &ObjectStoreUrl::parse("file:///")?,
            &unvalidated,
            true
        ));

        assert!(!should_bypass_unvalidated_remote_cache(
            &ObjectStoreUrl::parse("file:///")?,
            &unvalidated
        ));
        assert!(!should_bypass_unvalidated_remote_cache(
            &ObjectStoreUrl::parse("memory:///")?,
            &unvalidated
        ));
        assert!(!should_bypass_unvalidated_remote_cache(&s3, &with_etag));
        assert!(!should_bypass_unvalidated_remote_cache(&s3, &with_version));
        assert!(should_bypass_unvalidated_remote_cache(&s3, &unvalidated));
        assert!(should_bypass_unvalidated_remote_cache(
            &s3,
            &empty_validators
        ));
        Ok(())
    }

    #[test]
    fn scoped_file_metadata_validates_etag_version_and_bypasses_unvalidated_remote() -> Result<()> {
        let parquet_for_col = |name: &str| -> Bytes {
            let schema = Arc::new(Schema::new(vec![Field::new(name, DataType::Int64, false)]));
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
        };

        let bytes_a = parquet_for_col("a");
        let bytes_b = parquet_for_col("b");
        assert_eq!(bytes_a.len(), bytes_b.len());

        let shared =
            CacheManager::try_new(&CacheManagerConfig::default())?.get_file_metadata_cache();
        let scope = TestScope::new("s");
        let s3_url = ObjectStoreUrl::parse("s3://bucket/")?;
        let path = Path::from("warehouse/t/part-0.parquet");
        let fixed_mtime = chrono::DateTime::parse_from_rfc3339("2026-01-01T00:00:00Z")
            .unwrap()
            .into();
        let store = InMemory::new();

        futures::executor::block_on(async {
            store
                .put(&path, PutPayload::from(bytes_a.clone()))
                .await
                .unwrap();
            let meta_e1 = ObjectMeta {
                location: path.clone(),
                last_modified: fixed_mtime,
                size: bytes_a.len() as u64,
                e_tag: Some("etag-1".to_string()),
                version: None,
            };

            let md1 = fetch_scoped_parquet_metadata(
                &store,
                &s3_url,
                &scope,
                shared.as_ref(),
                &meta_e1,
                None,
                None,
                None,
            )
            .await
            .unwrap();
            assert_eq!(md1.file_metadata().schema_descr().column(0).name(), "a");

            // Same-second, same-size overwrite with a new e_tag must miss and refresh.
            store
                .put(&path, PutPayload::from(bytes_b.clone()))
                .await
                .unwrap();
            let meta_e2 = ObjectMeta {
                e_tag: Some("etag-2".to_string()),
                ..meta_e1.clone()
            };
            let md2 = fetch_scoped_parquet_metadata(
                &store,
                &s3_url,
                &scope,
                shared.as_ref(),
                &meta_e2,
                None,
                None,
                None,
            )
            .await
            .unwrap();
            assert_eq!(md2.file_metadata().schema_descr().column(0).name(), "b");

            // Same-second, same-size overwrite with a new version must miss and refresh.
            store
                .put(&path, PutPayload::from(bytes_a.clone()))
                .await
                .unwrap();
            let meta_v1 = ObjectMeta {
                e_tag: None,
                version: Some("v1".to_string()),
                ..meta_e1.clone()
            };
            let md_v1 = fetch_scoped_parquet_metadata(
                &store,
                &s3_url,
                &scope,
                shared.as_ref(),
                &meta_v1,
                None,
                None,
                None,
            )
            .await
            .unwrap();
            assert_eq!(md_v1.file_metadata().schema_descr().column(0).name(), "a");

            store
                .put(&path, PutPayload::from(bytes_b.clone()))
                .await
                .unwrap();
            let meta_v2 = ObjectMeta {
                e_tag: None,
                version: Some("v2".to_string()),
                ..meta_e1.clone()
            };
            let md_v2 = fetch_scoped_parquet_metadata(
                &store,
                &s3_url,
                &scope,
                shared.as_ref(),
                &meta_v2,
                None,
                None,
                None,
            )
            .await
            .unwrap();
            assert_eq!(md_v2.file_metadata().schema_descr().column(0).name(), "b");

            // Unvalidated remote ObjectMeta (missing both e_tag and version) must bypass the
            // cache so same-second, same-size overwrites never serve stale metadata.
            shared.clear();
            let meta_unvalidated = ObjectMeta {
                e_tag: None,
                version: None,
                ..meta_e1.clone()
            };
            store
                .put(&path, PutPayload::from(bytes_a.clone()))
                .await
                .unwrap();
            let md_u1 = fetch_scoped_parquet_metadata(
                &store,
                &s3_url,
                &scope,
                shared.as_ref(),
                &meta_unvalidated,
                None,
                None,
                None,
            )
            .await
            .unwrap();
            assert_eq!(md_u1.file_metadata().schema_descr().column(0).name(), "a");
            assert_eq!(shared.len(), 0);

            store.put(&path, PutPayload::from(bytes_b)).await.unwrap();
            let md_u2 = fetch_scoped_parquet_metadata(
                &store,
                &s3_url,
                &scope,
                shared.as_ref(),
                &meta_unvalidated,
                None,
                None,
                None,
            )
            .await
            .unwrap();
            assert_eq!(md_u2.file_metadata().schema_descr().column(0).name(), "b");
            assert_eq!(shared.len(), 0);

            // Protocol-immutable remote files (e.g. Delta/Iceberg data files) opt into
            // remote footer caching even when ObjectMeta omits e_tag and version.
            let immutable_fetcher =
                ScopedParquetMetadataFetcher::new(&s3_url, &scope, Arc::clone(&shared))
                    .with_immutable_files(true);
            let store_arc: Arc<dyn ObjectStore> = Arc::new(store);
            let md_imm = immutable_fetcher
                .fetch_metadata(&store_arc, &meta_unvalidated, None, None)
                .await
                .unwrap();
            assert_eq!(md_imm.file_metadata().schema_descr().column(0).name(), "b");
            assert_eq!(shared.len(), 1);
        });
        Ok(())
    }

    #[test]
    fn scoped_parquet_reader_page_index_modes_single_flight_and_non_indexed() -> Result<()> {
        use datafusion::parquet::arrow::arrow_reader::RowSelection;
        use datafusion::parquet::file::properties::{EnabledStatistics, WriterProperties};
        use object_store::{GetOptions, GetResult, ListResult, PutOptions, PutResult};
        use tokio::sync::Notify;

        use crate::file_metadata_cache::MokaFileMetadataCache;

        fn parquet_bytes(with_column_index: bool, with_offset_index: bool) -> Bytes {
            let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
            let batch = RecordBatch::try_new(
                Arc::clone(&schema),
                vec![Arc::new(Int64Array::from_iter_values(0..200_i64)) as ArrayRef],
            )
            .unwrap();
            let stats = if with_column_index {
                EnabledStatistics::Page
            } else {
                EnabledStatistics::None
            };
            let props = WriterProperties::builder()
                .set_statistics_enabled(stats)
                .set_offset_index_disabled(!with_offset_index)
                .set_data_page_row_count_limit(20)
                .set_write_batch_size(20)
                .build();
            let mut buf = Vec::new();
            let mut writer = ArrowWriter::try_new(&mut buf, schema, Some(props)).unwrap();
            writer.write(&batch).unwrap();
            writer.close().unwrap();
            Bytes::from(buf)
        }

        struct GatedCountingStore {
            inner: InMemory,
            gets: Arc<AtomicUsize>,
            release: Arc<Notify>,
            gate_on_count: Option<usize>,
        }

        impl std::fmt::Debug for GatedCountingStore {
            fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.debug_struct("GatedCountingStore").finish()
            }
        }

        impl std::fmt::Display for GatedCountingStore {
            fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str("GatedCountingStore")
            }
        }

        #[async_trait::async_trait]
        impl ObjectStore for GatedCountingStore {
            async fn put_opts(
                &self,
                location: &Path,
                payload: PutPayload,
                opts: PutOptions,
            ) -> object_store::Result<PutResult> {
                self.inner.put_opts(location, payload, opts).await
            }

            async fn put_multipart_opts(
                &self,
                location: &Path,
                opts: object_store::PutMultipartOptions,
            ) -> object_store::Result<Box<dyn object_store::MultipartUpload>> {
                self.inner.put_multipart_opts(location, opts).await
            }

            async fn get_opts(
                &self,
                location: &Path,
                options: GetOptions,
            ) -> object_store::Result<GetResult> {
                let n = self.gets.fetch_add(1, Ordering::SeqCst) + 1;
                if self.gate_on_count == Some(n) {
                    self.release.notified().await;
                }
                self.inner.get_opts(location, options).await
            }

            fn delete_stream(
                &self,
                locations: futures::stream::BoxStream<'static, object_store::Result<Path>>,
            ) -> futures::stream::BoxStream<'static, object_store::Result<Path>> {
                self.inner.delete_stream(locations)
            }

            fn list(
                &self,
                prefix: Option<&Path>,
            ) -> futures::stream::BoxStream<'static, object_store::Result<ObjectMeta>> {
                self.inner.list(prefix)
            }

            async fn list_with_delimiter(
                &self,
                prefix: Option<&Path>,
            ) -> object_store::Result<ListResult> {
                self.inner.list_with_delimiter(prefix).await
            }

            async fn copy_opts(
                &self,
                from: &Path,
                to: &Path,
                options: object_store::CopyOptions,
            ) -> object_store::Result<()> {
                self.inner.copy_opts(from, to, options).await
            }
        }

        let rt = tokio::runtime::Runtime::new().unwrap();
        rt.block_on(async {
            let url = ObjectStoreUrl::parse("file:///").unwrap();
            let scope = TestScope::new("sess-page-index");
            let metrics = ExecutionPlanMetricsSet::new();
            let skip_opts = ArrowReaderOptions::new().with_page_index_policy(PageIndexPolicy::Skip);

            // 1. Concurrent single-flight upgrade from footer-only cache via PageIndexParquetReaderFactory.
            let gets = Arc::new(AtomicUsize::new(0));
            let release = Arc::new(Notify::new());
            let indexed_bytes = parquet_bytes(true, true);
            let path = Path::from("table/indexed.parquet");
            let inner = InMemory::new();
            inner
                .put(&path, PutPayload::from(indexed_bytes))
                .await
                .unwrap();
            let meta = inner.head(&path).await.unwrap();
            let cache: Arc<FileMetadataCache> =
                Arc::new(MokaFileMetadataCache::new(None, Some(16 * 1024 * 1024)));

            // Seed cache with footer-only metadata (as planning does).
            let seed_store: Arc<dyn ObjectStore> = Arc::new(GatedCountingStore {
                inner: inner.clone(),
                gets: Arc::clone(&gets),
                release: Arc::clone(&release),
                gate_on_count: None,
            });
            let footer_only = fetch_scoped_parquet_metadata(
                seed_store.as_ref(),
                &url,
                &scope,
                cache.as_ref(),
                &meta,
                None,
                Some(PageIndexPolicy::Skip),
                None,
            )
            .await
            .unwrap();
            assert!(footer_only.page_index().is_none());

            // Unpredicated OnRowSelection without row selection keeps cache footer-only.
            let gets_before_unpred = gets.load(Ordering::SeqCst);
            let base_factory = Arc::new(
                ScopedParquetFileReaderFactory::new(
                    Arc::clone(&seed_store),
                    &url,
                    &scope,
                    Arc::clone(&cache),
                )
                .with_page_index_mode(PageIndexCacheMode::OnRowSelection),
            );
            let mut reader = base_factory
                .create_reader(0, PartitionedFile::from(meta.clone()), None, &metrics)
                .unwrap();
            let md = reader.get_metadata(Some(&skip_opts)).await.unwrap();
            assert!(md.page_index().is_none());
            assert_eq!(gets.load(Ordering::SeqCst), gets_before_unpred);

            // Now gate the first page-index upgrade read and launch 4 concurrent predicated opens.
            let upgrade_gets = Arc::new(AtomicUsize::new(0));
            let gated_store: Arc<dyn ObjectStore> = Arc::new(GatedCountingStore {
                inner: inner.clone(),
                gets: Arc::clone(&upgrade_gets),
                release: Arc::clone(&release),
                gate_on_count: Some(1),
            });
            let scoped = Arc::new(ScopedParquetFileReaderFactory::new(
                gated_store,
                &url,
                &scope,
                Arc::clone(&cache),
            ));
            let wrapped = Arc::new(PageIndexParquetReaderFactory::new(
                scoped,
                PageIndexCacheMode::Optional,
            ));

            // Poll each open up to the gate or the shared result before releasing the leader.
            let check_concurrent_opens =
                async |factory: &dyn ParquetFileReaderFactory,
                       release: &Notify,
                       gets: &AtomicUsize| {
                    let mut opens = Vec::new();
                    for partition in 0..4 {
                        let mut reader = factory
                            .create_reader(
                                partition,
                                PartitionedFile::from(meta.clone()),
                                None,
                                &metrics,
                            )
                            .unwrap();
                        let options = &skip_opts;
                        let mut open =
                            async move { reader.get_metadata(Some(options)).await.unwrap() }
                                .boxed();
                        assert!(futures::poll!(&mut open).is_pending());
                        opens.push(open);
                    }
                    assert_eq!(gets.load(Ordering::SeqCst), 1);
                    release.notify_one();
                    let results = futures::future::join_all(opens).await;
                    assert!(results[0].page_index().is_some_and(|idx| idx.is_complete()));
                    for other in &results[1..] {
                        assert!(Arc::ptr_eq(&results[0], other));
                    }
                };
            check_concurrent_opens(wrapped.as_ref(), &release, &upgrade_gets).await;
            assert_eq!(upgrade_gets.load(Ordering::SeqCst), 1);
            let cached_entries = cache.list_entries();
            assert_eq!(cached_entries.len(), 1);
            assert_eq!(
                cached_entries
                    .values()
                    .next()
                    .unwrap()
                    .value
                    .file_metadata
                    .extra_info()
                    .get("page_index")
                    .map(String::as_str),
                Some("true")
            );

            // 2. OnRowSelection upgrades when PartitionedFile carries ParquetRowSelection.
            let row_sel_cache: Arc<FileMetadataCache> =
                Arc::new(MokaFileMetadataCache::new(None, Some(16 * 1024 * 1024)));
            let row_sel_factory = ScopedParquetFileReaderFactory::new(
                Arc::clone(&seed_store),
                &url,
                &scope,
                Arc::clone(&row_sel_cache),
            )
            .with_page_index_mode(PageIndexCacheMode::OnRowSelection);
            let mut pf_with_sel = PartitionedFile::from(meta.clone());
            pf_with_sel
                .extensions
                .insert(ParquetRowSelection::new(RowSelection::from(vec![])));
            let mut sel_reader = row_sel_factory
                .create_reader(0, pf_with_sel, None, &metrics)
                .unwrap();
            let sel_md = sel_reader.get_metadata(Some(&skip_opts)).await.unwrap();
            assert!(sel_md.page_index().is_some_and(|idx| idx.is_complete()));

            // 3a. Truly non-indexed file (neither column nor offset index on disk) performs
            // zero I/O and zero cloning on Optional upgrade.
            let no_pi_path = Path::from("no_page_index.parquet");
            inner
                .put(&no_pi_path, PutPayload::from(parquet_bytes(false, false)))
                .await
                .unwrap();
            let no_pi_meta = inner.head(&no_pi_path).await.unwrap();
            let no_pi_footer = fetch_scoped_parquet_metadata(
                seed_store.as_ref(),
                &url,
                &scope,
                cache.as_ref(),
                &no_pi_meta,
                None,
                Some(PageIndexPolicy::Skip),
                None,
            )
            .await
            .unwrap();
            let gets_after_no_pi_footer = gets.load(Ordering::SeqCst);
            let no_pi_factory = ScopedParquetFileReaderFactory::new(
                Arc::clone(&seed_store),
                &url,
                &scope,
                Arc::clone(&cache),
            )
            .with_page_index_mode(PageIndexCacheMode::Optional);
            let mut no_pi_reader = no_pi_factory
                .create_reader(0, PartitionedFile::from(no_pi_meta), None, &metrics)
                .unwrap();
            let no_pi_md = no_pi_reader.get_metadata(Some(&skip_opts)).await.unwrap();
            assert_eq!(gets.load(Ordering::SeqCst), gets_after_no_pi_footer);
            assert!(Arc::ptr_eq(&no_pi_footer, &no_pi_md));

            // 3b. Offset-index-only file loads the offset index once and reuses it with zero I/O.
            let offset_only_path = Path::from("offset_only.parquet");
            inner
                .put(
                    &offset_only_path,
                    PutPayload::from(parquet_bytes(false, true)),
                )
                .await
                .unwrap();
            let offset_only_meta = inner.head(&offset_only_path).await.unwrap();
            let _ = fetch_scoped_parquet_metadata(
                seed_store.as_ref(),
                &url,
                &scope,
                cache.as_ref(),
                &offset_only_meta,
                None,
                Some(PageIndexPolicy::Skip),
                None,
            )
            .await
            .unwrap();
            let mut offset_reader1 = no_pi_factory
                .create_reader(
                    0,
                    PartitionedFile::from(offset_only_meta.clone()),
                    None,
                    &metrics,
                )
                .unwrap();
            let offset_md1 = offset_reader1.get_metadata(Some(&skip_opts)).await.unwrap();
            assert!(
                offset_md1
                    .page_index()
                    .is_some_and(|idx| idx.has_offset_indexes() && !idx.has_column_indexes())
            );
            let gets_after_offset_upgrade = gets.load(Ordering::SeqCst);
            let mut offset_reader2 = no_pi_factory
                .create_reader(0, PartitionedFile::from(offset_only_meta), None, &metrics)
                .unwrap();
            let offset_md2 = offset_reader2.get_metadata(Some(&skip_opts)).await.unwrap();
            assert_eq!(gets.load(Ordering::SeqCst), gets_after_offset_upgrade);
            assert!(Arc::ptr_eq(&offset_md1, &offset_md2));

            // A planning request finishing after an execution request must not replace
            // a cached index with a footer-only entry for the same file.
            let bucket = Url::parse("s3://bucket").unwrap();
            let route_url = ObjectStoreUrl::parse(bucket.as_str()).unwrap();
            let (stores, _) = vended_stores_with_route(
                &bucket,
                &bucket.join("table").unwrap(),
                &test_owner(),
                "http://127.0.0.1:9001",
            );
            let routed = TestScope::with_vended("sess", Arc::clone(&stores));
            let race_cache: Arc<FileMetadataCache> =
                Arc::new(MokaFileMetadataCache::new(None, Some(16 * 1024 * 1024)));
            let race_release = Arc::new(Notify::new());
            let race_factory = ScopedParquetFileReaderFactory::new(
                Arc::new(GatedCountingStore {
                    inner: inner.clone(),
                    gets: Arc::new(AtomicUsize::new(0)),
                    release: Arc::clone(&race_release),
                    gate_on_count: Some(1),
                }),
                &route_url,
                &routed,
                Arc::clone(&race_cache),
            );
            let optional_opts =
                ArrowReaderOptions::new().with_page_index_policy(PageIndexPolicy::Optional);
            let mut planning = race_factory
                .create_reader(0, PartitionedFile::from(meta.clone()), None, &metrics)
                .unwrap();
            let mut execution = race_factory
                .create_reader(1, PartitionedFile::from(meta.clone()), None, &metrics)
                .unwrap();
            let mut footer = planning.get_metadata(Some(&skip_opts));
            assert!(futures::poll!(&mut footer).is_pending());
            // Installing an unrelated route bumps the session version, but both
            // reads still publish to the same route-scoped entry.
            let version = stores.policy_version();
            stores
                .install_not_issued(
                    &TableOwnerKey::new("cat", ["db"], "other", false),
                    StorageRouteTarget::from_url(&bucket.join("other").unwrap()).unwrap(),
                    StorageAccess::Read,
                    "ambient".into(),
                    None,
                )
                .unwrap();
            assert!(stores.policy_version() > version);
            let mut indexed = execution.get_metadata(Some(&optional_opts));
            assert!(futures::poll!(&mut indexed).is_pending());
            race_release.notify_one();
            footer.await.unwrap();
            let indexed = indexed.await.unwrap();
            assert!(indexed.page_index().is_some_and(|idx| idx.is_complete()));
            let warm = planning.get_metadata(Some(&skip_opts)).await.unwrap();
            assert!(Arc::ptr_eq(&indexed, &warm));

            // A cold route can resolve only after fetching the footer, outside
            // single-flight. Publishing it late must preserve the indexed entry.
            let key = try_scoped_path(&route_url, &routed, &path).unwrap();
            let late_footer = |meta| {
                CachedFileMetadataEntry::new(
                    meta,
                    Arc::new(CachedParquetMetaData::new(Arc::clone(&footer_only))),
                )
            };
            race_cache.put(&key, late_footer(meta.clone()));
            let warm = planning.get_metadata(Some(&skip_opts)).await.unwrap();
            assert!(Arc::ptr_eq(&indexed, &warm));

            let mut replaced = meta.clone();
            replaced.e_tag = Some("new".into());
            race_cache.put(&key, late_footer(replaced.clone()));
            assert_eq!(race_cache.get(&key).unwrap().meta, replaced);

            // 4. Zero-capacity cache (CacheType::None) still coalesces concurrent opens
            // and retains zero entries after completion.
            let zero_cache: Arc<FileMetadataCache> =
                Arc::new(MokaFileMetadataCache::new(None, Some(0)));
            let zero_gets = Arc::new(AtomicUsize::new(0));
            let zero_release = Arc::new(Notify::new());
            let zero_store: Arc<dyn ObjectStore> = Arc::new(GatedCountingStore {
                inner,
                gets: Arc::clone(&zero_gets),
                release: Arc::clone(&zero_release),
                gate_on_count: Some(1),
            });
            let zero_factory = Arc::new(
                ScopedParquetFileReaderFactory::new(
                    zero_store,
                    &url,
                    &scope,
                    Arc::clone(&zero_cache),
                )
                .with_page_index_mode(PageIndexCacheMode::Optional),
            );
            check_concurrent_opens(zero_factory.as_ref(), &zero_release, &zero_gets).await;
            assert_eq!(zero_cache.len(), 0);
        });
        Ok(())
    }
}
