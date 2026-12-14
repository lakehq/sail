// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use datafusion::catalog::Session;
use datafusion::execution::cache::TableScopedPath;
use datafusion::execution::cache::cache_manager::CachedFileList;
use datafusion::execution::object_store::ObjectStoreUrl;
use datafusion_common::{DataFusionError, Result};
use datafusion_datasource::ListingTableUrl;
use futures::stream::BoxStream;
use futures::{StreamExt, TryStreamExt};
use log::debug;
use object_store::path::Path;
use object_store::{ObjectMeta, ObjectStore, ObjectStoreExt};
use sail_cache::file_listing_cache::MokaFileListingCache;
use sail_cache::scope::{
    try_listing_table_ref_for_prefix, try_listing_table_ref_for_prefix_with_version,
};

// SPDX-SnippetBegin
// SPDX-License-Identifier: Apache-2.0
// SPDX-SnippetComment: Credit: https://github.com/apache/datafusion/blob/56.0.0/datafusion/datasource/src/url.rs#L232-L291
/// List all files identified by this [`ListingTableUrl`] for the provided `file_extension`,
/// optionally filtering by a path prefix
pub(super) async fn list_prefixed_files<'a>(
    table_path: &'a ListingTableUrl,
    ctx: &'a dyn Session,
    store: &'a dyn ObjectStore,
    prefix: Option<Path>,
    file_extension: &'a str,
) -> Result<BoxStream<'a, Result<ObjectMeta>>> {
    let exec_options = &ctx.config_options().execution;
    let ignore_subdirectory = exec_options.listing_table_ignore_subdirectory;

    // Build full_prefix for non-cached path and head() calls
    let full_prefix = if let Some(ref p) = prefix {
        let mut parts = table_path.prefix().parts().collect::<Vec<_>>();
        parts.extend(p.parts());
        Path::from_iter(parts)
    } else {
        table_path.prefix().clone()
    };

    let list: BoxStream<'a, Result<ObjectMeta>> = if table_path.is_collection() {
        list_with_cache(
            ctx,
            store,
            &table_path.object_store(),
            table_path.prefix(),
            prefix.as_ref(),
        )
        .await?
    } else {
        match head_with_cache(ctx, store, &table_path.object_store(), &full_prefix).await {
            Ok(meta) => futures::stream::once(async { Ok(meta) })
                .map_err(|e| DataFusionError::ObjectStore(Box::new(e)))
                .boxed(),
            // If the head command fails, it is likely that object doesn't exist.
            // Retry as though it were a prefix (aka a collection)
            Err(object_store::Error::NotFound { .. }) => {
                list_with_cache(
                    ctx,
                    store,
                    &table_path.object_store(),
                    table_path.prefix(),
                    prefix.as_ref(),
                )
                .await?
            }
            Err(e) => return Err(e.into()),
        }
    };

    Ok(list
        .try_filter(move |meta| {
            let path = &meta.location;
            let extension_match = path.as_ref().ends_with(file_extension);
            let glob_match = table_path.contains(path, ignore_subdirectory);
            futures::future::ready(extension_match && glob_match)
        })
        .boxed())
}
// SPDX-SnippetEnd

// SPDX-SnippetBegin
// SPDX-License-Identifier: Apache-2.0
// SPDX-SnippetComment: Credit: https://github.com/apache/datafusion/blob/56.0.0/datafusion/datasource/src/url.rs#L349-L417
/// Lists files with cache support, using prefix-aware lookups.
///
/// # Arguments
/// * `ctx` - The session context
/// * `store` - The object store to list from
/// * `object_store_url` - The object store URL used to scope cache keys
/// * `table_base_path` - The table's base path (the stable cache key)
/// * `prefix` - Optional prefix relative to table base for filtering results
///
/// # Cache Behavior:
/// A full table listing can satisfy a prefix-filtered request by filtering the
/// cached files. On cache miss, only the requested path is listed and cached.
pub(super) async fn list_with_cache<'b>(
    ctx: &'b dyn Session,
    store: &'b dyn ObjectStore,
    object_store_url: &ObjectStoreUrl,
    table_base_path: &Path,
    prefix: Option<&Path>,
) -> Result<BoxStream<'b, Result<ObjectMeta>>> {
    // Build the full listing path (table_base + prefix)
    let full_prefix = match prefix {
        Some(p) => {
            let mut parts: Vec<_> = table_base_path.parts().collect();
            parts.extend(p.parts());
            Path::from_iter(parts)
        }
        None => table_base_path.clone(),
    };

    match ctx.runtime_env().cache_manager.get_list_files_cache() {
        None => Ok(store
            .list(Some(&full_prefix))
            .map(|res| res.map_err(|e| DataFusionError::ObjectStore(Box::new(e))))
            .boxed()),
        Some(cache) => {
            let filter_prefix = prefix.is_some().then(|| full_prefix.clone());

            let (pre_policy_version, pre_is_route_scoped, list_table_ref) =
                try_listing_table_ref_for_prefix_with_version(object_store_url, &full_prefix, ctx);

            let cached_base = if let Some(ref list_ref) = list_table_ref
                && (full_prefix == *table_base_path
                    || try_listing_table_ref_for_prefix(object_store_url, table_base_path, ctx)
                        .as_ref()
                        == Some(list_ref))
            {
                let table_scoped_base_path = TableScopedPath {
                    table: Some(list_ref.clone()),
                    path: table_base_path.clone(),
                };
                cache.get(&table_scoped_base_path)
            } else {
                None
            };

            let vec = if let Some(cached) = cached_base {
                debug!("Hit list files cache");
                cached.files_matching_prefix(&filter_prefix)
            } else if full_prefix != *table_base_path
                && let Some(ref list_ref) = list_table_ref
                && let Some(cached) = {
                    let table_scoped_list_path = TableScopedPath {
                        table: Some(list_ref.clone()),
                        path: full_prefix.clone(),
                    };
                    cache.get(&table_scoped_list_path)
                }
            {
                debug!("Hit list files cache for requested path");
                cached.files_matching_prefix(&None)
            } else {
                let moka_fill = list_table_ref
                    .as_ref()
                    .and_then(|_| ctx.config().get_extension::<MokaFileListingCache>())
                    .filter(|moka| std::ptr::addr_eq(Arc::as_ptr(moka), Arc::as_ptr(&cache)))
                    .map(|moka| {
                        let generation = moka.generation();
                        (moka, generation)
                    });
                let mut vec = store
                    .list(Some(&full_prefix))
                    .try_collect::<Vec<ObjectMeta>>()
                    .await?;
                vec.shrink_to_fit(); // Right-size before caching
                let cached: CachedFileList = vec.into();
                let result = cached.files_matching_prefix(&None);
                if let Some(table_ref) = list_table_ref {
                    let (post_policy_version, _, post_table_ref) =
                        try_listing_table_ref_for_prefix_with_version(
                            object_store_url,
                            &full_prefix,
                            ctx,
                        );
                    if (pre_policy_version | post_policy_version) & 1 == 0
                        && post_table_ref.as_ref() == Some(&table_ref)
                        && (pre_is_route_scoped || post_policy_version == pre_policy_version)
                    {
                        let table_scoped_list_path = TableScopedPath {
                            table: Some(table_ref),
                            path: full_prefix,
                        };
                        if let Some((moka, generation)) = moka_fill {
                            moka.put_if_generation(generation, &table_scoped_list_path, cached);
                        } else {
                            cache.put(&table_scoped_list_path, cached);
                        }
                    }
                }
                result
            };
            Ok(futures::stream::iter(Arc::unwrap_or_clone(vec).into_iter().map(Ok)).boxed())
        }
    }
}
// SPDX-SnippetEnd

/// Fetches a single object's metadata via `HEAD`, reusing the session's file listing cache
/// when the path is cache-eligible under the active storage credential policy.
pub(crate) async fn head_with_cache(
    ctx: &dyn Session,
    store: &dyn ObjectStore,
    object_store_url: &ObjectStoreUrl,
    path: &Path,
) -> object_store::Result<ObjectMeta> {
    let Some(cache) = ctx.runtime_env().cache_manager.get_list_files_cache() else {
        return store.head(path).await;
    };
    let (pre_policy_version, pre_is_route_scoped, list_table_ref) =
        try_listing_table_ref_for_prefix_with_version(object_store_url, path, ctx);
    if let Some(ref table_ref) = list_table_ref {
        let key = TableScopedPath {
            table: Some(table_ref.clone()),
            path: path.clone(),
        };
        if let Some(cached) = cache.get(&key)
            && cached.files.len() == 1
            && cached.files[0].location == *path
        {
            debug!("Hit list files cache for single file");
            return Ok(cached.files[0].clone());
        }
    }
    let moka_fill = list_table_ref
        .as_ref()
        .and_then(|_| ctx.config().get_extension::<MokaFileListingCache>())
        .filter(|moka| std::ptr::addr_eq(Arc::as_ptr(moka), Arc::as_ptr(&cache)))
        .map(|moka| {
            let generation = moka.generation();
            (moka, generation)
        });
    let meta = store.head(path).await?;
    if let Some(table_ref) = list_table_ref {
        let (post_policy_version, _, post_table_ref) =
            try_listing_table_ref_for_prefix_with_version(object_store_url, path, ctx);
        if (pre_policy_version | post_policy_version) & 1 == 0
            && post_table_ref.as_ref() == Some(&table_ref)
            && (pre_is_route_scoped || post_policy_version == pre_policy_version)
        {
            let key = TableScopedPath {
                table: Some(table_ref),
                path: path.clone(),
            };
            let cached: CachedFileList = vec![meta.clone()].into();
            if let Some((moka, generation)) = moka_fill {
                moka.put_if_generation(generation, &key, cached);
            } else {
                cache.put(&key, cached);
            }
        }
    }
    Ok(meta)
}
