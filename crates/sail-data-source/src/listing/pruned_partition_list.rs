// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use datafusion::arrow::datatypes::{DataType, Field, Metadata};
use datafusion::catalog::Session;
use datafusion::datasource::listing::helpers::{
    evaluate_partition_prefix, filter_partitioned_file, parse_partitions_for_path,
};
use datafusion::execution::cache::TableScopedPath;
use datafusion::execution::cache::cache_manager::CachedFileList;
use datafusion::execution::object_store::ObjectStoreUrl;
use datafusion_common::{
    DFSchema, DataFusionError, Result, ScalarValue, TableReference, assert_or_internal_err,
};
use datafusion_datasource::{FileExtensions, ListingTableUrl, PartitionedFile};
use datafusion_expr::Expr;
use futures::stream::BoxStream;
use futures::{StreamExt, TryStreamExt};
use log::debug;
use object_store::path::Path;
use object_store::{ObjectMeta, ObjectStore, ObjectStoreExt};
use sail_cache::scope::{
    try_listing_table_ref_for_prefix, try_listing_table_ref_for_prefix_with_version,
};

// SPDX-SnippetBegin
// SPDX-License-Identifier: Apache-2.0
// SPDX-SnippetComment: Credit: https://github.com/apache/datafusion/blob/56.0.0/datafusion/catalog-listing/src/helpers.rs#L338-L463
/// Returns `Ok(None)` when the file is not inside a valid partition path
/// (e.g. a stale file in the table root directory), as there is no value to
/// assign for non-partitioned files.
///
/// A partition directory named `null_partition_name` is read as NULL; see
/// [`ExecutionOptions::listing_table_hive_default_partition_name`].
///
/// [`ExecutionOptions::listing_table_hive_default_partition_name`]: datafusion_common::config::ExecutionOptions::listing_table_hive_default_partition_name
fn try_into_partitioned_file(
    object_meta: ObjectMeta,
    partition_cols: &[(String, DataType)],
    table_path: &ListingTableUrl,
    null_partition_name: &str,
) -> Result<Option<PartitionedFile>> {
    let cols = partition_cols.iter().map(|(name, _)| name.as_str());
    let parsed = parse_partitions_for_path(table_path, &object_meta.location, cols);

    let Some(parsed) = parsed else {
        // parse_partitions_for_path already logs a debug message
        return Ok(None);
    };

    let partition_values = parsed
        .into_iter()
        .zip(partition_cols)
        .map(|(parsed, (_, datatype))| {
            if !null_partition_name.is_empty() && parsed == null_partition_name {
                return ScalarValue::try_new_null(datatype);
            }
            ScalarValue::try_from_string(parsed.into_owned(), datatype)
        })
        .collect::<Result<Vec<_>>>()?;

    let mut pf: PartitionedFile = object_meta.into();
    pf.partition_values = partition_values;
    pf.table_reference.clone_from(table_path.get_table_ref());

    Ok(Some(pf))
}

/// Discover the partitions on the given path and prune out files
/// that belong to irrelevant partitions using `filters` expressions.
/// `filters` should only contain expressions that can be evaluated
/// using only the partition columns.
pub(super) async fn pruned_partition_list<'a>(
    ctx: &'a dyn Session,
    store: &'a dyn ObjectStore,
    table_path: &'a ListingTableUrl,
    filters: &'a [Expr],
    file_extension: &'a str,
    partition_cols: &'a [(String, DataType)],
) -> Result<BoxStream<'a, Result<PartitionedFile>>> {
    let prefix = if !partition_cols.is_empty() {
        evaluate_partition_prefix(partition_cols, filters)
    } else {
        None
    };

    let objects = list_prefixed_files(table_path, ctx, store, prefix, file_extension)
        .await?
        .try_filter(|object_meta| futures::future::ready(object_meta.size > 0));

    if partition_cols.is_empty() {
        assert_or_internal_err!(
            filters.is_empty(),
            "Got partition filters for unpartitioned table {}",
            table_path
        );

        // if no partition col => list all the files
        Ok(objects
            .try_filter_map(|object_meta| {
                futures::future::ready(object_meta_to_partitioned_file(
                    object_meta,
                    table_path.get_table_ref().as_ref(),
                ))
            })
            .boxed())
    } else {
        let df_schema = DFSchema::from_unqualified_fields(
            partition_cols
                .iter()
                .map(|(n, d)| Field::new(n, d.clone(), true))
                .collect(),
            Metadata::new(),
        )?;

        let null_partition_name = ctx
            .config_options()
            .execution
            .listing_table_hive_default_partition_name
            .as_str();

        Ok(objects
            .try_filter_map(move |object_meta| {
                futures::future::ready(try_into_partitioned_file(
                    object_meta,
                    partition_cols,
                    table_path,
                    null_partition_name,
                ))
            })
            .try_filter_map(move |pf| {
                futures::future::ready(filter_partitioned_file(pf, filters, &df_schema))
            })
            .boxed())
    }
}

fn object_meta_to_partitioned_file(
    object_meta: ObjectMeta,
    table_ref: Option<&TableReference>,
) -> Result<Option<PartitionedFile>> {
    Ok(Some(PartitionedFile {
        object_meta,
        arrow_schema: None,
        partition_values: vec![],
        range: None,
        statistics: None,
        ordering: None,
        extensions: FileExtensions::new(),
        metadata_size_hint: None,
        table_reference: table_ref.cloned(),
    }))
}
// SPDX-SnippetEnd

// SPDX-SnippetBegin
// SPDX-License-Identifier: Apache-2.0
// SPDX-SnippetComment: Credit: https://github.com/apache/datafusion/blob/56.0.0/datafusion/datasource/src/url.rs#L232-L291
/// List all files identified by this [`ListingTableUrl`] for the provided `file_extension`,
/// optionally filtering by a path prefix
async fn list_prefixed_files<'a>(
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
        match store.head(&full_prefix).await {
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
                        cache.put(&table_scoped_list_path, cached);
                    }
                }
                result
            };
            Ok(futures::stream::iter(Arc::unwrap_or_clone(vec).into_iter().map(Ok)).boxed())
        }
    }
}
// SPDX-SnippetEnd
