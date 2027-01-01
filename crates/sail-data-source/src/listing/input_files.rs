// SPDX-License-Identifier: Apache-2.0

use std::collections::HashSet;
use std::sync::Arc;

use datafusion::common::tree_node::{TreeNode, TreeNodeRecursion};
use datafusion::datasource::physical_plan::FileScanConfig;
use datafusion::datasource::source::DataSourceExec;
use datafusion::logical_expr::LogicalPlan;
use datafusion::logical_expr::expr_rewriter::unnormalize_cols;
use datafusion::physical_plan::ExecutionPlan;
use datafusion::prelude::SessionContext;
use datafusion_common::{Result, internal_datafusion_err};
use futures::{StreamExt, TryStreamExt, stream};
use url::Url;

use crate::listing::registered::RegisteredTableSource;
use crate::listing::table::ListingTableSource;
use crate::listing::utils::{is_direct_input, list_all_files, list_partition_files};

/// Deduplicated, percent-encoded URIs of the files composing `plan` (Spark's `DataFrame.inputFiles`).
pub async fn input_files(ctx: &SessionContext, plan: LogicalPlan) -> Result<Vec<String>> {
    // Optimize first, like Spark, so eliminated scans (e.g. `WHERE false`) contribute no files.
    let state = ctx.state();
    let plan = state.optimize(&plan)?;

    // Collect the listing table sources referenced anywhere in the plan.
    let mut scans = Vec::new();
    plan.apply(|node| {
        if let LogicalPlan::TableScan(scan) = node {
            scans.push((scan.source.clone(), unnormalize_cols(scan.filters.clone())));
        }
        Ok(TreeNodeRecursion::Continue)
    })?;

    input_files_from_sources(ctx, scans).await
}

/// Deduplicated, percent-encoded URIs of listing files referenced by `(TableSource, filters)` pairs.
pub async fn input_files_from_sources(
    ctx: &SessionContext,
    scans: Vec<(
        Arc<dyn datafusion::logical_expr::TableSource>,
        Vec<datafusion::logical_expr::Expr>,
    )>,
) -> Result<Vec<String>> {
    let state = ctx.state();
    let mut files: Vec<String> = vec![];
    // List each path with the same options once, even when a scan is repeated.
    let mut listed = HashSet::new();

    let meta_fetch_concurrency: usize = state
        .config_options()
        .execution
        .meta_fetch_concurrency
        .into();
    let mut tasks = Vec::new();

    for (source, filters) in scans {
        let filters = unnormalize_cols(filters);
        let source = if let Some(registered) = source.downcast_ref::<RegisteredTableSource>() {
            let Some(resolved) = registered.resolve(&state, &filters).await? else {
                continue;
            };
            resolved
        } else {
            source
        };
        let Some(source) = source.downcast_ref::<ListingTableSource>() else {
            continue;
        };
        let config = source.config();
        let path_glob_filter = config.path_glob_filter.clone();
        let direct_only = config.direct_files_only();
        let partition_directories_only = config.partition_directories_only;
        for (root, values) in &config.table_paths {
            let table_path = &root.url;
            if !root.has_alternatives()
                && !listed.insert((
                    table_path.as_str().to_string(),
                    path_glob_filter
                        .as_ref()
                        .map(|filter| filter.as_str().to_string()),
                    direct_only,
                    partition_directories_only,
                    values.is_some(),
                ))
            {
                continue;
            }
            let store = ctx.runtime_env().object_store(table_path)?;
            let base = Url::parse(table_path.object_store().as_str())
                .map_err(|e| internal_datafusion_err!("invalid object store URL: {e}"))?;
            tasks.push((
                root.clone(),
                values.is_some(),
                store,
                base,
                path_glob_filter.clone(),
                direct_only,
                partition_directories_only,
            ));
        }
    }

    let listed_groups = list_input_tasks(tasks, state, meta_fetch_concurrency).await?;
    for group in listed_groups {
        files.extend(group);
    }

    // Deduplicate, matching Spark's semantics.
    files.sort();
    files.dedup();

    Ok(files)
}

/// Deduplicated, percent-encoded URIs of the listing files referenced by a built `ExecutionPlan`.
pub fn input_files_from_physical_plan(plan: &Arc<dyn ExecutionPlan>) -> Result<Vec<String>> {
    let mut files = Vec::new();
    let mut stack = vec![Arc::clone(plan)];
    while let Some(node) = stack.pop() {
        if let Some(ds) = node.downcast_ref::<DataSourceExec>()
            && let Some(config) = ds.data_source().downcast_ref::<FileScanConfig>()
        {
            let base = Url::parse(config.object_store_url.as_str())
                .map_err(|e| internal_datafusion_err!("invalid object store URL: {e}"))?;
            for group in &config.file_groups {
                for file in group.files() {
                    let mut uri = base.clone();
                    uri.path_segments_mut()
                        .map_err(|()| {
                            internal_datafusion_err!("object store URL cannot be a base")
                        })?
                        .clear()
                        .extend(
                            file.object_meta
                                .location
                                .parts()
                                .map(|part| part.as_ref().to_string()),
                        );
                    files.push(uri.to_string());
                }
            }
        }
        for child in node.children() {
            stack.push(Arc::clone(child));
        }
    }
    files.sort();
    files.dedup();
    Ok(files)
}

#[expect(clippy::type_complexity)]
async fn list_input_tasks(
    tasks: Vec<(
        crate::url::ListingReadPath,
        bool,
        std::sync::Arc<dyn object_store::ObjectStore>,
        Url,
        Option<crate::url::PathGlobFilter>,
        bool,
        bool,
    )>,
    state: datafusion::execution::SessionState,
    concurrency: usize,
) -> Result<Vec<Vec<String>>> {
    let state = std::sync::Arc::new(state);
    let futs: Vec<futures::future::BoxFuture<'static, Result<Vec<String>>>> = tasks
        .into_iter()
        .map(
            |(
                root,
                is_registered,
                store,
                base,
                path_glob_filter,
                direct_only,
                partition_directories_only,
            )| {
                let state = std::sync::Arc::clone(&state);
                Box::pin(async move {
                    let table_path = &root.url;
                    let metas = if is_registered {
                        list_partition_files(table_path, store.as_ref(), path_glob_filter.as_ref())
                            .await?
                    } else {
                        list_all_files(
                            &root,
                            state.as_ref(),
                            store.as_ref(),
                            path_glob_filter.as_ref(),
                            partition_directories_only,
                        )
                        .await?
                    }
                    .try_collect::<Vec<_>>()
                    .await?;
                    let mut group_files = Vec::with_capacity(metas.len());
                    for meta in metas {
                        if direct_only && !is_direct_input(table_path, &meta.location) {
                            continue;
                        }
                        // Percent-encode the path, as Spark returns encoded URIs.
                        let mut uri = base.clone();
                        uri.path_segments_mut()
                            .map_err(|()| {
                                internal_datafusion_err!("object store URL cannot be a base")
                            })?
                            .clear()
                            .extend(meta.location.parts().map(|part| part.as_ref().to_string()));
                        group_files.push(uri.to_string());
                    }
                    Ok(group_files)
                }) as futures::future::BoxFuture<'static, Result<Vec<String>>>
            },
        )
        .collect();
    stream::iter(futs).buffered(concurrency).try_collect().await
}
