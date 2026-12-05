// SPDX-License-Identifier: Apache-2.0

use datafusion::common::Result;

use super::context::PlannerContext;
pub use crate::delta_log::segment_files::{
    LogSegmentFiles, LogSegmentResolveOptions,
    list_log_segment_files as kernel_list_log_segment_files,
};
use crate::delta_log::{SelectedLogSegmentFiles, select_segment_commits_and_compactions};
use crate::snapshot::{CatalogManagedCommitSet, catalog_managed_commit_file_name};
use crate::spec::{parse_commit_version, parse_compacted_json_versions, parse_version_prefix};

/// List Delta log files up to `max_version`, using the planner-local cache when available.
pub async fn list_log_segment_files(
    ctx: &PlannerContext<'_>,
    max_version: i64,
) -> Result<LogSegmentFiles> {
    if let Some(files) = ctx.get_cached_log_segment_files(max_version) {
        return Ok(files);
    }
    let log_store = ctx.log_store()?;
    let metadata_size_hint = ctx
        .session()
        .config_options()
        .execution
        .parquet
        .metadata_size_hint;
    let files = kernel_list_log_segment_files(&log_store, max_version, metadata_size_hint)
        .await
        .map_err(|e| datafusion::common::DataFusionError::External(Box::new(e)))?;
    ctx.set_cached_log_segment_files(max_version, files.clone());
    Ok(files)
}

/// Resolve the minimal set of Delta log files needed to replay state up to `max_version`,
/// using the planner-local cache for the initial listing and applying `options` on top.
pub async fn resolve_log_segment_files(
    ctx: &PlannerContext<'_>,
    max_version: i64,
    options: LogSegmentResolveOptions,
    catalog_managed_commits: Option<&CatalogManagedCommitSet>,
) -> Result<LogSegmentFiles> {
    // Obtain the full listing (possibly from cache), then apply resolve options.
    let mut files = list_log_segment_files(ctx, max_version).await?;

    // Avoid double-counting actions already materialized into the latest checkpoint:
    // only replay commit JSONs strictly newer than that checkpoint version.
    let latest_checkpoint_version = files
        .checkpoint_files
        .iter()
        .filter_map(|f| parse_version_prefix(f))
        .max();

    let mut start_version = latest_checkpoint_version
        .map(|v| v.saturating_add(1))
        .unwrap_or(0);
    let mut end_version = max_version;
    if let Some((start, end)) = options.commit_version_range {
        start_version = start_version.max(start);
        end_version = end_version.min(end);
    }

    let published_commits: Vec<(i64, String)> = files
        .commit_files
        .drain(..)
        .filter_map(|file| parse_commit_version(&file).map(|version| (version, file)))
        .collect();
    let catalog_commits: Vec<(i64, String)> = catalog_managed_commits
        .map(|commits| {
            commits
                .commits
                .iter()
                .map(|commit| {
                    (
                        commit.version,
                        catalog_managed_commit_file_name(&commit.file_name),
                    )
                })
                .collect()
        })
        .unwrap_or_default();
    let compactions: Vec<((i64, i64), String)> = files
        .compaction_files
        .drain(..)
        .filter_map(|file| parse_compacted_json_versions(&file).map(|range| (range, file)))
        .collect();
    let max_ratified_version =
        catalog_managed_commits.and_then(CatalogManagedCommitSet::latest_replay_version);

    let SelectedLogSegmentFiles {
        commit_files: selected_commits,
        compaction_files: selected_compactions,
    } = select_segment_commits_and_compactions(
        published_commits,
        catalog_commits,
        compactions,
        start_version,
        end_version,
        max_ratified_version,
    )
    .map_err(|e| datafusion::common::DataFusionError::External(Box::new(e)))?;

    // Merge selected compaction files into commit_files for the metadata-as-data scan path.
    // Both use the same ndjson format and can be read by the same JSON data source.
    let mut replay_files: Vec<(i64, String)> = selected_commits;
    replay_files.extend(
        selected_compactions
            .iter()
            .map(|((start, _), file)| (*start, file.clone())),
    );
    replay_files.sort_by_key(|(version, _)| *version);

    files.commit_files = replay_files.into_iter().map(|(_, file)| file).collect();
    files.compaction_files = selected_compactions
        .into_iter()
        .map(|(_, file)| file)
        .collect();

    Ok(files)
}
