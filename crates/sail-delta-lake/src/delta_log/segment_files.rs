// SPDX-License-Identifier: Apache-2.0

use crate::checkpoint::inspect_checkpoint_main_file;
pub(crate) use crate::delta_log::ReplayedTableHeader;
use crate::delta_log::{list_log_files_with_hint, read_last_checkpoint_hint_from_store};
use crate::spec::{DeltaResult, sidecar_log_path};

/// The minimal set of Delta log files needed to reconstruct table state up to a given version.
#[derive(Debug, Clone, Default)]
pub struct LogSegmentFiles {
    /// Checkpoint files for the latest checkpoint at or before `max_version`.
    /// UUID-named V2 top-level files may be JSON or Parquet.
    pub checkpoint_files: Vec<String>,
    /// Commit JSON files sorted by version, strictly newer than the latest checkpoint.
    pub commit_files: Vec<String>,
    /// Combined size of the listed JSON commits newer than the selected checkpoint.
    pub tail_commit_bytes: u64,
    /// V2 checkpoint sidecar files referenced by the latest checkpoint.
    /// Paths are relative to `_delta_log/` (e.g. `_sidecars/uuid.parquet`).
    pub sidecar_files: Vec<String>,
    /// Compacted JSON files that aggregate multiple commit versions.
    /// Filenames follow the pattern `{start:020}.{end:020}.compacted.json`.
    pub compaction_files: Vec<String>,
}

/// Options controlling which commit files are included in the resolved segment.
#[derive(Debug, Clone, Copy, Default)]
pub struct LogSegmentResolveOptions {
    /// If set, only include commit JSON files whose version falls within `[start, end]`.
    pub commit_version_range: Option<(i64, i64)>,
}

/// List all Delta log files up to `max_version` from the given log store.
///
/// Returns a [`LogSegmentFiles`] containing:
/// - all files belonging to the **latest** checkpoint at or before `max_version`
/// - all commit JSON files at or before `max_version`
///
/// Commit files are **not** filtered against the checkpoint here.
pub async fn list_log_segment_files(
    log_store: &crate::delta_log::LogStoreRef,
    max_version: i64,
    metadata_size_hint: Option<usize>,
) -> DeltaResult<LogSegmentFiles> {
    let store = log_store.object_store(None);
    let last_checkpoint_hint = read_last_checkpoint_hint_from_store(store.clone()).await;
    let offset_version = last_checkpoint_hint
        .as_ref()
        .map(|h| h.version)
        .filter(|v| *v >= 0 && *v <= max_version)
        .map(|v| v.saturating_sub(1).max(0))
        .unwrap_or(0);

    let (_, checkpoint_meta, commit_metas, compaction_metas) = list_log_files_with_hint(
        store.clone(),
        offset_version,
        max_version,
        last_checkpoint_hint.as_ref(),
    )
    .await?;

    let mut checkpoint_files: Vec<String> = Vec::new();
    let mut sidecar_files: Vec<String> = Vec::new();

    let checkpoint_version = checkpoint_meta.as_ref().map(|cp| cp.version());
    if let Some(checkpoint) = checkpoint_meta {
        let checkpoint_metas = checkpoint.into_files();
        for meta in &checkpoint_metas {
            checkpoint_files.push(meta.location.filename().unwrap_or_default().to_string());
        }

        // Multi-part checkpoints are always V1. Single-file classic or UUID-named checkpoints may
        // follow the V2 format and refer to sidecars.
        if let [checkpoint_meta] = checkpoint_metas.as_slice() {
            let sidecars =
                inspect_checkpoint_main_file(store, checkpoint_meta.clone(), metadata_size_hint)
                    .await?;
            for sidecar in sidecars {
                sidecar_files.push(sidecar_log_path(&sidecar.path));
            }
        }
    }

    checkpoint_files.sort();
    sidecar_files.sort();

    let tail_commit_bytes = commit_metas
        .iter()
        .filter(|(v, _)| checkpoint_version.is_none_or(|cp| *v > cp))
        .fold(0u64, |bytes, (_, meta)| bytes.saturating_add(meta.size));
    let mut commit_files: Vec<String> = commit_metas
        .into_iter()
        .filter_map(|(_, meta)| meta.location.filename().map(str::to_string))
        .collect();
    commit_files.sort();

    let mut compaction_files: Vec<String> = compaction_metas
        .into_iter()
        .filter_map(|(_, meta)| meta.location.filename().map(str::to_string))
        .collect();
    compaction_files.sort();

    Ok(LogSegmentFiles {
        checkpoint_files,
        commit_files,
        tail_commit_bytes,
        sidecar_files,
        compaction_files,
    })
}
