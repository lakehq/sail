// SPDX-License-Identifier: Apache-2.0

use std::collections::BTreeMap;
use std::sync::Arc;

use datafusion::common::runtime::SpawnedTask;
use object_store::{ObjectMeta, ObjectStore, ObjectStoreExt};
use parquet::arrow::ProjectionMask;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;

use super::{
    CheckpointFileSet, LogSegmentResolver, ReplayedTableHeader, ResolvedLogSegment,
    latest_version_from_listing,
};
use crate::checkpoint::{
    ReconciledCheckpointState, ReconciledHeaderState, ReplayedTableState, decode_checkpoint_rows,
    read_checkpoint_main_rows_from_checkpoint_file, read_checkpoint_rows_from_checkpoint_files,
    replay_commit_actions_with_compactions, replay_commit_header_actions_with_compactions,
    validate_multi_part_checkpoint_rows,
};
use crate::delta_log::LogStore;
use crate::snapshot::CatalogManagedCommitSet;
use crate::spec::{DeltaError as DeltaTableError, DeltaResult, is_json_checkpoint_filename};

async fn read_checkpoint_header_from_checkpoint_files(
    root_store: Arc<dyn ObjectStore>,
    checkpoint: CheckpointFileSet,
) -> DeltaResult<ReconciledHeaderState> {
    let checkpoint_version = checkpoint.version();
    let multi_part = checkpoint.is_multi_part();
    let mut state = ReconciledHeaderState::default();
    for meta in checkpoint.into_files() {
        if is_json_checkpoint_location(&meta) {
            let rows =
                read_checkpoint_main_rows_from_checkpoint_file(root_store.clone(), meta).await?;
            for row in rows {
                state.apply_checkpoint_row(row)?;
            }
        } else {
            let bytes = root_store.get(&meta.location).await?.bytes().await?;
            state = SpawnedTask::spawn_blocking(move || {
                let builder = ParquetRecordBatchReaderBuilder::try_new(bytes)
                    .map_err(DeltaTableError::generic_err)?;

                let parquet_schema = builder.parquet_schema();
                let mask = ProjectionMask::columns(
                    parquet_schema,
                    [
                        "metaData",
                        "protocol",
                        "txn",
                        "domainMetadata",
                        "checkpointMetadata",
                        "sidecar",
                    ],
                );

                let mut batches = builder
                    .with_projection(mask)
                    .build()
                    .map_err(DeltaTableError::generic_err)?;

                for batch_result in &mut batches {
                    let batch = batch_result.map_err(DeltaTableError::generic_err)?;
                    let rows = decode_checkpoint_rows(&batch)?;
                    if multi_part {
                        validate_multi_part_checkpoint_rows(checkpoint_version, &rows)?;
                    }
                    for row in rows {
                        state.apply_checkpoint_row(row)?;
                    }
                }
                Ok::<_, DeltaTableError>(state)
            })
            .await
            .map_err(DeltaTableError::generic_err)??;
        }
    }
    Ok(state)
}

fn is_json_checkpoint_location(meta: &ObjectMeta) -> bool {
    meta.location
        .as_ref()
        .rsplit('/')
        .next()
        .is_some_and(is_json_checkpoint_filename)
}

pub(crate) async fn load_replayed_table_state(
    version: i64,
    log_store: &dyn LogStore,
    catalog_managed_commits: Option<&CatalogManagedCommitSet>,
) -> DeltaResult<ReplayedTableState> {
    if version < 0 {
        return Err(DeltaTableError::generic(format!(
            "Cannot load table state for negative version: {version}"
        )));
    }

    let segment = LogSegmentResolver::new(log_store, version, None, catalog_managed_commits)
        .resolve_for_full_state()
        .await?;

    let ResolvedLogSegment::FullReplay {
        checkpoint,
        commit_files,
        compaction_files,
        target_version,
    } = segment
    else {
        return Err(DeltaTableError::generic(
            "resolve_for_full_state must return FullReplay",
        ));
    };

    let store = log_store.object_store(None);
    let mut state = ReconciledCheckpointState::default();
    let start_commit_version = if let Some(checkpoint_files) = checkpoint {
        let next_version = checkpoint_files.version().saturating_add(1);
        let rows =
            read_checkpoint_rows_from_checkpoint_files(store.clone(), checkpoint_files).await?;
        for row in rows {
            state.apply_checkpoint_row(row)?;
        }
        next_version
    } else {
        0
    };

    let commit_timestamps = replay_commit_actions_with_compactions(
        &mut state,
        store,
        &commit_files,
        &compaction_files,
        start_commit_version,
        target_version,
    )
    .await?;

    let protocol = state
        .protocol
        .ok_or_else(|| DeltaTableError::generic("Cannot load table state without protocol"))?;
    let metadata = state
        .metadata
        .ok_or_else(|| DeltaTableError::generic("Cannot load table state without metadata"))?;
    let txns = state.txns;
    let domain_metadata = state
        .domain_metadata
        .into_iter()
        .collect::<BTreeMap<_, _>>()
        .into_values()
        .collect::<Vec<_>>();
    let adds = state
        .adds
        .into_iter()
        .collect::<BTreeMap<_, _>>()
        .into_values()
        .collect::<Vec<_>>();
    let removes = state
        .removes
        .into_iter()
        .collect::<BTreeMap<_, _>>()
        .into_values()
        .collect::<Vec<_>>();
    Ok(ReplayedTableState {
        version: target_version,
        protocol,
        metadata,
        txns,
        domain_metadata,
        adds,
        removes,
        commit_timestamps,
    })
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum HeaderLoadMode {
    /// May use `.crc` version checksum fast paths when available.
    AllowChecksumFastPath,
    /// Must resolve and validate the authoritative Delta log segment
    /// (checkpoint + contiguous commits/compactions/catalog-managed commits)
    /// without consulting `.crc` checksum files. Always replays header actions
    /// (including `txn`) without materializing `add`/`remove` file lists.
    AuthoritativeLogOnly,
}

pub(crate) async fn load_replayed_table_header(
    version: i64,
    log_store: &dyn LogStore,
    replay_hint: Option<&ReplayedTableHeader>,
    catalog_managed_commits: Option<&CatalogManagedCommitSet>,
    mode: HeaderLoadMode,
) -> DeltaResult<Option<ReplayedTableHeader>> {
    if version < 0 {
        return Err(DeltaTableError::generic(format!(
            "Cannot load table header for negative version: {version}"
        )));
    }

    let segment = match mode {
        HeaderLoadMode::AuthoritativeLogOnly => {
            // Ignore replay hints and `.crc` checksum files so the authoritative
            // Delta log segment is always resolved and validated.
            LogSegmentResolver::new(log_store, version, None, catalog_managed_commits)
                .resolve_for_full_state()
                .await?
        }
        HeaderLoadMode::AllowChecksumFastPath => {
            LogSegmentResolver::new(log_store, version, replay_hint, catalog_managed_commits)
                .resolve_for_header()
                .await?
        }
    };
    let (base, checkpoint, commit_files, compaction_files) = match segment {
        ResolvedLogSegment::ExactChecksum { header } => return Ok(Some(header)),
        ResolvedLogSegment::Incremental {
            base,
            checkpoint,
            commit_files,
            compaction_files,
        } => (Some(base), checkpoint, commit_files, compaction_files),
        ResolvedLogSegment::FullReplay {
            checkpoint,
            commit_files,
            compaction_files,
            ..
        } if mode == HeaderLoadMode::AuthoritativeLogOnly => {
            (None, checkpoint, commit_files, compaction_files)
        }
        ResolvedLogSegment::FullReplay { .. } => return Ok(None),
    };
    let store = log_store.object_store(None);
    let (mut state, start_commit_version, mut commit_timestamps) = if let Some(checkpoint) =
        checkpoint
    {
        let next_version = checkpoint.version().saturating_add(1);
        let state = read_checkpoint_header_from_checkpoint_files(store.clone(), checkpoint).await?;
        (state, next_version, BTreeMap::new())
    } else if let Some(base) = base {
        let state = ReconciledHeaderState::from_header(&base);
        (
            state,
            base.version.saturating_add(1),
            Arc::unwrap_or_clone(base.commit_timestamps),
        )
    } else {
        (ReconciledHeaderState::default(), 0, BTreeMap::new())
    };
    if start_commit_version <= version {
        commit_timestamps.extend(
            replay_commit_header_actions_with_compactions(
                &mut state,
                store,
                &commit_files,
                &compaction_files,
                start_commit_version,
                version,
            )
            .await?,
        );
    }

    let protocol = state
        .protocol
        .ok_or_else(|| DeltaTableError::generic("Cannot load table header without protocol"))?;
    let metadata = state
        .metadata
        .ok_or_else(|| DeltaTableError::generic("Cannot load table header without metadata"))?;
    Ok(Some(ReplayedTableHeader {
        version,
        protocol,
        metadata,
        txns: Arc::new(state.txns),
        domain_metadata: Arc::new(state.domain_metadata),
        commit_timestamps: Arc::new(commit_timestamps),
        version_checksum: None,
    }))
}

pub(crate) async fn latest_replayable_version(log_store: &dyn LogStore) -> DeltaResult<i64> {
    let store = log_store.object_store(None);
    latest_version_from_listing(store)
        .await?
        .ok_or(crate::spec::DeltaError::MissingVersion)
}
