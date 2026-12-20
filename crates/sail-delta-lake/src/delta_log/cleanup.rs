// SPDX-License-Identifier: Apache-2.0

use std::collections::{BTreeSet, HashSet};
use std::sync::Arc;

use chrono::Utc;
use futures::{StreamExt, TryStreamExt};
use log::debug;
use object_store::{ObjectMeta, ObjectStore, ObjectStoreExt};
use sail_common::datetime::timezone::SparkTimeZone;
use uuid::Uuid;

use super::{
    complete_checkpoint_file_sets, list_delta_log_entries_from,
    parse_checkpoint_version_from_location, parse_checksum_version_from_location,
    parse_commit_version_from_location, parse_compacted_json_versions_from_location,
    read_last_checkpoint_hint_from_store, resolve_version_timestamp, v2_checkpoint_path_from_hint,
};
use crate::checkpoint::{
    inspect_checkpoint_main_file, write_classic_checkpoint_from_v2_checkpoint_with_timezone,
};
use crate::delta_log::LogStore;
use crate::snapshot::DeltaSnapshot;
use crate::spec::{
    DeltaResult, checkpoint_path, delta_log_root_path, is_uuid_checkpoint_filename,
    sidecar_file_name, sidecars_dir_path,
};

#[derive(Debug, Clone, Copy)]
struct LogRetentionWindow {
    latest_version: i64,
    cutoff_timestamp: i64,
}

impl LogRetentionWindow {
    fn new(latest_version: i64, cutoff_timestamp: i64) -> Self {
        Self {
            latest_version,
            cutoff_timestamp,
        }
    }

    fn includes_commit(self, version_timestamp: i64, version: i64) -> bool {
        version <= self.latest_version && version_timestamp <= self.cutoff_timestamp
    }

    fn includes_checkpoint(self, version: i64) -> bool {
        version <= self.latest_version
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum DeltaLogFile {
    Commit(i64),
    Checksum(i64),
    Checkpoint(i64),
    /// Compacted JSON covering [start, end].
    Compaction(i64, i64),
}

impl DeltaLogFile {
    fn from_meta(meta: &ObjectMeta) -> Option<Self> {
        parse_commit_version_from_location(&meta.location)
            .map(Self::Commit)
            .or_else(|| parse_checksum_version_from_location(&meta.location).map(Self::Checksum))
            .or_else(|| {
                parse_checkpoint_version_from_location(&meta.location).map(Self::Checkpoint)
            })
            .or_else(|| {
                parse_compacted_json_versions_from_location(&meta.location)
                    .map(|(s, e)| Self::Compaction(s, e))
            })
    }

    fn version(self) -> i64 {
        match self {
            Self::Commit(version) | Self::Checksum(version) | Self::Checkpoint(version) => version,
            Self::Compaction(start, _) => start,
        }
    }

    fn expires_before(self, retention_checkpoint_version: i64) -> bool {
        match self {
            Self::Compaction(_, end) => end < retention_checkpoint_version,
            _ => self.version() < retention_checkpoint_version,
        }
    }
}

#[derive(Debug, Default)]
struct RetentionCleanupBoundary {
    cutoff_commit_version: Option<i64>,
    checkpoint_versions: BTreeSet<i64>,
}

impl RetentionCleanupBoundary {
    fn observe_checkpoint(&mut self, version: i64, retention: LogRetentionWindow) {
        if retention.includes_checkpoint(version) {
            self.checkpoint_versions.insert(version);
        }
    }

    fn observe_commit(
        &mut self,
        version: i64,
        version_timestamp: i64,
        retention: LogRetentionWindow,
    ) {
        if retention.includes_commit(version_timestamp, version) {
            self.cutoff_commit_version = self.cutoff_commit_version.max(Some(version));
        }
    }

    fn retention_checkpoint_version(&self) -> Option<i64> {
        let cutoff_commit_version = self.cutoff_commit_version?;
        self.checkpoint_versions
            .range(..=cutoff_commit_version)
            .next_back()
            .copied()
    }
}

#[cfg(test)]
pub(crate) async fn cleanup_expired_delta_log_files(
    table_state: &DeltaSnapshot,
    log_store: &dyn LogStore,
    cutoff_timestamp: i64,
    operation_id: Option<Uuid>,
) -> DeltaResult<usize> {
    cleanup_expired_delta_log_files_with_timezone(
        table_state,
        log_store,
        cutoff_timestamp,
        operation_id,
        SparkTimeZone::FixedOffset(0),
    )
    .await
}

pub(crate) async fn cleanup_expired_delta_log_files_with_timezone(
    table_state: &DeltaSnapshot,
    log_store: &dyn LogStore,
    cutoff_timestamp: i64,
    operation_id: Option<Uuid>,
    session_timezone: SparkTimeZone,
) -> DeltaResult<usize> {
    let latest_version = table_state.version();
    let object_store = log_store.object_store(operation_id);
    let retention = LogRetentionWindow::new(latest_version, cutoff_timestamp);

    let Some(retention_checkpoint_version) =
        find_retention_checkpoint_version(table_state, log_store, object_store.clone(), retention)
            .await?
    else {
        return Ok(0);
    };

    // A protected barrier may only be crossed in one cleanup. In particular, never
    // synthesize a compatibility checkpoint below a protocol downgrade.
    if let Some(version) = table_state
        .metadata()
        .configuration()
        .get(crate::spec::properties::CHECKPOINT_PROTECTION_VERSION)
        && retention_checkpoint_version
            < version
                .parse::<i64>()
                .map_err(crate::spec::DeltaError::generic_err)?
    {
        return Ok(0);
    }

    // Before deleting any log files, ensure a classic checkpoint exists at the retention
    // boundary version when the table uses V2 (UUID-named) checkpoints.
    ensure_v2_compat_classic_checkpoint(
        object_store.clone(),
        retention_checkpoint_version,
        session_timezone,
    )
    .await?;

    // Validate every checkpoint that will remain after cleanup and collect its sidecar references
    // before deleting any log file. A damaged retained checkpoint must fail closed while the
    // older JSON history is still available.
    let referenced_sidecars =
        collect_referenced_sidecars(object_store.clone(), retention_checkpoint_version).await?;

    let deleted_logs =
        delete_logs_before_checkpoint_version(object_store.clone(), retention_checkpoint_version)
            .await?;

    // Clean up orphaned sidecar files (V2 checkpoint GC per protocol spec).
    let deleted_sidecars = delete_orphaned_sidecars(object_store, &referenced_sidecars).await?;

    Ok(deleted_logs + deleted_sidecars)
}

/// Ensures a classic single-file checkpoint (`{version:020}.checkpoint.parquet`) exists at
/// `version` when the checkpoint at that version is a UUID-named V2 checkpoint.
///
/// The compat file contains the complete checkpoint state, including file actions loaded from
/// V2 sidecars. It is always encoded as Parquet regardless of the top-level V2 manifest format.
async fn ensure_v2_compat_classic_checkpoint(
    object_store: Arc<dyn ObjectStore>,
    version: i64,
    session_timezone: SparkTimeZone,
) -> DeltaResult<()> {
    // Check whether a classic checkpoint already exists at this version.
    let classic_path = checkpoint_path(version);
    if object_store.head(&classic_path).await.is_ok() {
        return Ok(());
    }

    if let Some(hint) = read_last_checkpoint_hint_from_store(object_store.clone()).await
        && hint.version == version
        && let Some(hinted_path) = v2_checkpoint_path_from_hint(&hint)?
    {
        let checkpoint_meta = object_store.head(&hinted_path).await.map_err(|error| {
            crate::spec::DeltaError::generic(format!(
                "V2 checkpoint named by _last_checkpoint is not readable at {hinted_path}: {error}"
            ))
        })?;
        write_classic_checkpoint_from_v2_checkpoint_with_timezone(
            object_store,
            version,
            checkpoint_meta,
            session_timezone,
        )
        .await?;
        debug!("Wrote V2 compat classic checkpoint at {}", classic_path);
        return Ok(());
    }

    // Find the UUID-named checkpoint at `version` (if any).
    let mut uuid_checkpoint_meta: Option<object_store::ObjectMeta> = None;
    for meta in
        list_delta_log_entries_from(object_store.clone(), version.saturating_sub(1).max(0)).await?
    {
        let filename = meta.location.filename().unwrap_or_default();
        if is_uuid_checkpoint_filename(filename)
            && let Some(v) = parse_checkpoint_version_from_location(&meta.location)
            && v == version
        {
            uuid_checkpoint_meta = Some(meta);
            break;
        }
    }

    let Some(uuid_meta) = uuid_checkpoint_meta else {
        // No UUID-named checkpoint at this version — nothing to do.
        return Ok(());
    };

    write_classic_checkpoint_from_v2_checkpoint_with_timezone(
        object_store,
        version,
        uuid_meta,
        session_timezone,
    )
    .await?;
    debug!("Wrote V2 compat classic checkpoint at {}", classic_path);

    Ok(())
}

async fn find_retention_checkpoint_version(
    table_state: &DeltaSnapshot,
    log_store: &dyn LogStore,
    object_store: Arc<dyn ObjectStore>,
    retention: LogRetentionWindow,
) -> DeltaResult<Option<i64>> {
    let mut boundary = RetentionCleanupBoundary::default();
    let mut commit_entries = Vec::new();
    let mut checkpoint_entries = Vec::new();
    let log_path = delta_log_root_path();
    let mut log_entries = object_store.list(Some(&log_path));
    while let Some(meta) = log_entries.next().await {
        let meta = meta?;
        let Some(file) = DeltaLogFile::from_meta(&meta) else {
            continue;
        };
        match file {
            DeltaLogFile::Commit(version) if version <= retention.latest_version => {
                commit_entries.push((version, meta));
            }
            DeltaLogFile::Checkpoint(_) => {
                checkpoint_entries.push(meta);
            }
            _ => {}
        }
    }
    commit_entries.sort_by_key(|(version, _)| *version);
    for checkpoint in complete_checkpoint_file_sets(checkpoint_entries) {
        boundary.observe_checkpoint(checkpoint.version(), retention);
    }

    for (version, _) in commit_entries {
        let version_timestamp = resolve_version_timestamp(
            log_store,
            version,
            table_state.version_timestamp(version),
            table_state.protocol(),
            table_state.metadata(),
            table_state.load_config().catalog_managed_commits.as_ref(),
        )
        .await?;
        // A later commit with a stale modification time cannot expire a newer prefix.
        if !retention.includes_commit(version_timestamp, version) {
            break;
        }
        boundary.observe_commit(version, version_timestamp, retention);
    }

    Ok(boundary.retention_checkpoint_version())
}

async fn delete_logs_before_checkpoint_version(
    object_store: Arc<dyn ObjectStore>,
    retention_checkpoint_version: i64,
) -> DeltaResult<usize> {
    let log_path = delta_log_root_path();
    let locations = object_store
        .list(Some(&log_path))
        .filter_map(move |meta| async move {
            let meta = meta.ok()?;
            expired_log_location(&meta, retention_checkpoint_version).map(Ok)
        })
        .boxed();

    Ok(object_store
        .delete_stream(locations)
        .try_collect::<Vec<_>>()
        .await?
        .len())
}

fn expired_log_location(
    meta: &ObjectMeta,
    retention_checkpoint_version: i64,
) -> Option<object_store::path::Path> {
    DeltaLogFile::from_meta(meta)
        .filter(|file| file.expires_before(retention_checkpoint_version))
        .map(|_| meta.location.clone())
}

/// Cleans up orphaned sidecar files in `_delta_log/_sidecars/`.
///
/// Per the Delta protocol metadata cleanup spec:
/// 1. Read all remaining checkpoints to identify referenced sidecar paths.
/// 2. List all files in `_sidecars/`.
/// 3. Delete sidecar files that are NOT referenced by any remaining checkpoint
///    AND are older than 24 hours (to avoid racing with concurrent checkpoint writers).
#[cfg(test)]
async fn cleanup_orphaned_sidecars(object_store: Arc<dyn ObjectStore>) -> DeltaResult<usize> {
    let referenced_sidecars = collect_referenced_sidecars(object_store.clone(), 0).await?;
    delete_orphaned_sidecars(object_store, &referenced_sidecars).await
}

async fn collect_referenced_sidecars(
    object_store: Arc<dyn ObjectStore>,
    min_checkpoint_version: i64,
) -> DeltaResult<HashSet<String>> {
    let checkpoint_metas = list_delta_log_entries_from(
        object_store.clone(),
        min_checkpoint_version.saturating_sub(1).max(0),
    )
    .await?;
    let mut referenced_sidecars: HashSet<String> = HashSet::new();
    for checkpoint in complete_checkpoint_file_sets(checkpoint_metas)
        .into_iter()
        .filter(|checkpoint| checkpoint.version() >= min_checkpoint_version)
    {
        for checkpoint_meta in checkpoint.into_files() {
            let sidecars =
                inspect_checkpoint_main_file(object_store.clone(), checkpoint_meta, None).await?;
            for sidecar in sidecars {
                referenced_sidecars.insert(sidecar_file_name(&sidecar.path));
            }
        }
    }
    Ok(referenced_sidecars)
}

async fn delete_orphaned_sidecars(
    object_store: Arc<dyn ObjectStore>,
    referenced_sidecars: &HashSet<String>,
) -> DeltaResult<usize> {
    let sidecars_path = sidecars_dir_path();
    let one_day_ago = Utc::now().timestamp_millis() - 86_400_000;
    let sidecar_metas: Vec<ObjectMeta> = object_store
        .list(Some(&sidecars_path))
        .try_collect()
        .await?;
    let locations = sidecar_metas
        .into_iter()
        .filter(|meta| {
            !referenced_sidecars.contains(&sidecar_file_name(meta.location.as_ref()))
                && meta.last_modified.timestamp_millis() <= one_day_ago
        })
        .map(|meta| Ok(meta.location))
        .collect::<Vec<_>>();
    let mut results = object_store.delete_stream(futures::stream::iter(locations).boxed());
    let mut deleted_count = 0;
    while let Some(result) = results.next().await {
        match result {
            Ok(_) => {
                deleted_count += 1;
            }
            Err(err) => {
                log::warn!("Failed to delete orphaned sidecar file: {err}");
            }
        }
    }

    Ok(deleted_count)
}

#[cfg(test)]
#[expect(clippy::unwrap_used)]
mod tests {
    use std::sync::Arc;

    use futures::TryStreamExt;
    use object_store::memory::InMemory;
    use object_store::path::Path;
    use object_store::{ObjectStore, ObjectStoreExt};
    use url::Url;

    use super::*;
    use crate::checkpoint::{ReconciledCheckpointState, write_classic_checkpoint_file};
    use crate::delta_log::{LogStoreRef, StorageConfig, default_logstore};
    use crate::snapshot::DeltaSnapshot;
    use crate::spec::{
        Action, CheckpointMetadata, CommitInfo, DataType, Metadata, Protocol, Sidecar, StructField,
        StructType, TableFeature, VersionChecksum, checkpoint_path, checksum_path, commit_path,
        sidecar_file_path,
    };

    fn test_log_store(store: Arc<dyn ObjectStore>) -> LogStoreRef {
        default_logstore(
            store.clone(),
            store,
            &Url::parse("memory:///").unwrap(),
            &StorageConfig,
        )
    }

    async fn put_log_file(store: &Arc<dyn ObjectStore>, path: Path) {
        store.put(&path, b"{}".to_vec().into()).await.unwrap();
    }

    async fn put_valid_checkpoint(
        store: &Arc<dyn ObjectStore>,
        version: i64,
        protocol: Protocol,
        metadata: Metadata,
    ) {
        let state = ReconciledCheckpointState {
            protocol: Some(protocol),
            metadata: Some(metadata),
            ..Default::default()
        };
        write_classic_checkpoint_file(version, state, store.clone())
            .await
            .unwrap();
    }

    fn test_metadata(
        configuration: impl IntoIterator<Item = (&'static str, &'static str)>,
    ) -> Metadata {
        Metadata::try_new(
            None,
            None,
            StructType::try_new([StructField::not_null("id", DataType::LONG)]).unwrap(),
            Vec::new(),
            0,
            configuration
                .into_iter()
                .map(|(key, value)| (key.to_string(), value.to_string()))
                .collect(),
        )
        .unwrap()
    }

    async fn put_commit(store: &Arc<dyn ObjectStore>, version: i64, actions: &[Action]) {
        let mut bytes = Vec::new();
        for (index, action) in actions.iter().enumerate() {
            if index > 0 {
                bytes.push(b'\n');
            }
            serde_json::to_writer(&mut bytes, action).unwrap();
        }
        store
            .put(&commit_path(version), bytes.into())
            .await
            .unwrap();
    }

    async fn put_checksum(
        store: &Arc<dyn ObjectStore>,
        version: i64,
        protocol: &Protocol,
        metadata: &Metadata,
        in_commit_timestamp_opt: Option<i64>,
    ) {
        let checksum = VersionChecksum {
            txn_id: None,
            table_size_bytes: 0,
            num_files: 0,
            num_deleted_records_opt: None,
            num_deletion_vectors_opt: None,
            num_metadata: 1,
            num_protocol: 1,
            in_commit_timestamp_opt,
            set_transactions: None,
            domain_metadata: None,
            metadata: metadata.clone(),
            protocol: protocol.clone(),
            file_size_histogram: None,
            deleted_record_counts_histogram_opt: None,
            all_files: None,
        };
        store
            .put(
                &checksum_path(version),
                serde_json::to_vec(&checksum).unwrap().into(),
            )
            .await
            .unwrap();
    }

    async fn load_snapshot(log_store: &LogStoreRef, version: i64) -> Arc<DeltaSnapshot> {
        Arc::new(
            DeltaSnapshot::try_new(log_store.as_ref(), Default::default(), Some(version), None)
                .await
                .unwrap(),
        )
    }

    async fn list_log_file_paths(store: &Arc<dyn ObjectStore>) -> Vec<String> {
        let mut paths = store
            .list(Some(&delta_log_root_path()))
            .map_ok(|meta| meta.location.as_ref().to_string())
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        paths.sort();
        paths
    }

    #[tokio::test]
    async fn cleanup_expired_delta_log_files_deletes_entries_before_retention_checkpoint() {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let protocol = Protocol::new(1, 2, None, None);
        let metadata = test_metadata([]);
        put_commit(
            &store,
            0,
            &[
                Action::CommitInfo(CommitInfo::default()),
                Action::Protocol(protocol.clone()),
                Action::Metadata(metadata.clone()),
            ],
        )
        .await;
        put_commit(&store, 1, &[Action::CommitInfo(CommitInfo::default())]).await;
        put_commit(&store, 2, &[Action::CommitInfo(CommitInfo::default())]).await;
        put_commit(&store, 3, &[Action::CommitInfo(CommitInfo::default())]).await;

        let log_store = test_log_store(store.clone());
        let snapshot = load_snapshot(&log_store, 3).await;

        put_checksum(&store, 1, &protocol, &metadata, None).await;
        put_log_file(&store, checkpoint_path(1)).await;
        put_valid_checkpoint(&store, 2, protocol.clone(), metadata.clone()).await;

        let deleted =
            cleanup_expired_delta_log_files(snapshot.as_ref(), log_store.as_ref(), i64::MAX, None)
                .await
                .unwrap();

        assert_eq!(deleted, 4);
        assert_eq!(
            list_log_file_paths(&store).await,
            vec![
                "_delta_log/00000000000000000002.checkpoint.parquet".to_string(),
                "_delta_log/00000000000000000002.json".to_string(),
                "_delta_log/00000000000000000003.json".to_string(),
            ]
        );
    }

    #[tokio::test]
    async fn cleanup_expired_delta_log_files_skips_when_no_checkpoint_is_eligible() {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let protocol = Protocol::new(1, 2, None, None);
        let metadata = test_metadata([]);
        put_commit(
            &store,
            0,
            &[
                Action::CommitInfo(CommitInfo::default()),
                Action::Protocol(protocol),
                Action::Metadata(metadata),
            ],
        )
        .await;
        put_commit(&store, 1, &[Action::CommitInfo(CommitInfo::default())]).await;

        let log_store = test_log_store(store.clone());
        let snapshot = load_snapshot(&log_store, 1).await;

        put_log_file(&store, checkpoint_path(2)).await;
        put_commit(&store, 2, &[Action::CommitInfo(CommitInfo::default())]).await;

        let deleted =
            cleanup_expired_delta_log_files(snapshot.as_ref(), log_store.as_ref(), i64::MAX, None)
                .await
                .unwrap();

        assert_eq!(deleted, 0);
        assert_eq!(
            list_log_file_paths(&store).await,
            vec![
                "_delta_log/00000000000000000000.json".to_string(),
                "_delta_log/00000000000000000001.json".to_string(),
                "_delta_log/00000000000000000002.checkpoint.parquet".to_string(),
                "_delta_log/00000000000000000002.json".to_string(),
            ]
        );
    }

    #[tokio::test]
    async fn cleanup_does_not_use_incomplete_multi_part_checkpoint_as_boundary() {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let protocol = Protocol::new(1, 2, None, None);
        let metadata = test_metadata([]);
        put_commit(
            &store,
            0,
            &[
                Action::CommitInfo(CommitInfo::default()),
                Action::Protocol(protocol),
                Action::Metadata(metadata),
            ],
        )
        .await;
        put_commit(&store, 1, &[Action::CommitInfo(CommitInfo::default())]).await;
        put_commit(&store, 2, &[Action::CommitInfo(CommitInfo::default())]).await;

        let log_store = test_log_store(store.clone());
        let snapshot = load_snapshot(&log_store, 2).await;
        for part in [1, 3] {
            put_log_file(
                &store,
                Path::from(format!(
                    "_delta_log/00000000000000000001.checkpoint.{part:010}.0000000003.parquet"
                )),
            )
            .await;
        }

        let deleted =
            cleanup_expired_delta_log_files(snapshot.as_ref(), log_store.as_ref(), i64::MAX, None)
                .await
                .unwrap();

        assert_eq!(deleted, 0);
        assert_eq!(
            list_log_file_paths(&store).await,
            vec![
                "_delta_log/00000000000000000000.json".to_string(),
                "_delta_log/00000000000000000001.checkpoint.0000000001.0000000003.parquet"
                    .to_string(),
                "_delta_log/00000000000000000001.checkpoint.0000000003.0000000003.parquet"
                    .to_string(),
                "_delta_log/00000000000000000001.json".to_string(),
                "_delta_log/00000000000000000002.json".to_string(),
            ]
        );
    }

    #[tokio::test]
    async fn cleanup_ignores_version_prefixed_sidecar_as_retention_checkpoint() {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let protocol = Protocol::new(1, 2, None, None);
        let metadata = test_metadata([]);
        put_commit(
            &store,
            0,
            &[
                Action::CommitInfo(CommitInfo::default()),
                Action::Protocol(protocol),
                Action::Metadata(metadata),
            ],
        )
        .await;
        put_commit(&store, 1, &[Action::CommitInfo(CommitInfo::default())]).await;
        put_commit(&store, 2, &[Action::CommitInfo(CommitInfo::default())]).await;

        let log_store = test_log_store(store.clone());
        let snapshot = load_snapshot(&log_store, 2).await;
        let sidecar_path =
            sidecar_file_path("00000000000000000002.checkpoint.0000000001.0000000001.uuid.parquet");
        put_log_file(&store, sidecar_path.clone()).await;

        let deleted =
            cleanup_expired_delta_log_files(snapshot.as_ref(), log_store.as_ref(), i64::MAX, None)
                .await
                .unwrap();

        assert_eq!(deleted, 0);
        for version in 0..=2 {
            store.head(&commit_path(version)).await.unwrap();
        }
        store.head(&sidecar_path).await.unwrap();
    }

    #[tokio::test]
    async fn cleanup_expired_delta_log_files_uses_ict_cutoff_instead_of_object_mtime() {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let protocol = Protocol::new(1, 7, None, Some(vec![TableFeature::InCommitTimestamp]));
        let metadata = test_metadata([("delta.enableInCommitTimestamps", "true")]);
        put_commit(
            &store,
            0,
            &[
                Action::CommitInfo(CommitInfo {
                    in_commit_timestamp: Some(100),
                    ..Default::default()
                }),
                Action::Protocol(protocol.clone()),
                Action::Metadata(metadata.clone()),
            ],
        )
        .await;
        put_commit(
            &store,
            1,
            &[Action::CommitInfo(CommitInfo {
                in_commit_timestamp: Some(200),
                ..Default::default()
            })],
        )
        .await;
        put_commit(
            &store,
            2,
            &[Action::CommitInfo(CommitInfo {
                in_commit_timestamp: Some(300),
                ..Default::default()
            })],
        )
        .await;
        put_commit(
            &store,
            3,
            &[Action::CommitInfo(CommitInfo {
                in_commit_timestamp: Some(400),
                ..Default::default()
            })],
        )
        .await;

        let log_store = test_log_store(store.clone());
        let snapshot = load_snapshot(&log_store, 3).await;

        put_checksum(&store, 1, &protocol, &metadata, Some(200)).await;
        put_log_file(&store, checkpoint_path(1)).await;
        put_valid_checkpoint(&store, 2, protocol.clone(), metadata.clone()).await;

        let deleted =
            cleanup_expired_delta_log_files(snapshot.as_ref(), log_store.as_ref(), 350, None)
                .await
                .unwrap();

        assert_eq!(deleted, 4);
        assert_eq!(
            list_log_file_paths(&store).await,
            vec![
                "_delta_log/00000000000000000002.checkpoint.parquet".to_string(),
                "_delta_log/00000000000000000002.json".to_string(),
                "_delta_log/00000000000000000003.json".to_string(),
            ]
        );
    }

    #[tokio::test]
    async fn orphaned_sidecar_cleanup_fails_closed_on_unreadable_checkpoint() {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        put_log_file(&store, checkpoint_path(2)).await;

        let sidecar_path = sidecar_file_path("old-orphan.parquet");
        store
            .put(&sidecar_path, b"orphan".to_vec().into())
            .await
            .unwrap();

        assert!(cleanup_orphaned_sidecars(store.clone()).await.is_err());
        store.head(&sidecar_path).await.unwrap();
    }

    #[tokio::test]
    async fn log_cleanup_validates_retained_checkpoint_before_deleting_history() {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let protocol = Protocol::new(1, 2, None, None);
        let metadata = test_metadata([]);
        put_commit(
            &store,
            0,
            &[
                Action::CommitInfo(CommitInfo::default()),
                Action::Protocol(protocol),
                Action::Metadata(metadata),
            ],
        )
        .await;
        for version in 1..=3 {
            put_commit(
                &store,
                version,
                &[Action::CommitInfo(CommitInfo::default())],
            )
            .await;
        }

        let log_store = test_log_store(store.clone());
        let snapshot = load_snapshot(&log_store, 3).await;
        put_log_file(&store, checkpoint_path(2)).await;

        assert!(
            cleanup_expired_delta_log_files(snapshot.as_ref(), log_store.as_ref(), i64::MAX, None,)
                .await
                .is_err()
        );
        for version in 0..=3 {
            store.head(&commit_path(version)).await.unwrap();
        }
    }

    #[tokio::test]
    async fn orphaned_sidecar_cleanup_preserves_referenced_nested_path() {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let sidecar_path = sidecar_file_path("nested/kept.parquet");
        store
            .put(&sidecar_path, b"kept".to_vec().into())
            .await
            .unwrap();

        let protocol = Protocol::new(
            3,
            7,
            Some(vec![TableFeature::V2Checkpoint]),
            Some(vec![TableFeature::V2Checkpoint]),
        );
        let metadata = test_metadata([("delta.checkpointPolicy", "v2")]);
        let actions = [
            Action::CheckpointMetadata(CheckpointMetadata {
                version: 2,
                tags: None,
            }),
            Action::Sidecar(Sidecar {
                path: "nested/kept.parquet".to_string(),
                size_in_bytes: 4,
                modification_time: 0,
                tags: None,
            }),
            Action::Protocol(protocol),
            Action::Metadata(metadata),
        ];
        let mut bytes = Vec::new();
        for action in actions {
            serde_json::to_writer(&mut bytes, &action).unwrap();
            bytes.push(b'\n');
        }
        let checkpoint = Path::from(
            "_delta_log/00000000000000000002.checkpoint.00000000-0000-0000-0000-000000000002.json",
        );
        store.put(&checkpoint, bytes.into()).await.unwrap();

        assert_eq!(cleanup_orphaned_sidecars(store.clone()).await.unwrap(), 0);
        store.head(&sidecar_path).await.unwrap();
    }
}
