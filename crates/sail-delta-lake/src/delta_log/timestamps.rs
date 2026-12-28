// SPDX-License-Identifier: Apache-2.0

use std::collections::BTreeMap;
use std::ops::RangeInclusive;

use futures::{StreamExt, TryStreamExt};
use object_store::path::Path;
use object_store::{ObjectMeta, ObjectStoreExt};

use crate::delta_log::{LogStore, LogStoreRef, get_actions, parse_commit_version_from_location};
use crate::snapshot::{
    CatalogManagedCommitFile, CatalogManagedCommitSet, DeltaSnapshot, DeltaSnapshotConfig,
    catalog_managed_commit_path,
};
use crate::spec::{
    Action, DeltaError, DeltaResult, Metadata, Protocol, TableProperties, VersionChecksum,
    checksum_path, commit_path,
};
use crate::table::DeltaTable;

pub(crate) async fn non_ict_timestamps(
    snapshot: &DeltaSnapshot,
    log_store: &LogStoreRef,
    entries: Vec<ObjectMeta>,
    versions: RangeInclusive<i64>,
) -> DeltaResult<BTreeMap<i64, i64>> {
    let store = log_store.object_store(None);
    let mut timestamps = entries
        .into_iter()
        .filter_map(|meta| {
            let version = parse_commit_version_from_location(&meta.location)?;
            versions
                .contains(&version)
                .then_some((version, meta.last_modified.timestamp_millis()))
        })
        .collect::<BTreeMap<_, _>>();
    if let Some(commits) = &snapshot.load_config().catalog_managed_commits {
        for commit in &commits.commits {
            if versions.contains(&commit.version) {
                let timestamp = match commit.object_meta() {
                    Some(meta) => meta.last_modified.timestamp_millis(),
                    None => store
                        .head(&catalog_managed_commit_path(&commit.file_name))
                        .await?
                        .last_modified
                        .timestamp_millis(),
                };
                timestamps.insert(commit.version, timestamp);
            }
        }
    }
    monotonize_commit_timestamps(timestamps.values_mut())?;
    Ok(timestamps)
}

/// Resolves timestamps for a range of historical commits when the table protocol
/// supports in-commit timestamps (so earlier commits may have authoritative
/// `inCommitTimestamp` values even if later commits disabled the property).
/// Preserves in-commit timestamps and monotonizes only file-mtime timestamps.
pub(crate) async fn resolve_historical_timestamps(
    snapshot: &DeltaSnapshot,
    log_store: &LogStoreRef,
    entries: Vec<ObjectMeta>,
    versions: RangeInclusive<i64>,
) -> DeltaResult<BTreeMap<i64, i64>> {
    let store = log_store.object_store(None);
    let mut commit_files: BTreeMap<i64, (i64, Path)> = entries
        .into_iter()
        .filter_map(|meta| {
            let version = parse_commit_version_from_location(&meta.location)?;
            versions.contains(&version).then_some((
                version,
                (meta.last_modified.timestamp_millis(), meta.location),
            ))
        })
        .collect();
    if let Some(commits) = &snapshot.load_config().catalog_managed_commits {
        for commit in &commits.commits {
            if versions.contains(&commit.version) {
                let path = catalog_managed_commit_path(&commit.file_name);
                let timestamp = match commit.object_meta() {
                    Some(meta) => meta.last_modified.timestamp_millis(),
                    None => store.head(&path).await?.last_modified.timestamp_millis(),
                };
                commit_files.insert(commit.version, (timestamp, path));
            }
        }
    }

    let start = *versions.start();
    let (mut current_protocol, mut current_metadata) = if start > 0 {
        let mut config = snapshot.load_config().clone();
        config.require_files = false;
        let mut base = DeltaTable::new(log_store.clone(), DeltaSnapshotConfig { ..config });
        base.load_version(start).await?;
        let base_snapshot = base.snapshot()?;
        (
            Some(base_snapshot.protocol().clone()),
            Some(base_snapshot.metadata().clone()),
        )
    } else {
        (None, None)
    };

    let mut resolved = Vec::with_capacity(commit_files.len());
    let buffer_size = snapshot.load_config().log_buffer_size.max(1);
    let mut commits = futures::stream::iter(commit_files)
        .map(|(version, (mtime, path))| {
            let store = store.clone();
            async move {
                let bytes = store.get(&path).await?.bytes().await?;
                Ok::<_, DeltaError>((version, mtime, bytes))
            }
        })
        .buffered(buffer_size);
    while let Some((version, mtime, bytes)) = commits.try_next().await? {
        let actions = get_actions(version, &bytes)?;
        if (version == 0 || version > start)
            && let Some((protocol, metadata)) = resolve_effective_protocol_and_metadata(
                current_protocol.as_ref(),
                current_metadata.as_ref(),
                &actions,
            )
        {
            current_protocol = Some(protocol);
            current_metadata = Some(metadata);
        }
        let uses_ict = current_protocol
            .as_ref()
            .zip(current_metadata.as_ref())
            .is_some_and(|(protocol, metadata)| {
                version_uses_in_commit_timestamps(version, protocol, metadata)
            });
        let timestamp = if uses_ict {
            in_commit_timestamp_from_actions(&actions).ok_or_else(|| {
                DeltaError::generic(format!(
                    "commit {version} is missing inCommitTimestamp and object metadata fallback is disallowed"
                ))
            })?
        } else {
            mtime
        };
        resolved.push((version, timestamp, uses_ict));
    }

    let mut previous: Option<i64> = None;
    for (_, timestamp, uses_ict) in &mut resolved {
        if !*uses_ict
            && let Some(prev) = previous
            && *timestamp <= prev
        {
            *timestamp = prev.checked_add(1).ok_or_else(|| {
                DeltaError::generic("Delta commit timestamp exceeds millisecond range")
            })?;
        }
        previous = Some(*timestamp);
    }

    Ok(resolved
        .into_iter()
        .map(|(version, timestamp, _)| (version, timestamp))
        .collect())
}

// SPDX-SnippetBegin
// SPDX-License-Identifier: Apache-2.0
// SPDX-SnippetComment: Credit: https://github.com/delta-io/delta/blob/v4.4.0/spark/src/main/scala/org/apache/spark/sql/delta/DeltaHistoryManager.scala#L682-L701
pub(crate) fn monotonize_commit_timestamps<'a>(
    timestamps: impl IntoIterator<Item = &'a mut i64>,
) -> DeltaResult<()> {
    let mut previous: Option<i64> = None;
    for timestamp in timestamps {
        if let Some(previous) = previous
            && *timestamp <= previous
        {
            *timestamp = previous.checked_add(1).ok_or_else(|| {
                DeltaError::generic("Delta commit timestamp exceeds millisecond range")
            })?;
        }
        previous = Some(*timestamp);
    }
    Ok(())
}
// SPDX-SnippetEnd

pub(crate) fn in_commit_timestamp_from_actions(actions: &[Action]) -> Option<i64> {
    actions.iter().find_map(|action| match action {
        Action::CommitInfo(info) => info.in_commit_timestamp,
        _ => None,
    })
}

pub(crate) fn resolve_effective_protocol_and_metadata(
    current_protocol: Option<&Protocol>,
    current_metadata: Option<&Metadata>,
    actions: &[Action],
) -> Option<(Protocol, Metadata)> {
    let protocol = actions
        .iter()
        .rev()
        .find_map(|action| match action {
            Action::Protocol(protocol) => Some(protocol.clone()),
            _ => None,
        })
        .or_else(|| current_protocol.cloned())?;
    let metadata = actions
        .iter()
        .rev()
        .find_map(|action| match action {
            Action::Metadata(metadata) => Some(metadata.clone()),
            _ => None,
        })
        .or_else(|| current_metadata.cloned())?;
    Some((protocol, metadata))
}

pub(crate) fn version_uses_in_commit_timestamps(
    version: i64,
    protocol: &Protocol,
    metadata: &Metadata,
) -> bool {
    let table_properties = TableProperties::from(metadata.configuration().iter());
    if !protocol.is_in_commit_timestamps_enabled(&table_properties) {
        return false;
    }

    match table_properties.in_commit_timestamp_enablement_version() {
        Some(enablement_version) => version >= enablement_version,
        None => true,
    }
}

pub(crate) fn resolve_commit_timestamp_from_actions(
    version: i64,
    meta: &ObjectMeta,
    current_protocol: Option<&Protocol>,
    current_metadata: Option<&Metadata>,
    actions: &[Action],
) -> DeltaResult<i64> {
    let uses_in_commit_timestamp =
        resolve_effective_protocol_and_metadata(current_protocol, current_metadata, actions)
            .map(|(protocol, metadata)| {
                version_uses_in_commit_timestamps(version, &protocol, &metadata)
            })
            .unwrap_or(false);

    if uses_in_commit_timestamp {
        in_commit_timestamp_from_actions(actions).ok_or_else(|| {
            DeltaError::generic(format!(
                "commit {version} is missing inCommitTimestamp and object metadata fallback is disallowed"
            ))
        })
    } else {
        Ok(meta.last_modified.timestamp_millis())
    }
}

pub(crate) async fn read_version_checksum(
    log_store: &dyn LogStore,
    version: i64,
) -> DeltaResult<Option<VersionChecksum>> {
    let path = checksum_path(version);
    let store = log_store.object_store(None);
    let bytes = match store.get(&path).await {
        Ok(result) => result.bytes().await?,
        Err(object_store::Error::NotFound { .. }) => return Ok(None),
        Err(err) => return Err(err.into()),
    };
    let checksum: VersionChecksum = match serde_json::from_slice(&bytes) {
        Ok(checksum) => checksum,
        Err(err) => {
            log::debug!("ignoring unreadable Delta version checksum at version {version}: {err}");
            return Ok(None);
        }
    };
    if !checksum.validate_invariants() {
        log::debug!(
            "ignoring invalid Delta version checksum at version {version}: \
             num_files={}, table_size_bytes={}, num_metadata={}, num_protocol={}",
            checksum.num_files,
            checksum.table_size_bytes,
            checksum.num_metadata,
            checksum.num_protocol
        );
        return Ok(None);
    }
    Ok(Some(checksum))
}

async fn read_in_commit_timestamp_from_checksum(
    log_store: &dyn LogStore,
    version: i64,
) -> DeltaResult<Option<i64>> {
    Ok(read_version_checksum(log_store, version)
        .await?
        .and_then(|checksum| checksum.in_commit_timestamp_opt))
}

enum CommitJsonLookup {
    Found(Option<i64>),
    NotFound,
}

async fn read_in_commit_timestamp_from_path(
    log_store: &dyn LogStore,
    version: i64,
    path: &Path,
) -> DeltaResult<CommitJsonLookup> {
    let store = log_store.object_store(None);
    let bytes = match store.get(path).await {
        Ok(result) => result.bytes().await?,
        Err(object_store::Error::NotFound { .. }) => return Ok(CommitJsonLookup::NotFound),
        Err(err) => return Err(err.into()),
    };
    let actions = get_actions(version, &bytes)?;
    Ok(CommitJsonLookup::Found(in_commit_timestamp_from_actions(
        &actions,
    )))
}

async fn read_in_commit_timestamp_from_commit_json(
    log_store: &dyn LogStore,
    version: i64,
) -> DeltaResult<Option<i64>> {
    let Some(bytes) = log_store.read_commit_entry(version).await? else {
        return Ok(None);
    };
    let actions = get_actions(version, &bytes)?;
    Ok(in_commit_timestamp_from_actions(&actions))
}

pub(crate) async fn resolve_version_timestamp(
    log_store: &dyn LogStore,
    version: i64,
    cached_timestamp: Option<i64>,
    protocol: &Protocol,
    metadata: &Metadata,
    catalog_managed_commits: Option<&CatalogManagedCommitSet>,
) -> DeltaResult<i64> {
    if let Some(timestamp) = cached_timestamp {
        return Ok(timestamp);
    }

    let catalog_commit = catalog_managed_commits.and_then(|commits| commits.commit_file(version));
    let staged_commit_path = catalog_commit
        .map(|commit| catalog_managed_commit_path(&commit.file_name))
        .filter(|path| *path != commit_path(version));

    if !version_uses_in_commit_timestamps(version, protocol, metadata) {
        if let Some(meta) = catalog_commit.and_then(CatalogManagedCommitFile::object_meta) {
            return Ok(meta.last_modified.timestamp_millis());
        }
        let store = log_store.object_store(None);
        if let Some(staged_path) = staged_commit_path {
            match store.head(&staged_path).await {
                Ok(meta) => return Ok(meta.last_modified.timestamp_millis()),
                Err(object_store::Error::NotFound { .. }) => {}
                Err(err) => return Err(err.into()),
            }
        }
        let commit_uri = commit_path(version);
        let meta = store.head(&commit_uri).await?;
        return Ok(meta.last_modified.timestamp_millis());
    }

    if let Some(timestamp) = catalog_commit.and_then(|commit| commit.in_commit_timestamp) {
        return Ok(timestamp);
    }

    if let Some(staged_path) = staged_commit_path {
        match read_in_commit_timestamp_from_path(log_store, version, &staged_path).await? {
            CommitJsonLookup::Found(Some(timestamp)) => return Ok(timestamp),
            CommitJsonLookup::Found(None) => {
                return Err(DeltaError::generic(format!(
                    "commit {version} requires inCommitTimestamp, but the staged commit JSON `{staged_path}` did not provide one"
                )));
            }
            CommitJsonLookup::NotFound => {
                // Staged commit may have been published and cleaned up concurrently; fall back
                // only to the published commit JSON (never an unratified `.crc` checksum).
                if let Some(timestamp) =
                    read_in_commit_timestamp_from_commit_json(log_store, version).await?
                {
                    return Ok(timestamp);
                }
                return Err(DeltaError::generic(format!(
                    "commit {version} requires inCommitTimestamp, but neither the staged commit `{staged_path}` nor the published commit JSON provided one"
                )));
            }
        }
    }
    if catalog_commit.is_none()
        && let Some(timestamp) = read_in_commit_timestamp_from_checksum(log_store, version).await?
    {
        return Ok(timestamp);
    }
    if let Some(timestamp) = read_in_commit_timestamp_from_commit_json(log_store, version).await? {
        return Ok(timestamp);
    }
    Err(DeltaError::generic(format!(
        "commit {version} requires inCommitTimestamp, but neither the checksum nor the commit JSON provided one"
    )))
}

#[cfg(test)]
#[expect(clippy::unwrap_used)]
mod tests {
    use std::sync::Arc;

    use chrono::DateTime;
    use object_store::memory::InMemory;
    use object_store::path::Path;
    use object_store::{ObjectMeta, ObjectStore, ObjectStoreExt};
    use url::Url;

    use super::*;
    use crate::delta_log::{LogStoreRef, StorageConfig, default_logstore};
    use crate::spec::{CommitInfo, DataType, Metadata, StructField, StructType, TableFeature};

    // SPDX-SnippetBegin
    // SPDX-License-Identifier: Apache-2.0
    // SPDX-SnippetComment: Credit: https://github.com/delta-io/delta/blob/v4.4.0/spark/src/test/scala/org/apache/spark/sql/delta/DeltaTimeTravelSuite.scala#L150-L179
    #[test]
    fn file_timestamps_increase_in_version_order() -> DeltaResult<()> {
        let mut timestamps = [100, 100, 80, 102, 120];
        monotonize_commit_timestamps(&mut timestamps)?;
        assert_eq!(timestamps, [100, 101, 102, 103, 120]);
        Ok(())
    }
    // SPDX-SnippetEnd

    fn test_log_store(store: Arc<dyn ObjectStore>) -> LogStoreRef {
        default_logstore(
            store.clone(),
            store,
            &Url::parse("memory:///").unwrap(),
            &StorageConfig,
        )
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

    fn commit_meta(version: i64, last_modified_millis: i64) -> DeltaResult<ObjectMeta> {
        let last_modified = DateTime::from_timestamp_millis(last_modified_millis)
            .ok_or_else(|| DeltaError::generic("test timestamp must be valid"))?;
        Ok(ObjectMeta {
            location: Path::from(format!("_delta_log/{version:020}.json")),
            last_modified,
            size: 0,
            e_tag: None,
            version: None,
        })
    }

    async fn put_commit(
        store: &Arc<dyn ObjectStore>,
        version: i64,
        actions: &[Action],
    ) -> DeltaResult<()> {
        let mut bytes = Vec::new();
        for (index, action) in actions.iter().enumerate() {
            if index > 0 {
                bytes.push(b'\n');
            }
            serde_json::to_writer(&mut bytes, action)?;
        }
        store.put(&commit_path(version), bytes.into()).await?;
        Ok(())
    }

    async fn put_checksum(
        store: &Arc<dyn ObjectStore>,
        version: i64,
        protocol: &Protocol,
        metadata: &Metadata,
        in_commit_timestamp_opt: Option<i64>,
    ) -> DeltaResult<()> {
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
            .await?;
        Ok(())
    }

    #[test]
    fn resolve_commit_timestamp_from_actions_ignores_pre_enable_ict() -> DeltaResult<()> {
        let protocol = Protocol::new(1, 2, None, None);
        let metadata = test_metadata([]);
        let commit_timestamp = resolve_commit_timestamp_from_actions(
            0,
            &commit_meta(0, 4_567)?,
            Some(&protocol),
            Some(&metadata),
            &[Action::CommitInfo(CommitInfo {
                in_commit_timestamp: Some(123),
                ..Default::default()
            })],
        )?;

        assert_eq!(commit_timestamp, 4_567);
        Ok(())
    }

    #[tokio::test]
    async fn resolve_version_timestamp_ignores_pre_enable_ict_in_checksum_and_commit()
    -> DeltaResult<()> {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let log_store = test_log_store(store.clone());
        let pre_enable_protocol = Protocol::new(1, 2, None, None);
        let pre_enable_metadata = test_metadata([]);
        let enabled_protocol =
            Protocol::new(1, 7, None, Some(vec![TableFeature::InCommitTimestamp]));
        let enabled_metadata = test_metadata([
            ("delta.enableInCommitTimestamps", "true"),
            ("delta.inCommitTimestampEnablementVersion", "2"),
            ("delta.inCommitTimestampEnablementTimestamp", "300"),
        ]);

        put_commit(
            &store,
            0,
            &[Action::CommitInfo(CommitInfo {
                in_commit_timestamp: Some(10_000),
                ..Default::default()
            })],
        )
        .await?;
        put_checksum(
            &store,
            0,
            &pre_enable_protocol,
            &pre_enable_metadata,
            Some(10_000),
        )
        .await?;

        let expected = store
            .head(&commit_path(0))
            .await?
            .last_modified
            .timestamp_millis();
        let resolved = resolve_version_timestamp(
            log_store.as_ref(),
            0,
            None,
            &enabled_protocol,
            &enabled_metadata,
            None,
        )
        .await?;

        assert_eq!(resolved, expected);
        Ok(())
    }

    #[tokio::test]
    async fn uncached_in_commit_timestamp_uses_checksum_without_commit_json() -> DeltaResult<()> {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let log_store = test_log_store(store.clone());
        let protocol = Protocol::new(1, 7, None, Some(vec![TableFeature::InCommitTimestamp]));
        let metadata = test_metadata([("delta.enableInCommitTimestamps", "true")]);
        put_checksum(&store, 1, &protocol, &metadata, Some(123)).await?;

        let timestamp =
            resolve_version_timestamp(log_store.as_ref(), 1, None, &protocol, &metadata, None)
                .await?;
        assert_eq!(timestamp, 123);
        Ok(())
    }

    #[tokio::test]
    async fn uncached_in_commit_timestamp_falls_back_to_commit_json() -> DeltaResult<()> {
        // SPDX-SnippetBegin
        // SPDX-License-Identifier: Apache-2.0
        // SPDX-SnippetComment: Credit: https://github.com/delta-io/delta/blob/88c008d55b38fb8f49a9a80982004cb5b06a2b59/spark/src/test/scala/org/apache/spark/sql/delta/InCommitTimestampSuite.scala
        // Missing CRC or CRC without ICT requires the commit.
        for checksum_present in [false, true] {
            let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
            let log_store = test_log_store(store.clone());
            let protocol = Protocol::new(1, 7, None, Some(vec![TableFeature::InCommitTimestamp]));
            let metadata = test_metadata([("delta.enableInCommitTimestamps", "true")]);
            put_commit(
                &store,
                1,
                &[Action::CommitInfo(CommitInfo {
                    in_commit_timestamp: Some(123),
                    ..Default::default()
                })],
            )
            .await?;
            if checksum_present {
                put_checksum(&store, 1, &protocol, &metadata, None).await?;
            }

            let timestamp =
                resolve_version_timestamp(log_store.as_ref(), 1, None, &protocol, &metadata, None)
                    .await?;
            assert_eq!(timestamp, 123);
        }
        Ok(())
        // SPDX-SnippetEnd
    }

    #[tokio::test]
    async fn uncached_timestamp_requires_authoritative_source() -> DeltaResult<()> {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let log_store = test_log_store(store.clone());
        let legacy_protocol = Protocol::new(1, 2, None, None);
        let legacy_metadata = test_metadata([]);
        assert!(matches!(
            resolve_version_timestamp(
                log_store.as_ref(),
                1,
                None,
                &legacy_protocol,
                &legacy_metadata,
                None,
            )
            .await,
            Err(DeltaError::ObjectStore(
                object_store::Error::NotFound { .. }
            ))
        ));

        let protocol = Protocol::new(1, 7, None, Some(vec![TableFeature::InCommitTimestamp]));
        let metadata = test_metadata([("delta.enableInCommitTimestamps", "true")]);
        for commit_present in [false, true] {
            if commit_present {
                // A real object mtime must not substitute for missing ICT.
                put_commit(&store, 1, &[Action::CommitInfo(CommitInfo::default())]).await?;
                put_checksum(&store, 1, &protocol, &metadata, None).await?;
            }
            let error =
                resolve_version_timestamp(log_store.as_ref(), 1, None, &protocol, &metadata, None)
                    .await
                    .unwrap_err();
            assert!(matches!(error, DeltaError::Generic(message) if message ==
                "commit 1 requires inCommitTimestamp, but neither the checksum nor the commit JSON provided one"));
        }
        Ok(())
    }

    #[tokio::test]
    async fn uncached_in_commit_timestamp_ignores_corrupt_or_invalid_checksum() -> DeltaResult<()> {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let log_store = test_log_store(store.clone());
        let protocol = Protocol::new(1, 7, None, Some(vec![TableFeature::InCommitTimestamp]));
        let metadata = test_metadata([("delta.enableInCommitTimestamps", "true")]);
        put_commit(
            &store,
            1,
            &[Action::CommitInfo(CommitInfo {
                in_commit_timestamp: Some(456),
                ..Default::default()
            })],
        )
        .await?;

        // Corrupt JSON checksum must fall back to the authoritative commit JSON.
        store
            .put(&checksum_path(1), b"{corrupt_json".as_slice().into())
            .await?;
        assert!(
            read_version_checksum(log_store.as_ref(), 1)
                .await?
                .is_none()
        );
        assert_eq!(
            resolve_version_timestamp(log_store.as_ref(), 1, None, &protocol, &metadata, None)
                .await?,
            456
        );

        // Structurally invalid checksum counts must also be ignored.
        let invalid = VersionChecksum {
            txn_id: None,
            table_size_bytes: 0,
            num_files: 0,
            num_deleted_records_opt: None,
            num_deletion_vectors_opt: None,
            num_metadata: 0,
            num_protocol: 1,
            in_commit_timestamp_opt: Some(999),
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
                &checksum_path(1),
                serde_json::to_vec(&invalid).unwrap().into(),
            )
            .await?;
        assert!(
            read_version_checksum(log_store.as_ref(), 1)
                .await?
                .is_none()
        );
        assert_eq!(
            resolve_version_timestamp(log_store.as_ref(), 1, None, &protocol, &metadata, None)
                .await?,
            456
        );
        Ok(())
    }

    #[test]
    fn version_uses_in_commit_timestamps_honors_enablement_boundary() {
        let protocol = Protocol::new(1, 7, None, Some(vec![TableFeature::InCommitTimestamp]));
        let metadata = test_metadata([
            ("delta.enableInCommitTimestamps", "true"),
            ("delta.inCommitTimestampEnablementVersion", "2"),
            ("delta.inCommitTimestampEnablementTimestamp", "300"),
        ]);

        assert!(!version_uses_in_commit_timestamps(1, &protocol, &metadata));
        assert!(version_uses_in_commit_timestamps(2, &protocol, &metadata));
    }
}
