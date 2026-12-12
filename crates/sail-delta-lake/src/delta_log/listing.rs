// SPDX-License-Identifier: Apache-2.0

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use futures::TryStreamExt;
use object_store::path::Path;
use object_store::{Error as ObjectStoreError, ObjectMeta, ObjectStore, ObjectStoreExt};

use super::LogStore;
use crate::spec::{
    CheckpointFileKind, DELTA_LOG_DIR, DeltaError, DeltaResult, LastCheckpointHint,
    delta_log_prefix_path, delta_log_root_path, is_uuid_checkpoint_filename, last_checkpoint_path,
    parse_checkpoint_filename, parse_checkpoint_version, parse_checksum_version,
    parse_commit_version, parse_compacted_json_versions,
};

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
enum CheckpointIdentity {
    Classic,
    MultiPart { parts: u64 },
    Uuid { filename: String },
}

impl CheckpointIdentity {
    fn part_count(&self) -> u64 {
        match self {
            Self::Classic | Self::Uuid { .. } => 1,
            Self::MultiPart { parts } => *parts,
        }
    }
}

#[derive(Debug, Clone)]
pub(crate) struct CheckpointFileSet {
    version: i64,
    identity: CheckpointIdentity,
    files: Vec<ObjectMeta>,
}

impl CheckpointFileSet {
    pub(crate) fn version(&self) -> i64 {
        self.version
    }

    #[cfg(test)]
    pub(crate) fn files(&self) -> &[ObjectMeta] {
        &self.files
    }

    pub(crate) fn into_files(self) -> Vec<ObjectMeta> {
        self.files
    }

    pub(crate) fn is_multi_part(&self) -> bool {
        matches!(self.identity, CheckpointIdentity::MultiPart { .. })
    }

    pub(crate) fn contains_location(&self, location: &Path) -> bool {
        self.files.iter().any(|file| file.location == *location)
    }
}

/// Groups checkpoint files into complete checkpoint instances. The returned sets are ordered by
/// version and then by checkpoint preference at one version: classic, multi-part (with larger part
/// counts last), and UUID-named V2.
pub(crate) fn complete_checkpoint_file_sets(
    checkpoint_files: impl IntoIterator<Item = ObjectMeta>,
) -> Vec<CheckpointFileSet> {
    let mut grouped_files: BTreeMap<(i64, CheckpointIdentity), BTreeMap<u64, ObjectMeta>> =
        BTreeMap::new();

    for file in checkpoint_files {
        if file.size == 0 {
            continue;
        }
        let Some(filename) = file.location.filename() else {
            continue;
        };
        let Some(parsed) = parse_checkpoint_filename(filename) else {
            continue;
        };
        let (identity, part) = match parsed.kind {
            CheckpointFileKind::Classic => (CheckpointIdentity::Classic, 1),
            CheckpointFileKind::MultiPart { part, parts } => {
                (CheckpointIdentity::MultiPart { parts }, part)
            }
            CheckpointFileKind::Uuid { .. } => (
                CheckpointIdentity::Uuid {
                    filename: filename.to_string(),
                },
                1,
            ),
        };
        grouped_files
            .entry((parsed.version, identity))
            .or_default()
            .insert(part, file);
    }

    grouped_files
        .into_iter()
        .filter_map(|((version, identity), parts)| {
            let expected_parts = identity.part_count();
            let actual_parts = u64::try_from(parts.len()).ok()?;
            if actual_parts != expected_parts || !parts.keys().copied().eq(1..=expected_parts) {
                return None;
            }
            Some(CheckpointFileSet {
                version,
                identity,
                files: parts.into_values().collect(),
            })
        })
        .collect()
}

fn delta_log_top_level_filename(location: &Path) -> Option<&str> {
    let log_root = delta_log_root_path();
    let relative = location
        .as_ref()
        .strip_prefix(log_root.as_ref())?
        .strip_prefix('/')?;
    (!relative.is_empty() && !relative.contains('/')).then_some(relative)
}

pub(crate) fn parse_checksum_version_from_location(location: &Path) -> Option<i64> {
    delta_log_top_level_filename(location).and_then(parse_checksum_version)
}

pub(crate) fn parse_commit_version_from_location(location: &Path) -> Option<i64> {
    delta_log_top_level_filename(location).and_then(parse_commit_version)
}

pub(crate) fn parse_checkpoint_version_from_location(location: &Path) -> Option<i64> {
    delta_log_top_level_filename(location).and_then(parse_checkpoint_version)
}

pub(crate) fn parse_compacted_json_versions_from_location(location: &Path) -> Option<(i64, i64)> {
    delta_log_top_level_filename(location).and_then(parse_compacted_json_versions)
}

pub(crate) async fn read_last_checkpoint_hint_from_store(
    store: Arc<dyn ObjectStore>,
) -> Option<LastCheckpointHint> {
    let bytes = store
        .get(&last_checkpoint_path())
        .await
        .ok()?
        .bytes()
        .await
        .ok()?;
    serde_json::from_slice(&bytes).ok()
}

pub(crate) async fn read_last_checkpoint_version_from_store(
    store: Arc<dyn ObjectStore>,
) -> Option<i64> {
    read_last_checkpoint_hint_from_store(store)
        .await
        .map(|hint| hint.version)
}

pub(crate) fn v2_checkpoint_path_from_hint(hint: &LastCheckpointHint) -> DeltaResult<Option<Path>> {
    let Some(v2_checkpoint) = &hint.v2_checkpoint else {
        return Ok(None);
    };
    let path = v2_checkpoint.path.trim_start_matches('/');
    let filename = path
        .strip_prefix(&format!("{DELTA_LOG_DIR}/"))
        .unwrap_or(path);
    if filename.is_empty() || filename.contains('/') || !is_uuid_checkpoint_filename(filename) {
        return Err(DeltaError::generic(format!(
            "_last_checkpoint contains an invalid V2 checkpoint path: {}",
            v2_checkpoint.path
        )));
    }
    let location = Path::from(format!("{DELTA_LOG_DIR}/{filename}"));
    if parse_checkpoint_version_from_location(&location) != Some(hint.version) {
        return Err(DeltaError::generic(format!(
            "_last_checkpoint V2 path {} does not match checkpoint version {}",
            v2_checkpoint.path, hint.version
        )));
    }
    Ok(Some(location))
}

pub(crate) async fn list_delta_log_entries_from(
    store: Arc<dyn ObjectStore>,
    offset_version: i64,
) -> DeltaResult<Vec<ObjectMeta>> {
    // `delta_log_prefix_path(version)` is a prefix, not a concrete filename, so
    // files for `version` still compare greater than the offset.
    let log_path = delta_log_root_path();
    let offset = delta_log_prefix_path(offset_version);
    let entries = match store
        .list_with_offset(Some(&log_path), &offset)
        .try_collect::<Vec<_>>()
        .await
    {
        Ok(entries) => entries,
        Err(ObjectStoreError::NotSupported { .. } | ObjectStoreError::NotImplemented { .. }) => {
            match store.list_with_delimiter(Some(&log_path)).await {
                Ok(result) => result.objects,
                Err(
                    ObjectStoreError::NotSupported { .. } | ObjectStoreError::NotImplemented { .. },
                ) => store.list(Some(&log_path)).try_collect::<Vec<_>>().await?,
                Err(err) => return Err(err.into()),
            }
        }
        Err(err) => return Err(err.into()),
    };
    Ok(entries
        .into_iter()
        .filter(|meta| {
            meta.location.as_ref() > offset.as_ref()
                && delta_log_top_level_filename(&meta.location).is_some()
        })
        .collect())
}

pub(crate) async fn latest_version_from_listing(
    store: Arc<dyn ObjectStore>,
) -> DeltaResult<Option<i64>> {
    let offset_version = read_last_checkpoint_version_from_store(store.clone())
        .await
        .map(|v| v.saturating_sub(1))
        .unwrap_or(0);
    let entries = list_delta_log_entries_from(store.clone(), offset_version).await?;
    let latest_version = latest_version_from_entries(&entries);
    if latest_version.is_none() && offset_version > 0 {
        let entries = list_delta_log_entries_from(store, 0).await?;
        return Ok(latest_version_from_entries(&entries));
    }
    Ok(latest_version)
}

pub(crate) fn latest_version_from_entries(entries: &[ObjectMeta]) -> Option<i64> {
    let mut max_version: Option<i64> = None;
    let mut checkpoint_files = Vec::new();
    for meta in entries {
        if parse_checkpoint_version_from_location(&meta.location).is_some() {
            checkpoint_files.push(meta.clone());
            continue;
        }
        if let Some(version) = parse_commit_version_from_location(&meta.location).or_else(|| {
            parse_compacted_json_versions_from_location(&meta.location).map(|(_, end)| end)
        }) {
            max_version = Some(max_version.map_or(version, |curr| curr.max(version)));
        }
    }
    if let Some(checkpoint) = complete_checkpoint_file_sets(checkpoint_files).last() {
        let version = checkpoint.version();
        max_version = Some(max_version.map_or(version, |current| current.max(version)));
    }
    max_version
}

/// Returns `Ok(true)` if the table has no replayable versions strictly after `base_version`,
/// or if every version in `(base_version + 1)..=latest_version` has a `.json` commit file
/// readable by `WinningCommitSummary::try_new`.
///
/// Returns `Ok(false)` if `latest_version > base_version` and at least one commit `.json`
/// file in `(base_version + 1)..=latest_version` is missing (e.g. non-atomic checkpoint cleanup
/// deleted `v1.json` before `v0.json`, or a compaction replaced individual `.json` files).
pub(crate) async fn has_contiguous_commit_entries_after(
    log_store: &dyn LogStore,
    base_version: i64,
) -> DeltaResult<bool> {
    let store = log_store.object_store(None);
    let Some(latest_version) = latest_version_from_listing(store.clone()).await? else {
        return Ok(true);
    };
    if latest_version <= base_version {
        return Ok(true);
    }
    let Some(start_version) = base_version.checked_add(1) else {
        return Ok(true);
    };
    if start_version < 0 {
        return Ok(false);
    }
    let entries = list_delta_log_entries_from(store, start_version).await?;
    let latest_version =
        latest_version.max(latest_version_from_entries(&entries).unwrap_or(latest_version));
    let Some(expected) = latest_version
        .checked_sub(base_version)
        .and_then(|diff| usize::try_from(diff).ok())
    else {
        return Ok(false);
    };
    let mut commit_versions = BTreeSet::new();
    for meta in &entries {
        if let Some(v) = parse_commit_version_from_location(&meta.location)
            && v >= start_version
            && v <= latest_version
        {
            commit_versions.insert(v);
        }
    }
    Ok(commit_versions.len() == expected)
}

#[cfg(test)]
#[expect(clippy::unwrap_used)]
mod tests {
    use object_store::memory::InMemory;

    use super::*;

    #[tokio::test]
    async fn latest_version_from_listing_works_without_last_checkpoint_hint() {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let sidecar = Path::from(
            "_delta_log/_sidecars/00000000000000000042.checkpoint.0000000001.0000000001.uuid.parquet",
        );
        store
            .put(&sidecar, b"sidecar".to_vec().into())
            .await
            .unwrap();
        store
            .put(
                &Path::from("_delta_log/00000000000000000007.json"),
                b"{}".to_vec().into(),
            )
            .await
            .unwrap();

        assert_eq!(parse_checkpoint_version_from_location(&sidecar), None);
        assert_eq!(
            latest_version_from_listing(store.clone()).await.unwrap(),
            Some(7)
        );
        let entries = list_delta_log_entries_from(store, 0).await.unwrap();
        assert_eq!(entries.len(), 1);
    }

    #[tokio::test]
    async fn latest_version_from_listing_uses_checkpoint_when_commits_are_pruned() {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let hint = serde_json::to_vec(&LastCheckpointHint {
            version: 20,
            ..Default::default()
        })
        .unwrap();

        store
            .put(&Path::from("_delta_log/_last_checkpoint"), hint.into())
            .await
            .unwrap();
        store
            .put(
                &Path::from("_delta_log/00000000000000000020.checkpoint.parquet"),
                b"parquet".to_vec().into(),
            )
            .await
            .unwrap();

        assert_eq!(latest_version_from_listing(store).await.unwrap(), Some(20));
    }

    #[tokio::test]
    async fn latest_version_from_listing_finds_commits_newer_than_last_checkpoint() {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let hint = serde_json::to_vec(&LastCheckpointHint {
            version: 20,
            ..Default::default()
        })
        .unwrap();

        store
            .put(&Path::from("_delta_log/_last_checkpoint"), hint.into())
            .await
            .unwrap();
        store
            .put(
                &Path::from("_delta_log/00000000000000000020.checkpoint.parquet"),
                b"parquet".to_vec().into(),
            )
            .await
            .unwrap();
        store
            .put(
                &Path::from("_delta_log/00000000000000000021.json"),
                b"{}".to_vec().into(),
            )
            .await
            .unwrap();

        assert_eq!(latest_version_from_listing(store).await.unwrap(), Some(21));
    }

    #[tokio::test]
    async fn latest_version_from_listing_uses_complete_multi_part_checkpoint() {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let hint = serde_json::to_vec(&LastCheckpointHint {
            version: 20,
            parts: Some(3),
            ..Default::default()
        })
        .unwrap();
        store
            .put(&Path::from("_delta_log/_last_checkpoint"), hint.into())
            .await
            .unwrap();
        for part in 1..=3 {
            store
                .put(
                    &Path::from(format!(
                        "_delta_log/00000000000000000020.checkpoint.{part:010}.0000000003.parquet"
                    )),
                    format!("part {part}").into_bytes().into(),
                )
                .await
                .unwrap();
        }

        assert_eq!(latest_version_from_listing(store).await.unwrap(), Some(20));
    }

    #[tokio::test]
    async fn latest_version_from_listing_ignores_incomplete_multi_part_checkpoint() {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let hint = serde_json::to_vec(&LastCheckpointHint {
            version: 20,
            parts: Some(3),
            ..Default::default()
        })
        .unwrap();
        store
            .put(&Path::from("_delta_log/_last_checkpoint"), hint.into())
            .await
            .unwrap();
        for part in [1, 3] {
            store
                .put(
                    &Path::from(format!(
                        "_delta_log/00000000000000000020.checkpoint.{part:010}.0000000003.parquet"
                    )),
                    format!("part {part}").into_bytes().into(),
                )
                .await
                .unwrap();
        }

        assert_eq!(latest_version_from_listing(store).await.unwrap(), None);
    }

    #[tokio::test]
    async fn latest_version_from_listing_falls_back_past_incomplete_multi_part_checkpoint() {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let hint = serde_json::to_vec(&LastCheckpointHint {
            version: 20,
            parts: Some(3),
            ..Default::default()
        })
        .unwrap();
        store
            .put(&Path::from("_delta_log/_last_checkpoint"), hint.into())
            .await
            .unwrap();
        store
            .put(
                &Path::from("_delta_log/00000000000000000010.checkpoint.parquet"),
                b"checkpoint".to_vec().into(),
            )
            .await
            .unwrap();
        for part in [1, 3] {
            store
                .put(
                    &Path::from(format!(
                        "_delta_log/00000000000000000020.checkpoint.{part:010}.0000000003.parquet"
                    )),
                    format!("part {part}").into_bytes().into(),
                )
                .await
                .unwrap();
        }

        assert_eq!(latest_version_from_listing(store).await.unwrap(), Some(10));
    }

    #[tokio::test]
    async fn list_delta_log_entries_from_keeps_empty_results_empty() {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        store
            .put(
                &Path::from("_delta_log/00000000000000000020.checkpoint.parquet"),
                b"parquet".to_vec().into(),
            )
            .await
            .unwrap();

        let entries = list_delta_log_entries_from(store, 21).await.unwrap();
        assert!(entries.is_empty());
    }

    #[tokio::test]
    async fn has_contiguous_commit_entries_after_handles_gaps_and_auxiliary_files() {
        use url::Url;

        use crate::delta_log::{StorageConfig, default_logstore};

        let make_log_store = |store: Arc<dyn ObjectStore>| {
            default_logstore(
                store.clone(),
                store,
                &Url::parse("memory:///").unwrap(),
                &StorageConfig,
            )
        };

        // 1. No newer commits after v0.
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        store
            .put(
                &Path::from("_delta_log/00000000000000000000.json"),
                b"{}".to_vec().into(),
            )
            .await
            .unwrap();
        let log_store = make_log_store(store.clone());
        assert!(
            has_contiguous_commit_entries_after(log_store.as_ref(), 0)
                .await
                .unwrap()
        );

        // 2. Contiguous commits 1..=3 after v0.
        for v in 1..=3 {
            store
                .put(
                    &Path::from(format!("_delta_log/{v:020}.json")),
                    b"{}".to_vec().into(),
                )
                .await
                .unwrap();
        }
        assert!(
            has_contiguous_commit_entries_after(log_store.as_ref(), 0)
                .await
                .unwrap()
        );

        // 3. Gap at v1 with v2 checkpoint present.
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        store
            .put(
                &Path::from("_delta_log/00000000000000000000.json"),
                b"{}".to_vec().into(),
            )
            .await
            .unwrap();
        store
            .put(
                &Path::from("_delta_log/00000000000000000002.checkpoint.parquet"),
                b"parquet".to_vec().into(),
            )
            .await
            .unwrap();
        store
            .put(
                &Path::from("_delta_log/00000000000000000002.json"),
                b"{}".to_vec().into(),
            )
            .await
            .unwrap();
        let log_store = make_log_store(store);
        assert!(
            !has_contiguous_commit_entries_after(log_store.as_ref(), 0)
                .await
                .unwrap()
        );

        // 4. Stray .crc files only after v0 must be ignored.
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        store
            .put(
                &Path::from("_delta_log/00000000000000000000.json"),
                b"{}".to_vec().into(),
            )
            .await
            .unwrap();
        store
            .put(
                &Path::from("_delta_log/00000000000000000001.crc"),
                b"{}".to_vec().into(),
            )
            .await
            .unwrap();
        store
            .put(
                &Path::from("_delta_log/00000000000000000002.crc"),
                b"{}".to_vec().into(),
            )
            .await
            .unwrap();
        let log_store = make_log_store(store);
        assert!(
            has_contiguous_commit_entries_after(log_store.as_ref(), 0)
                .await
                .unwrap()
        );

        // 5. Incomplete multi-part checkpoint only after v0 must be ignored.
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        store
            .put(
                &Path::from("_delta_log/00000000000000000000.json"),
                b"{}".to_vec().into(),
            )
            .await
            .unwrap();
        store
            .put(
                &Path::from(
                    "_delta_log/00000000000000000002.checkpoint.0000000001.0000000002.parquet",
                ),
                b"part1".to_vec().into(),
            )
            .await
            .unwrap();
        let log_store = make_log_store(store);
        assert!(
            has_contiguous_commit_entries_after(log_store.as_ref(), 0)
                .await
                .unwrap()
        );

        // 6. Compaction file without individual .json commit files.
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        store
            .put(
                &Path::from("_delta_log/00000000000000000000.json"),
                b"{}".to_vec().into(),
            )
            .await
            .unwrap();
        store
            .put(
                &Path::from("_delta_log/00000000000000000001.00000000000000000002.compacted.json"),
                b"{}".to_vec().into(),
            )
            .await
            .unwrap();
        let log_store = make_log_store(store);
        assert!(
            !has_contiguous_commit_entries_after(log_store.as_ref(), 0)
                .await
                .unwrap()
        );

        // 7. Compaction file starting at base_version (`0000.0002.compacted.json`) without
        // individual `.json` commit files must not be missed by the offset listing.
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        store
            .put(
                &Path::from("_delta_log/00000000000000000000.json"),
                b"{}".to_vec().into(),
            )
            .await
            .unwrap();
        store
            .put(
                &Path::from("_delta_log/00000000000000000000.00000000000000000002.compacted.json"),
                b"{}".to_vec().into(),
            )
            .await
            .unwrap();
        let log_store = make_log_store(store.clone());
        assert!(
            !has_contiguous_commit_entries_after(log_store.as_ref(), 0)
                .await
                .unwrap()
        );

        // 8. Same compaction file with `0001.json` present and `0002.json` absent.
        store
            .put(
                &Path::from("_delta_log/00000000000000000001.json"),
                b"{}".to_vec().into(),
            )
            .await
            .unwrap();
        assert!(
            !has_contiguous_commit_entries_after(log_store.as_ref(), 0)
                .await
                .unwrap()
        );

        // 9. Negative and extreme `base_version` values must not overflow or panic.
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let log_store = make_log_store(store.clone());
        assert!(
            has_contiguous_commit_entries_after(log_store.as_ref(), -1)
                .await
                .unwrap()
        );
        assert!(
            has_contiguous_commit_entries_after(log_store.as_ref(), i64::MIN)
                .await
                .unwrap()
        );
        store
            .put(
                &Path::from("_delta_log/00000000000000000000.json"),
                b"{}".to_vec().into(),
            )
            .await
            .unwrap();
        assert!(
            has_contiguous_commit_entries_after(log_store.as_ref(), -1)
                .await
                .unwrap()
        );
        assert!(
            !has_contiguous_commit_entries_after(log_store.as_ref(), -2)
                .await
                .unwrap()
        );
        assert!(
            !has_contiguous_commit_entries_after(log_store.as_ref(), i64::MIN)
                .await
                .unwrap()
        );
        assert!(
            has_contiguous_commit_entries_after(log_store.as_ref(), i64::MAX)
                .await
                .unwrap()
        );

        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        store
            .put(
                &Path::from("_delta_log/00000000000000000001.json"),
                b"{}".to_vec().into(),
            )
            .await
            .unwrap();
        let log_store = make_log_store(store);
        assert!(
            !has_contiguous_commit_entries_after(log_store.as_ref(), -1)
                .await
                .unwrap()
        );
    }
}
