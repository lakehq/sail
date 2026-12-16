// SPDX-License-Identifier: Apache-2.0

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};

use datafusion::common::{Result, exec_err};
use futures::{StreamExt, TryStreamExt, stream};
use object_store::path::Path;
use object_store::{ObjectMeta, ObjectStore, ObjectStoreExt};
use serde::{Deserialize, Serialize};
use url::Url;

use super::{action_path, relative_path};
use crate::deletion_vector::resolve_dv_absolute_path;
use crate::delta_log::{
    LogStoreRef, complete_checkpoint_file_sets, get_actions, in_commit_timestamp_from_actions,
    list_delta_log_entries_from, non_ict_timestamps, parse_checkpoint_version_from_location,
    parse_checksum_version_from_location, parse_commit_version_from_location,
    read_version_checksum, resolve_effective_protocol_and_metadata, resolve_historical_timestamps,
    resolve_historical_timestamps_from_state, resolve_historical_timestamps_with_prior,
    resolve_version_timestamp, version_uses_in_commit_timestamps,
};
use crate::snapshot::DeltaSnapshot;
use crate::spec::{
    Action, DELTA_LOG_DIR, DeltaError, DeltaResult, Metadata, Protocol, StorageType, TableFeature,
    delta_log_root_path,
};
use crate::table::{DeltaTable, earliest_searchable_version};

const INSUFFICIENT_HISTORY: &str = "[DELTA_CANNOT_VACUUM_LITE] VACUUM LITE cannot delete all eligible files as some files are not referenced by the Delta log. Please run VACUUM FULL.";

// SPDX-SnippetBegin
// SPDX-License-Identifier: Apache-2.0
// SPDX-SnippetComment: Credit: https://github.com/delta-io/delta/blob/b4199811353b4205e5ab1c6b095d086601bd74e8/spark/src/main/scala/org/apache/spark/sql/delta/commands/VacuumCommand.scala#L1254-L1297
#[derive(Debug, Default, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct LastVacuumInfo {
    #[serde(skip_serializing_if = "Option::is_none")]
    latest_commit_version_outside_of_retention_window: Option<i64>,
}

impl LastVacuumInfo {
    fn path() -> Path {
        delta_log_root_path().join("_last_vacuum_info")
    }

    async fn read(store: &dyn ObjectStore) -> Result<Option<i64>> {
        let bytes = match store.get(&Self::path()).await {
            Ok(result) => result.bytes().await?,
            Err(object_store::Error::NotFound { .. }) => return Ok(None),
            Err(err) => return Err(err.into()),
        };
        // A corrupt marker cannot certify coverage of any missing history.
        Ok(serde_json::from_slice::<Self>(&bytes)
            .ok()
            .and_then(|info| info.latest_commit_version_outside_of_retention_window))
    }

    #[cfg(test)]
    pub(super) fn latest_version(&self) -> Option<i64> {
        self.latest_commit_version_outside_of_retention_window
    }

    pub(super) async fn persist(&self, store: &dyn ObjectStore, root: &Url) -> DeltaResult<()> {
        // Hadoop's local filesystem verifies this sidecar when Spark reads the marker.
        // The object store writes raw bytes, so an old checksum would invalidate our update.
        if root.scheme() == "file" {
            let checksum = delta_log_root_path().join("._last_vacuum_info.crc");
            match store.get_range(&checksum, 0..4).await {
                Ok(header) if header.as_ref() == b"crc\0" => store.delete(&checksum).await?,
                Ok(_) | Err(object_store::Error::NotFound { .. }) => {}
                Err(err) => return Err(err.into()),
            }
        }
        store
            .put(&Self::path(), serde_json::to_vec(self)?.into())
            .await?;
        Ok(())
    }
}
// SPDX-SnippetEnd

pub(super) async fn discover(
    snapshot: &DeltaSnapshot,
    log_store: &LogStoreRef,
    cutoff: i64,
    protected: &HashSet<Path>,
) -> Result<(HashMap<Path, u64>, LastVacuumInfo)> {
    // SPDX-SnippetBegin
    // SPDX-License-Identifier: Apache-2.0
    // SPDX-SnippetComment: Credit: https://github.com/delta-io/delta/blob/b4199811353b4205e5ab1c6b095d086601bd74e8/spark/src/main/scala/org/apache/spark/sql/delta/commands/VacuumCommand.scala#L444-L499
    let store = log_store.object_store(None);
    let latest = snapshot.version();
    let previous = LastVacuumInfo::read(store.as_ref())
        .await?
        .filter(|version| (0..=latest).contains(version));
    let preserved = LastVacuumInfo {
        latest_commit_version_outside_of_retention_window: previous,
    };
    let entries = list_delta_log_entries_from(store, 0).await?;
    let commit_versions: BTreeSet<i64> = entries
        .iter()
        .filter_map(|meta| {
            let version = parse_commit_version_from_location(&meta.location)?;
            (version <= latest).then_some(version)
        })
        .collect();
    if commit_versions.is_empty() {
        return exec_err!("{INSUFFICIENT_HISTORY}");
    }
    let anchor = previous.unwrap_or(0);
    let Some(end) = find_latest_commit_outside_retention(
        snapshot,
        log_store,
        entries,
        &commit_versions,
        anchor,
        cutoff,
    )
    .await?
    else {
        return Ok((HashMap::new(), preserved));
    };
    // Checkpoints can reconstruct the live snapshot without historical removes or CDC actions.
    // Require the last progress commit (or version zero) and every commit through our snapshot.
    if !commit_versions.range(anchor..).copied().eq(anchor..=latest) {
        return exec_err!("{INSUFFICIENT_HISTORY}");
    }
    let start = previous.map_or(0, |v| v.saturating_add(1).min(latest));
    if start > end {
        return Ok((HashMap::new(), preserved));
    }
    let mut commits = stream::iter(start..=end)
        .map(|version| async move {
            let bytes = log_store
                .read_commit_entry(version)
                .await?
                .ok_or_else(|| DeltaError::generic(INSUFFICIENT_HISTORY))?;
            Ok::<_, DeltaError>((version, get_actions(version, &bytes)?))
        })
        .buffered(snapshot.load_config().log_buffer_size.max(1));
    // SPDX-SnippetEnd
    let root = snapshot.table_url();
    let mut files = HashMap::new();
    let mut earliest_deferred: Option<i64> = None;
    // SPDX-SnippetBegin
    // SPDX-License-Identifier: Apache-2.0
    // SPDX-SnippetComment: Credit: https://github.com/delta-io/delta/blob/b4199811353b4205e5ab1c6b095d086601bd74e8/spark/src/main/scala/org/apache/spark/sql/delta/commands/VacuumCommand.scala#L863-L917
    while let Some((version, actions)) = commits.try_next().await? {
        for action in actions {
            match action {
                Action::Remove(remove) => {
                    let timestamp = remove.deletion_timestamp.unwrap_or(0);
                    if let Some(dv) = &remove.deletion_vector
                        && dv.storage_type == StorageType::UuidRelativePath
                        && let Some(url) = resolve_dv_absolute_path(root, dv)?
                        && let Some(path) = relative_path(root, &url)?
                        && is_vacuum_lite_path(&path)
                    {
                        if timestamp >= cutoff {
                            earliest_deferred.get_or_insert(version);
                        }
                        record(&mut files, path, timestamp, i64::from(dv.size_in_bytes));
                    }
                    if let Some(path) = action_path(root, &remove.path)?
                        && is_vacuum_lite_path(&path)
                    {
                        if timestamp >= cutoff {
                            earliest_deferred.get_or_insert(version);
                        }
                        record(&mut files, path, timestamp, remove.size.unwrap_or(0));
                    }
                }
                Action::Cdc(cdc) => {
                    if let Some(path) = action_path(root, &cdc.path)?
                        && is_vacuum_lite_path(&path)
                    {
                        record(&mut files, path, 0, cdc.size);
                    }
                }
                _ => {}
            }
        }
    }
    // SPDX-SnippetEnd
    let files = files
        .into_iter()
        .filter(|(path, (timestamp, _))| *timestamp < cutoff && !protected.contains(path))
        .map(|(path, (_, size))| Ok((path, u64::try_from(size).map_err(DeltaError::generic_err)?)))
        .collect::<Result<HashMap<_, _>>>()?;
    let completed = match earliest_deferred {
        Some(version) => (version > 0).then_some(version - 1),
        None => Some(end),
    };
    Ok((
        files,
        LastVacuumInfo {
            latest_commit_version_outside_of_retention_window: previous.max(completed),
        },
    ))
}

async fn find_latest_commit_outside_retention(
    snapshot: &DeltaSnapshot,
    log_store: &LogStoreRef,
    entries: Vec<ObjectMeta>,
    commit_versions: &BTreeSet<i64>,
    anchor: i64,
    cutoff: i64,
) -> Result<Option<i64>> {
    let latest = snapshot.version();
    let ict_enabled_now = snapshot.in_commit_timestamps_enabled();
    let ict_enablement = if ict_enabled_now {
        match (
            snapshot
                .table_properties()
                .in_commit_timestamp_enablement_version(),
            snapshot
                .table_properties()
                .in_commit_timestamp_enablement_timestamp(),
        ) {
            (Some(version), Some(timestamp)) => Some((version, timestamp)),
            (None, None) => None,
            _ => {
                return Err(DeltaError::generic(
                    "Both delta.inCommitTimestampEnablementVersion and delta.inCommitTimestampEnablementTimestamp must be present or absent together",
                )
                .into());
            }
        }
    } else {
        None
    };

    if ict_enabled_now && ict_enablement.is_none_or(|(_, timestamp)| cutoff >= timestamp) {
        let ict_floor = ict_enablement.map_or(0, |(version, _)| version);
        if let Some((version, _)) = ict_enablement
            && version >= anchor
            && version <= latest
            && !commit_versions.contains(&version)
        {
            return exec_err!("{INSUFFICIENT_HISTORY}");
        }
        let search_floor = ict_floor.max(anchor);
        let versions: Vec<i64> = commit_versions
            .range(search_floor..=latest)
            .copied()
            .collect();
        return binary_search_ict_versions(snapshot, log_store, &versions, cutoff).await;
    }

    if !snapshot
        .protocol()
        .supports_writer_feature(&TableFeature::InCommitTimestamp)
    {
        let timestamps = non_ict_timestamps(snapshot, log_store, entries, 0..=latest).await?;
        return Ok(latest_version_at_or_before(&timestamps, cutoff));
    }

    let max_version = match ict_enablement {
        Some((version, _)) => version - 1,
        None => latest,
    };
    if max_version < anchor || commit_versions.range(..=max_version).next().is_none() {
        return Ok(None);
    }

    let Some(earliest) = earliest_searchable_version(&entries, None, latest) else {
        return exec_err!("{INSUFFICIENT_HISTORY}");
    };
    let anchor_contiguous = commit_versions
        .range(anchor..=max_version)
        .copied()
        .eq(anchor..=max_version);
    if earliest <= anchor || anchor_contiguous {
        let base_start = earliest.min(anchor);
        let prior =
            resolve_prior_state_before(snapshot, log_store, &entries, commit_versions, base_start)
                .await?;
        let timestamps = if base_start == 0 {
            resolve_historical_timestamps_from_state(
                snapshot,
                log_store,
                entries,
                0..=max_version,
                None,
                None,
            )
            .await?
        } else if let Some(checksum) = read_version_checksum(log_store.as_ref(), base_start).await?
        {
            resolve_historical_timestamps_from_state(
                snapshot,
                log_store,
                entries,
                base_start..=max_version,
                Some((checksum.protocol, checksum.metadata)),
                prior.timestamp,
            )
            .await?
        } else if let Some((prev_protocol, prev_metadata)) = prior.contiguous_state {
            let bytes = log_store
                .read_commit_entry(base_start)
                .await?
                .ok_or_else(|| DeltaError::generic(INSUFFICIENT_HISTORY))?;
            let actions = get_actions(base_start, &bytes)?;
            let initial_state = resolve_effective_protocol_and_metadata(
                Some(&prev_protocol),
                Some(&prev_metadata),
                &actions,
            );
            resolve_historical_timestamps_from_state(
                snapshot,
                log_store,
                entries,
                base_start..=max_version,
                initial_state,
                prior.timestamp,
            )
            .await?
        } else if earliest <= anchor {
            resolve_historical_timestamps_with_prior(
                snapshot,
                log_store,
                entries,
                earliest..=max_version,
                prior.timestamp,
            )
            .await?
        } else {
            return exec_err!("{INSUFFICIENT_HISTORY}");
        };
        return Ok(latest_version_at_or_before(&timestamps, cutoff));
    }
    if earliest <= max_version {
        let timestamps = resolve_historical_timestamps(
            snapshot,
            log_store,
            entries.clone(),
            earliest..=max_version,
        )
        .await?;
        if let Some(found) = latest_version_at_or_before(&timestamps, cutoff) {
            return Ok(Some(found));
        }
    }

    let unreplayable_end = max_version.min(earliest - 1);
    let mut runs: Vec<(i64, i64)> = Vec::new();
    for &version in commit_versions.range(anchor..=unreplayable_end) {
        if let Some((_, end)) = runs.last_mut()
            && version == *end + 1
        {
            *end = version;
        } else {
            runs.push((version, version));
        }
    }
    for (run_start, run_end) in runs.into_iter().rev() {
        let initial_state = initial_protocol_and_metadata(log_store, run_start).await?;
        let timestamps = resolve_historical_timestamps_from_state(
            snapshot,
            log_store,
            entries.clone(),
            run_start..=run_end,
            initial_state,
            None,
        )
        .await?;
        if let Some(found) = latest_version_at_or_before(&timestamps, cutoff) {
            return Ok(Some(found));
        }
    }
    Ok(None)
}

struct PriorCommitState {
    timestamp: Option<i64>,
    contiguous_state: Option<(Protocol, Metadata)>,
}

async fn resolve_prior_state_before(
    snapshot: &DeltaSnapshot,
    log_store: &LogStoreRef,
    entries: &[ObjectMeta],
    commit_versions: &BTreeSet<i64>,
    before_version: i64,
) -> Result<PriorCommitState> {
    let pre_versions: Vec<i64> = commit_versions.range(..before_version).copied().collect();
    if pre_versions.is_empty() {
        return Ok(PriorCommitState {
            timestamp: None,
            contiguous_state: None,
        });
    }

    let commit_mtimes: HashMap<i64, i64> = entries
        .iter()
        .filter_map(|meta| {
            let version = parse_commit_version_from_location(&meta.location)?;
            (version < before_version).then_some((version, meta.last_modified.timestamp_millis()))
        })
        .collect();
    let checksum_versions: BTreeSet<i64> = entries
        .iter()
        .filter_map(|meta| {
            let version = parse_checksum_version_from_location(&meta.location)?;
            (version < before_version).then_some(version)
        })
        .collect();
    let checkpoint_entries = entries
        .iter()
        .filter(|meta| {
            parse_checkpoint_version_from_location(&meta.location)
                .is_some_and(|version| version < before_version)
        })
        .cloned();
    let complete_checkpoints: BTreeSet<i64> = complete_checkpoint_file_sets(checkpoint_entries)
        .into_iter()
        .map(|checkpoint| checkpoint.version())
        .collect();

    let mut runs: Vec<(i64, i64)> = Vec::new();
    for version in pre_versions {
        if let Some((_, end)) = runs.last_mut()
            && version == *end + 1
        {
            *end = version;
        } else {
            runs.push((version, version));
        }
    }

    let mut prior_timestamp: Option<i64> = None;
    let mut contiguous_state = None;
    let buffer_size = snapshot.load_config().log_buffer_size.max(1);

    for (run_start, run_end) in runs {
        let mut current_state: Option<(Protocol, Metadata)> = None;
        let mut commits = stream::iter(run_start..=run_end)
            .map(|version| async move {
                let bytes = log_store
                    .read_commit_entry(version)
                    .await?
                    .ok_or_else(|| DeltaError::generic(INSUFFICIENT_HISTORY))?;
                Ok::<_, DeltaError>((version, get_actions(version, &bytes)?))
            })
            .buffered(buffer_size);

        while let Some((version, actions)) = commits.try_next().await? {
            let mtime = *commit_mtimes
                .get(&version)
                .ok_or_else(|| DeltaError::generic(INSUFFICIENT_HISTORY))?;
            let mut seeded_at_version = false;
            if current_state.is_none() && version > 0 {
                if checksum_versions.contains(&version)
                    && let Some(checksum) =
                        read_version_checksum(log_store.as_ref(), version).await?
                {
                    current_state = Some((checksum.protocol, checksum.metadata));
                    seeded_at_version = true;
                } else if complete_checkpoints.contains(&version) {
                    let mut config = snapshot.load_config().clone();
                    config.require_files = false;
                    let mut base = DeltaTable::new(log_store.clone(), config);
                    base.load_version(version).await?;
                    let base_snapshot = base.snapshot()?;
                    current_state = Some((
                        base_snapshot.protocol().clone(),
                        base_snapshot.metadata().clone(),
                    ));
                    seeded_at_version = true;
                }
            }
            if !seeded_at_version
                && let Some((protocol, metadata)) = resolve_effective_protocol_and_metadata(
                    current_state.as_ref().map(|(protocol, _)| protocol),
                    current_state.as_ref().map(|(_, metadata)| metadata),
                    &actions,
                )
            {
                current_state = Some((protocol, metadata));
            }
            let timestamp = if let Some((protocol, metadata)) = &current_state {
                if version_uses_in_commit_timestamps(version, protocol, metadata) {
                    in_commit_timestamp_from_actions(&actions).ok_or_else(|| {
                        DeltaError::generic(format!(
                            "commit {version} is missing inCommitTimestamp and object metadata fallback is disallowed"
                        ))
                    })?
                } else {
                    monotonize_step(prior_timestamp, mtime)?
                }
            } else {
                // Without v0, a checkpoint, or a checksum, we cannot prove whether ICT was
                // enabled at this pre-anchor commit. Bound it above both its monotonized file
                // mtime and any recorded inCommitTimestamp so later non-ICT commits are never
                // under-monotonized.
                let monotonized = monotonize_step(prior_timestamp, mtime)?;
                match in_commit_timestamp_from_actions(&actions) {
                    Some(ict) => monotonized.max(ict),
                    None => monotonized,
                }
            };
            prior_timestamp = Some(timestamp);
        }

        if run_end + 1 == before_version {
            contiguous_state = current_state;
        }
    }

    Ok(PriorCommitState {
        timestamp: prior_timestamp,
        contiguous_state,
    })
}

fn monotonize_step(previous: Option<i64>, timestamp: i64) -> DeltaResult<i64> {
    if let Some(prev) = previous
        && timestamp <= prev
    {
        return prev.checked_add(1).ok_or_else(|| {
            DeltaError::generic("Delta commit timestamp exceeds millisecond range")
        });
    }
    Ok(timestamp)
}

fn latest_version_at_or_before(timestamps: &BTreeMap<i64, i64>, cutoff: i64) -> Option<i64> {
    timestamps
        .iter()
        .rev()
        .find(|(_, timestamp)| **timestamp <= cutoff)
        .map(|(version, _)| *version)
}

async fn initial_protocol_and_metadata(
    log_store: &LogStoreRef,
    start: i64,
) -> Result<Option<(crate::spec::Protocol, crate::spec::Metadata)>> {
    if start == 0 {
        return Ok(None);
    }
    match read_version_checksum(log_store.as_ref(), start).await? {
        Some(checksum) => Ok(Some((checksum.protocol, checksum.metadata))),
        None => exec_err!("{INSUFFICIENT_HISTORY}"),
    }
}

async fn binary_search_ict_versions(
    snapshot: &DeltaSnapshot,
    log_store: &LogStoreRef,
    versions: &[i64],
    cutoff: i64,
) -> Result<Option<i64>> {
    let Some(&last) = versions.last() else {
        return Ok(None);
    };
    if resolve_ict_timestamp(snapshot, log_store, last).await? <= cutoff {
        return Ok(Some(last));
    }
    let mut lo = 0;
    let mut hi = versions.len() - 1;
    let mut target = None;
    while lo < hi {
        let mid = lo + (hi - lo) / 2;
        let version = versions[mid];
        if resolve_ict_timestamp(snapshot, log_store, version).await? <= cutoff {
            target = Some(version);
            lo = mid + 1;
        } else {
            hi = mid;
        }
    }
    Ok(target)
}

async fn resolve_ict_timestamp(
    snapshot: &DeltaSnapshot,
    log_store: &LogStoreRef,
    version: i64,
) -> Result<i64> {
    Ok(resolve_version_timestamp(
        log_store.as_ref(),
        version,
        snapshot.version_timestamp(version),
        snapshot.protocol(),
        snapshot.metadata(),
        None,
    )
    .await?)
}

fn is_vacuum_lite_path(path: &Path) -> bool {
    // A logged file can belong to a former partition scheme. Listing filters
    // use the current schema and would hide e.g. a dropped `_part` partition.
    *path != Path::ROOT
        && path
            .parts()
            .all(|part| !part.as_ref().eq_ignore_ascii_case(DELTA_LOG_DIR))
}

fn record(files: &mut HashMap<Path, (i64, i64)>, path: Path, timestamp: i64, size: i64) {
    let entry = files.entry(path).or_insert((timestamp, size));
    if timestamp > entry.0 {
        *entry = (timestamp, size);
    }
}

// Only actual deletion needs object identity checks. DRY RUN reports log entries even if an
// earlier VACUUM already deleted an object.
pub(super) async fn stat_candidates(
    store: &dyn ObjectStore,
    files: HashMap<Path, u64>,
    concurrency: usize,
) -> object_store::Result<Vec<ObjectMeta>> {
    stream::iter(files.into_keys())
        .map(|path| async move {
            match store.head(&path).await {
                Ok(meta) => Ok(Some(meta)),
                Err(object_store::Error::NotFound { .. }) => Ok(None),
                Err(err) => Err(err),
            }
        })
        .buffer_unordered(concurrency.max(1))
        .try_filter_map(|file| futures::future::ready(Ok(file)))
        .try_collect()
        .await
}
