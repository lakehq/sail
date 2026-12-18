// SPDX-License-Identifier: Apache-2.0

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::sync::Arc;

use datafusion::common::{Result, exec_err};
use futures::{StreamExt, TryStreamExt, stream};
use object_store::path::Path;
use object_store::{ObjectMeta, ObjectStore, ObjectStoreExt, PutMode, UpdateVersion};
use serde::{Deserialize, Serialize};
use url::Url;

use super::{action_path, protect, relative_path};
use crate::deletion_vector::resolve_dv_absolute_path;
use crate::delta_log::{
    LogStoreRef, complete_checkpoint_file_sets, get_actions, in_commit_timestamp_from_actions,
    list_delta_log_entries_from, non_ict_timestamps, parse_checkpoint_version_from_location,
    parse_checksum_version_from_location, parse_commit_version_from_location,
    read_version_checksum, resolve_version_timestamp, version_uses_in_commit_timestamps,
};
use crate::snapshot::{DeltaSnapshot, catalog_managed_commit_path};
use crate::spec::{
    Action, DELTA_LOG_DIR, DeltaError, DeltaResult, Metadata, Protocol, StorageType, TableFeature,
    TableProperties, delta_log_root_path,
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

    pub(super) async fn read(store: &dyn ObjectStore) -> Result<Option<i64>> {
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
    pub(super) fn with_version(version: Option<i64>) -> Self {
        Self {
            latest_commit_version_outside_of_retention_window: version,
        }
    }

    #[cfg(test)]
    pub(super) fn latest_version(&self) -> Option<i64> {
        self.latest_commit_version_outside_of_retention_window
    }

    pub(super) async fn persist(&self, store: &dyn ObjectStore, root: &Url) -> DeltaResult<()> {
        if root.scheme() == "file" {
            return self.persist_local(store, root).await;
        }
        const MAX_ATTEMPTS: usize = 16;
        let path = Self::path();
        for _ in 0..MAX_ATTEMPTS {
            match store.get(&path).await {
                Ok(result) => {
                    let meta = result.meta.clone();
                    let bytes = result.bytes().await?;
                    let existing = serde_json::from_slice::<Self>(&bytes).ok();
                    let existing_version = existing
                        .as_ref()
                        .and_then(|info| info.latest_commit_version_outside_of_retention_window);
                    let merged_version = existing_version
                        .max(self.latest_commit_version_outside_of_retention_window);
                    if existing.is_some() && existing_version == merged_version {
                        return Ok(());
                    }
                    let merged = Self {
                        latest_commit_version_outside_of_retention_window: merged_version,
                    };
                    let update = UpdateVersion {
                        e_tag: meta.e_tag,
                        version: meta.version,
                    };
                    match store
                        .put_opts(
                            &path,
                            serde_json::to_vec(&merged)?.into(),
                            PutMode::Update(update).into(),
                        )
                        .await
                    {
                        Ok(_) => return Ok(()),
                        Err(
                            object_store::Error::Precondition { .. }
                            | object_store::Error::NotFound { .. },
                        ) => continue,
                        Err(err) => return Err(err.into()),
                    }
                }
                Err(object_store::Error::NotFound { .. }) => {
                    match store
                        .put_opts(
                            &path,
                            serde_json::to_vec(self)?.into(),
                            PutMode::Create.into(),
                        )
                        .await
                    {
                        Ok(_) => return Ok(()),
                        Err(object_store::Error::AlreadyExists { .. }) => continue,
                        Err(err) => return Err(err.into()),
                    }
                }
                Err(err) => return Err(err.into()),
            }
        }
        Err(DeltaError::generic(
            "Exceeded retry limit updating Delta _last_vacuum_info",
        ))
    }

    pub(super) async fn persist_reset(store: &dyn ObjectStore, root: &Url) -> DeltaResult<()> {
        let _guard = if root.scheme() == "file" {
            Some(acquire_local_lock(root).await?)
        } else {
            None
        };
        if root.scheme() == "file" {
            delete_local_crc(store).await?;
        }
        store
            .put(&Self::path(), serde_json::to_vec(&Self::default())?.into())
            .await?;
        Ok(())
    }

    async fn persist_local(&self, store: &dyn ObjectStore, root: &Url) -> DeltaResult<()> {
        let _guard = acquire_local_lock(root).await?;
        let path = Self::path();
        let existing = match store.get(&path).await {
            Ok(result) => {
                let bytes = result.bytes().await?;
                serde_json::from_slice::<Self>(&bytes).ok()
            }
            Err(object_store::Error::NotFound { .. }) => None,
            Err(err) => return Err(err.into()),
        };
        let existing_version = existing
            .as_ref()
            .and_then(|info| info.latest_commit_version_outside_of_retention_window);
        let merged_version =
            existing_version.max(self.latest_commit_version_outside_of_retention_window);
        if existing.is_some() && existing_version == merged_version {
            return Ok(());
        }
        delete_local_crc(store).await?;
        let merged = Self {
            latest_commit_version_outside_of_retention_window: merged_version,
        };
        store
            .put(&path, serde_json::to_vec(&merged)?.into())
            .await?;
        Ok(())
    }
}

async fn delete_local_crc(store: &dyn ObjectStore) -> DeltaResult<()> {
    // Hadoop's local filesystem verifies this sidecar when Spark reads the marker.
    // The object store writes raw bytes, so an old checksum would invalidate our update.
    let checksum = delta_log_root_path().join("._last_vacuum_info.crc");
    match store.get_range(&checksum, 0..4).await {
        Ok(header) if header.as_ref() == b"crc\0" => store.delete(&checksum).await?,
        Ok(_) | Err(object_store::Error::NotFound { .. }) => {}
        Err(err) => return Err(err.into()),
    }
    Ok(())
}

async fn acquire_local_lock(root: &Url) -> DeltaResult<std::fs::File> {
    let table_dir = root
        .to_file_path()
        .map_err(|()| DeltaError::generic(format!("Invalid local Delta table URL: {root}")))?;
    let log_dir = table_dir.join(DELTA_LOG_DIR);
    tokio::task::spawn_blocking(move || -> std::io::Result<std::fs::File> {
        #[cfg(unix)]
        let file = std::fs::File::open(&log_dir)?;
        #[cfg(not(unix))]
        let file = {
            use std::collections::hash_map::DefaultHasher;
            use std::hash::{Hash, Hasher};

            let canonical = std::fs::canonicalize(&log_dir).unwrap_or(log_dir);
            let mut hasher = DefaultHasher::new();
            canonical.hash(&mut hasher);
            let lock_path = std::env::temp_dir().join(format!(
                "sail-delta-vacuum-info-{:016x}.lock",
                hasher.finish()
            ));
            std::fs::OpenOptions::new()
                .create(true)
                .read(true)
                .write(true)
                .open(lock_path)?
        };
        file.lock()?;
        Ok(file)
    })
    .await
    .map_err(DeltaError::generic_err)?
    .map_err(DeltaError::generic_err)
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
    let mut commit_versions: BTreeSet<i64> = entries
        .iter()
        .filter_map(|meta| {
            let version = parse_commit_version_from_location(&meta.location)?;
            (version <= latest).then_some(version)
        })
        .collect();
    if let Some(catalog) = &snapshot.load_config().catalog_managed_commits {
        commit_versions.extend(
            catalog
                .commits
                .iter()
                .map(|commit| commit.version)
                .filter(|v| *v <= latest),
        );
    }
    if commit_versions.is_empty() {
        return exec_err!("{INSUFFICIENT_HISTORY}");
    }
    let anchor = previous.unwrap_or(0);
    let Some(end) = find_latest_commit_outside_retention(
        snapshot,
        log_store,
        entries,
        &commit_versions,
        previous,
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
            Ok::<_, DeltaError>((version, read_actions(snapshot, log_store, version).await?))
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
    let mut files = files
        .into_iter()
        .filter(|(path, (timestamp, _))| *timestamp < cutoff && !protected.contains(path))
        .map(|(path, (_, size))| Ok((path, u64::try_from(size).map_err(DeltaError::generic_err)?)))
        .collect::<Result<HashMap<_, _>>>()?;
    if !files.is_empty() && end < latest {
        let mut post_end_protected = HashSet::new();
        protect_commit_range(
            snapshot,
            log_store,
            end + 1,
            latest,
            &mut post_end_protected,
        )
        .await?;
        files.retain(|path, _| !post_end_protected.contains(path));
    }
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

async fn read_actions(
    snapshot: &DeltaSnapshot,
    log_store: &LogStoreRef,
    version: i64,
) -> DeltaResult<Vec<Action>> {
    if let Some(commit) = snapshot
        .load_config()
        .catalog_managed_commits
        .as_ref()
        .and_then(|catalog| catalog.commit_file(version))
    {
        // A published copy cannot replace the commit selected by the catalog.
        // Check the bytes read here even if the earlier HEAD reported the expected size.
        let path = catalog_managed_commit_path(&commit.file_name);
        let bytes = log_store
            .object_store(None)
            .get(&path)
            .await?
            .bytes()
            .await?;
        crate::procedure::managed::verify_commit_size(commit, bytes.len() as u64)?;
        return get_actions(version, &bytes);
    }
    let bytes = log_store
        .read_commit_entry(version)
        .await?
        .ok_or_else(|| DeltaError::generic(INSUFFICIENT_HISTORY))?;
    get_actions(version, &bytes)
}

pub(super) async fn protect_commit_range(
    snapshot: &DeltaSnapshot,
    log_store: &LogStoreRef,
    start: i64,
    end: i64,
    protected: &mut HashSet<Path>,
) -> Result<()> {
    if start > end {
        return Ok(());
    }
    let root = snapshot.table_url();
    let mut commits = stream::iter(start..=end)
        .map(|version| read_actions(snapshot, log_store, version))
        .buffered(snapshot.load_config().log_buffer_size.max(1));
    while let Some(actions) = commits.try_next().await? {
        for action in actions {
            match action {
                Action::Add(add) => {
                    protect(protected, root, &add.path, add.deletion_vector.as_ref())?;
                }
                Action::Remove(remove) => {
                    protect(
                        protected,
                        root,
                        &remove.path,
                        remove.deletion_vector.as_ref(),
                    )?;
                }
                Action::Cdc(cdc) => protect(protected, root, &cdc.path, None)?,
                _ => {}
            }
        }
    }
    Ok(())
}

async fn find_latest_commit_outside_retention(
    snapshot: &DeltaSnapshot,
    log_store: &LogStoreRef,
    entries: Vec<ObjectMeta>,
    commit_versions: &BTreeSet<i64>,
    previous: Option<i64>,
    cutoff: i64,
) -> Result<Option<i64>> {
    let latest = snapshot.version();
    let anchor = previous.unwrap_or(0);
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
            (Some(version), Some(timestamp)) => {
                if !(0..=latest).contains(&version) {
                    return Err(DeltaError::generic(format!(
                        "delta.inCommitTimestampEnablementVersion ({version}) must be within 0..={latest}"
                    ))
                    .into());
                }
                Some((version, timestamp))
            }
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
        Some((version, _)) if version <= anchor => return Ok(None),
        Some((version, _)) => version - 1,
        None => latest,
    };
    if max_version < anchor || commit_versions.range(..=max_version).next().is_none() {
        return Ok(None);
    }

    let history_contiguous = commit_versions.range(anchor..).copied().eq(anchor..=latest);
    let start = previous.map_or(0, |v| v.saturating_add(1).min(latest));
    if history_contiguous && max_version < start {
        return Ok(None);
    }

    let Some(earliest) = earliest_searchable_version(&entries, None, latest) else {
        return exec_err!("{INSUFFICIENT_HISTORY}");
    };

    resolve_historical_outside_retention(
        snapshot,
        log_store,
        &entries,
        commit_versions,
        earliest,
        anchor,
        max_version,
        history_contiguous,
        cutoff,
    )
    .await
}

struct CommitRecord {
    version: i64,
    mtime: i64,
    has_protocol_action: bool,
    has_metadata_action: bool,
    in_commit_timestamp: Option<i64>,
    protocol: Option<Arc<Protocol>>,
    metadata: Option<Arc<Metadata>>,
}

#[expect(clippy::too_many_arguments)]
async fn resolve_historical_outside_retention(
    snapshot: &DeltaSnapshot,
    log_store: &LogStoreRef,
    entries: &[ObjectMeta],
    commit_versions: &BTreeSet<i64>,
    earliest: i64,
    anchor: i64,
    max_version: i64,
    history_contiguous: bool,
    cutoff: i64,
) -> Result<Option<i64>> {
    let latest = snapshot.version();
    let commit_mtimes: HashMap<i64, i64> = entries
        .iter()
        .filter_map(|meta| {
            let version = parse_commit_version_from_location(&meta.location)?;
            (version <= max_version).then_some((version, meta.last_modified.timestamp_millis()))
        })
        .collect();
    let checksum_versions: BTreeSet<i64> = entries
        .iter()
        .filter_map(|meta| {
            let version = parse_checksum_version_from_location(&meta.location)?;
            (version <= max_version).then_some(version)
        })
        .collect();
    let checkpoint_entries = entries
        .iter()
        .filter(|meta| {
            parse_checkpoint_version_from_location(&meta.location)
                .is_some_and(|version| version <= max_version)
        })
        .cloned();
    let complete_checkpoints: BTreeSet<i64> = complete_checkpoint_file_sets(checkpoint_entries)
        .into_iter()
        .map(|checkpoint| checkpoint.version())
        .collect();

    let mut runs: Vec<(i64, i64)> = Vec::new();
    for &version in commit_versions.range(..=max_version) {
        if let Some((_, end)) = runs.last_mut()
            && version == *end + 1
        {
            *end = version;
        } else {
            runs.push((version, version));
        }
    }

    let buffer_size = snapshot.load_config().log_buffer_size.max(1);
    let mut prior_timestamp: Option<i64> = None;
    let mut latest_outside: Option<i64> = None;

    for (run_start, run_end) in runs {
        let mut records = Vec::with_capacity((run_end - run_start + 1) as usize);
        let mut commits = stream::iter(run_start..=run_end)
            .map(|version| async move {
                Ok::<_, DeltaError>((version, read_actions(snapshot, log_store, version).await?))
            })
            .buffered(buffer_size);

        while let Some((version, actions)) = commits.try_next().await? {
            let mtime = snapshot
                .load_config()
                .catalog_managed_commits
                .as_ref()
                .and_then(|catalog| catalog.commit_file(version))
                .map(|commit| commit.file_modification_timestamp)
                .filter(|timestamp| *timestamp > 0)
                .or_else(|| commit_mtimes.get(&version).copied())
                .ok_or_else(|| DeltaError::generic(INSUFFICIENT_HISTORY))?;
            let commit_protocol = actions.iter().rev().find_map(|action| match action {
                Action::Protocol(protocol) => Some(Arc::new(protocol.clone())),
                _ => None,
            });
            let commit_metadata = actions.iter().rev().find_map(|action| match action {
                Action::Metadata(metadata) => Some(Arc::new(metadata.clone())),
                _ => None,
            });
            let has_protocol_action = commit_protocol.is_some();
            let has_metadata_action = commit_metadata.is_some();
            let (protocol, metadata) = if version == latest {
                (
                    Some(Arc::new(snapshot.protocol().clone())),
                    Some(Arc::new(snapshot.metadata().clone())),
                )
            } else {
                (commit_protocol, commit_metadata)
            };
            records.push(CommitRecord {
                version,
                mtime,
                has_protocol_action,
                has_metadata_action,
                in_commit_timestamp: in_commit_timestamp_from_actions(&actions),
                protocol,
                metadata,
            });
        }

        // Pass 1: propagate protocol/metadata forward and seed missing state from `.crc` files.
        let mut cur_proto: Option<Arc<Protocol>> = None;
        let mut cur_meta: Option<Arc<Metadata>> = None;
        for rec in &mut records {
            if rec.has_protocol_action {
                cur_proto = rec.protocol.clone();
            }
            if rec.has_metadata_action {
                cur_meta = rec.metadata.clone();
            }
            if ((rec.protocol.is_none() && cur_proto.is_none())
                || (rec.metadata.is_none() && cur_meta.is_none()))
                && checksum_versions.contains(&rec.version)
                && let Some(checksum) =
                    read_version_checksum(log_store.as_ref(), rec.version).await?
            {
                cur_proto = Some(Arc::new(checksum.protocol));
                cur_meta = Some(Arc::new(checksum.metadata));
            }
            if rec.protocol.is_none() {
                rec.protocol = cur_proto.clone();
            }
            if rec.metadata.is_none() {
                rec.metadata = cur_meta.clone();
            }
            cur_proto = rec.protocol.clone();
            cur_meta = rec.metadata.clone();
        }

        // Pass 2: propagate protocol/metadata backward across contiguous commits that did not
        // overwrite them (e.g., from the loaded latest snapshot when `.crc` files are absent).
        propagate_backward(&mut records);

        // Pass 3: load a checkpoint only when protocol/metadata is still missing at a
        // checkpointed or replayable boundary, then propagate forward and backward.
        if records
            .iter()
            .any(|rec| rec.protocol.is_none() || rec.metadata.is_none())
        {
            let mut seeded = false;
            let mut cur_proto: Option<Arc<Protocol>> = None;
            let mut cur_meta: Option<Arc<Metadata>> = None;
            for rec in &mut records {
                if rec.has_protocol_action {
                    cur_proto = rec.protocol.clone();
                }
                if rec.has_metadata_action {
                    cur_meta = rec.metadata.clone();
                }
                if ((rec.protocol.is_none() && cur_proto.is_none())
                    || (rec.metadata.is_none() && cur_meta.is_none()))
                    && (complete_checkpoints.contains(&rec.version) || rec.version == earliest)
                {
                    let mut config = snapshot.load_config().clone();
                    config.require_files = false;
                    let mut base = DeltaTable::new(log_store.clone(), config);
                    base.load_version(rec.version).await?;
                    let base_snapshot = base.snapshot()?;
                    cur_proto = Some(Arc::new(base_snapshot.protocol().clone()));
                    cur_meta = Some(Arc::new(base_snapshot.metadata().clone()));
                    seeded = true;
                }
                if rec.protocol.is_none() {
                    rec.protocol = cur_proto.clone();
                }
                if rec.metadata.is_none() {
                    rec.metadata = cur_meta.clone();
                }
                cur_proto = rec.protocol.clone();
                cur_meta = rec.metadata.clone();
            }
            if seeded {
                propagate_backward(&mut records);
            }
        }

        for rec in &records {
            let timestamp = match known_uses_ict(
                rec.version,
                rec.protocol.as_deref(),
                rec.metadata.as_deref(),
            ) {
                Some(true) => rec.in_commit_timestamp.ok_or_else(|| {
                    DeltaError::generic(format!(
                        "commit {} is missing inCommitTimestamp and object metadata fallback is disallowed",
                        rec.version
                    ))
                })?,
                Some(false) => monotonize_step(prior_timestamp, rec.mtime)?,
                None => {
                    let monotonized = monotonize_step(prior_timestamp, rec.mtime)?;
                    if !history_contiguous
                        && (rec.version >= anchor
                            || (rec.in_commit_timestamp.is_some_and(|ict| ict <= cutoff)
                                && monotonized > cutoff))
                    {
                        return exec_err!("{INSUFFICIENT_HISTORY}");
                    }
                    // When history from anchor..=latest is contiguous (or this commit precedes
                    // anchor without hiding an incomplete-history error), bound the timestamp
                    // above both its monotonized file mtime and any recorded inCommitTimestamp
                    // so neither this commit nor later non-ICT commits are under-monotonized.
                    match rec.in_commit_timestamp {
                        Some(ict) => monotonized.max(ict),
                        None => monotonized,
                    }
                }
            };
            prior_timestamp = Some(timestamp);
            if timestamp <= cutoff {
                latest_outside = Some(rec.version);
            }
        }
    }

    Ok(latest_outside)
}

fn propagate_backward(records: &mut [CommitRecord]) {
    let mut next_proto: Option<Arc<Protocol>> = None;
    let mut next_meta: Option<Arc<Metadata>> = None;
    for rec in records.iter_mut().rev() {
        if rec.protocol.is_none() {
            rec.protocol = next_proto.clone();
        }
        if rec.metadata.is_none() {
            rec.metadata = next_meta.clone();
        }
        next_proto = if rec.has_protocol_action {
            None
        } else {
            rec.protocol.clone()
        };
        next_meta = if rec.has_metadata_action {
            None
        } else {
            rec.metadata.clone()
        };
    }
}

fn known_uses_ict(
    version: i64,
    protocol: Option<&Protocol>,
    metadata: Option<&Metadata>,
) -> Option<bool> {
    if let Some(protocol) = protocol
        && !protocol.supports_in_commit_timestamps()
    {
        return Some(false);
    }
    let metadata = metadata?;
    let props = TableProperties::from(metadata.configuration().iter());
    if !props.enable_in_commit_timestamps() {
        return Some(false);
    }
    if props
        .in_commit_timestamp_enablement_version()
        .is_some_and(|enablement_version| version < enablement_version)
    {
        return Some(false);
    }
    protocol.map(|protocol| version_uses_in_commit_timestamps(version, protocol, metadata))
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
        snapshot.load_config().catalog_managed_commits.as_ref(),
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
