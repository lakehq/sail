// SPDX-License-Identifier: Apache-2.0

use std::collections::{HashMap, HashSet};

use datafusion::common::{Result, exec_err};
use futures::{StreamExt, TryStreamExt, stream};
use object_store::path::Path;
use object_store::{ObjectMeta, ObjectStore, ObjectStoreExt};
use serde::{Deserialize, Serialize};
use url::Url;

use super::{action_path, relative_path};
use crate::deletion_vector::resolve_dv_absolute_path;
use crate::delta_log::{
    LogStoreRef, get_actions, list_delta_log_entries_from, non_ict_timestamps,
    resolve_version_timestamp,
};
use crate::snapshot::DeltaSnapshot;
use crate::spec::{
    Action, DELTA_LOG_DIR, DeltaError, DeltaResult, StorageType, delta_log_root_path,
};

const INSUFFICIENT_HISTORY: &str = "[DELTA_CANNOT_VACUUM_LITE] VACUUM LITE cannot delete all eligible files as some files are not referenced by the Delta log. Please run VACUUM FULL.";

// SPDX-SnippetBegin
// SPDX-License-Identifier: Apache-2.0
// SPDX-SnippetComment: Credit: https://github.com/delta-io/delta/blob/b4199811353b4205e5ab1c6b095d086601bd74e8/spark/src/main/scala/org/apache/spark/sql/delta/commands/VacuumCommand.scala#L1254-L1297
#[derive(Default, Deserialize, Serialize)]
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
    let entries = list_delta_log_entries_from(store, 0).await?;
    let timestamps = non_ict_timestamps(snapshot, log_store, entries, 0..=latest).await?;
    let ict_start = snapshot.in_commit_timestamps_enabled().then(|| {
        snapshot
            .table_properties()
            .in_commit_timestamp_enablement_version()
            .unwrap_or(0)
    });
    let mut end = None;
    for (&version, &mtime) in timestamps.iter().rev() {
        let timestamp = if ict_start.is_some_and(|start| version >= start) {
            resolve_version_timestamp(
                log_store.as_ref(),
                version,
                snapshot.version_timestamp(version),
                snapshot.protocol(),
                snapshot.metadata(),
                None,
            )
            .await?
        } else {
            mtime
        };
        if timestamp <= cutoff {
            end = Some(version);
            break;
        }
    }
    let Some(end) = end else {
        if timestamps.is_empty() {
            return exec_err!("{INSUFFICIENT_HISTORY}");
        }
        return Ok((HashMap::new(), LastVacuumInfo::default()));
    };
    // Checkpoints can reconstruct the live snapshot without historical removes or CDC actions.
    // Require the last progress commit (or version zero) and every commit through our snapshot.
    let anchor = previous.unwrap_or(0);
    if !timestamps
        .range(anchor..)
        .map(|(&version, _)| version)
        .eq(anchor..=latest)
    {
        return exec_err!("{INSUFFICIENT_HISTORY}");
    }
    let start = previous.map_or(0, |v| v.saturating_add(1).min(latest));
    let mut commits = stream::iter(start..=end)
        .map(|version| async move {
            let bytes = log_store
                .read_commit_entry(version)
                .await?
                .ok_or_else(|| DeltaError::generic(INSUFFICIENT_HISTORY))?;
            get_actions(version, &bytes)
        })
        .buffered(snapshot.load_config().log_buffer_size.max(1));
    // SPDX-SnippetEnd
    let root = snapshot.table_url();
    let mut files = HashMap::new();
    // SPDX-SnippetBegin
    // SPDX-License-Identifier: Apache-2.0
    // SPDX-SnippetComment: Credit: https://github.com/delta-io/delta/blob/b4199811353b4205e5ab1c6b095d086601bd74e8/spark/src/main/scala/org/apache/spark/sql/delta/commands/VacuumCommand.scala#L863-L917
    while let Some(actions) = commits.try_next().await? {
        for action in actions {
            let (path, size, timestamp) = match action {
                Action::Remove(remove) => {
                    let timestamp = remove.deletion_timestamp.unwrap_or(0);
                    if let Some(dv) = &remove.deletion_vector
                        && dv.storage_type == StorageType::UuidRelativePath
                        && let Some(url) = resolve_dv_absolute_path(root, dv)?
                        && let Some(path) = relative_path(root, &url)?
                    {
                        record(&mut files, path, timestamp, i64::from(dv.size_in_bytes));
                    }
                    (remove.path, remove.size.unwrap_or(0), timestamp)
                }
                Action::Cdc(cdc) => (cdc.path, cdc.size, 0),
                _ => continue,
            };
            if let Some(path) = action_path(root, &path)? {
                record(&mut files, path, timestamp, size);
            }
        }
    }
    // SPDX-SnippetEnd
    let files = files
        .into_iter()
        .filter(|(path, (timestamp, _))| {
            *timestamp < cutoff
                && *path != Path::ROOT
                && !protected.contains(path)
                // A logged file can belong to a former partition scheme. Listing filters
                // use the current schema and would hide e.g. a dropped `_part` partition.
                && path.parts().all(|part| !part.as_ref().eq_ignore_ascii_case(DELTA_LOG_DIR))
        })
        .map(|(path, (_, size))| Ok((path, u64::try_from(size).map_err(DeltaError::generic_err)?)))
        .collect::<Result<HashMap<_, _>>>()?;
    Ok((
        files,
        LastVacuumInfo {
            latest_commit_version_outside_of_retention_window: Some(end),
        },
    ))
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
