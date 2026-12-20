// SPDX-License-Identifier: Apache-2.0
// SPDX-FileComment: Credit: https://github.com/delta-io/delta/blob/v4.5.0/spark/src/main/scala/org/apache/spark/sql/delta/TableFeature.scala
// SPDX-FileComment: Credit: https://github.com/delta-io/delta/blob/v4.5.0/spark/src/main/scala/org/apache/spark/sql/delta/commands/alterDeltaTableCommands.scala

use std::collections::BTreeSet;
use std::time::Duration;

use chrono::Utc;
use datafusion::common::{Result, exec_err};
use object_store::ObjectMeta;
use uuid::Uuid;

use super::{Downgrade, DropFeature};
use crate::checkpoint::{
    create_checkpoint_for_with_timezone, read_checkpoint_rows_from_checkpoint_files,
};
use crate::delta_log::cleanup::cleanup_expired_delta_log_files_with_timezone;
use crate::delta_log::{
    complete_checkpoint_file_sets, get_actions, list_delta_log_entries_from,
    parse_commit_version_from_location,
};
use crate::schema::schema_contains_type_widening_metadata;
use crate::snapshot::DeltaSnapshot;
use crate::spec::properties::{CHECKPOINT_PROTECTION_VERSION, parse_interval};
use crate::spec::{Action, DeltaError, DeltaOperation, Metadata, TableFeature};

const RETENTION: &str = "delta.dropFeatureTruncateHistory.retentionDuration";

impl Downgrade {
    pub(super) async fn checkpoint(&self) -> Result<()> {
        let version = self.snapshot.version();
        create_checkpoint_for_with_timezone(
            version,
            self.log.as_ref(),
            Uuid::new_v4(),
            self.session_timezone,
        )
        .await?;
        let store = self.log.object_store(None);
        let entries = list_delta_log_entries_from(store.clone(), version).await?;
        let Some(files) = complete_checkpoint_file_sets(entries)
            .into_iter()
            .find(|set| set.version() == version)
        else {
            return exec_err!(
                "[DELTA_FEATURE_DROP_CHECKPOINT_FAILED] Missing checkpoint at version {version}"
            );
        };
        let rows = read_checkpoint_rows_from_checkpoint_files(store, files).await?;
        if !rows
            .iter()
            .any(|r| r.protocol.as_ref() == Some(self.snapshot.protocol()))
            || !rows
                .iter()
                .any(|r| r.metadata.as_ref() == Some(self.snapshot.metadata()))
        {
            return exec_err!(
                "[DELTA_FEATURE_DROP_CHECKPOINT_FAILED] Invalid checkpoint at version {version}"
            );
        }
        Ok(())
    }

    async fn barrier(&mut self) -> Result<()> {
        self.commit(DeltaOperation::EmptyCommit {}, vec![]).await?;
        self.checkpoint().await
    }

    async fn truncate_expired_logs(&self) -> Result<()> {
        let retention = match self.snapshot.metadata().configuration().get(RETENTION) {
            Some(value) => parse_interval(value)
                .ok_or_else(|| DeltaError::generic(format!("Invalid {RETENTION}")))?,
            None => Duration::from_secs(24 * 60 * 60),
        };
        let millis = i64::try_from(retention.as_millis()).map_err(DeltaError::generic_err)?;
        let cutoff = (Utc::now().timestamp_millis() - millis).div_euclid(60_000) * 60_000;
        cleanup_expired_delta_log_files_with_timezone(
            &self.snapshot,
            self.log.as_ref(),
            cutoff,
            None,
            self.session_timezone,
        )
        .await?;
        Ok(())
    }

    // Retained history must start at zero or a complete checkpoint and contain every
    // subsequent commit. A gap must never count as evidence that the feature is gone.
    async fn retained_history(&self) -> Result<RetainedHistory> {
        let entries = list_delta_log_entries_from(self.log.object_store(None), 0).await?;
        retained_history(entries, self.snapshot.version())
    }

    pub(super) async fn truncate_protected_history(&mut self) -> Result<()> {
        let Some(value) = self
            .snapshot
            .metadata()
            .configuration()
            .get(CHECKPOINT_PROTECTION_VERSION)
        else {
            return Ok(());
        };
        let protected = value.parse::<i64>().map_err(DeltaError::generic_err)?;
        if !(0..=self.snapshot.version()).contains(&protected) {
            return exec_err!("Invalid {CHECKPOINT_PROTECTION_VERSION} value {protected}");
        }
        if self.retained_history().await?.first_version < protected {
            self.barrier().await?;
            self.truncate_expired_logs().await?;
            if self.retained_history().await?.first_version < protected {
                return exec_err!(
                    "[DELTA_FEATURE_DROP_CHECKPOINT_PROTECTION_WAIT_FOR_RETENTION_PERIOD] Protected history has not expired. Retry after {RETENTION}."
                );
            }
        }
        Ok(())
    }

    async fn historical_traces(&self, feature: &TableFeature) -> Result<bool> {
        let retained = self.retained_history().await?;
        let snapshot = DeltaSnapshot::try_new_authoritative(
            self.log.as_ref(),
            self.snapshot.load_config().clone(),
            Some(retained.first_version),
        )
        .await?;
        // Ignore pre-boundary tombstones in the earliest retained checkpoint.
        if metadata_uses(snapshot.metadata(), feature)?
            || (*feature == TableFeature::DeletionVectors
                && snapshot.adds().iter().any(|a| a.deletion_vector.is_some()))
        {
            return Ok(true);
        }
        for v in retained.first_version..=self.snapshot.version() {
            let Some(bytes) = self.log.read_commit_entry(v).await? else {
                if v == retained.first_version && retained.has_boundary_checkpoint {
                    continue;
                }
                return exec_err!("Missing Delta commit {v} during DROP FEATURE");
            };
            for action in get_actions(v, &bytes)? {
                let used = match action {
                    Action::Metadata(m) => metadata_uses(&m, feature)?,
                    Action::Add(a) => {
                        *feature == TableFeature::DeletionVectors && a.deletion_vector.is_some()
                    }
                    Action::Remove(r) => {
                        *feature == TableFeature::DeletionVectors && r.deletion_vector.is_some()
                    }
                    _ => false,
                };
                if used {
                    return Ok(true);
                }
            }
        }
        Ok(false)
    }

    pub(super) async fn protect_history(
        &mut self,
        drop: &DropFeature,
        changed: bool,
    ) -> Result<()> {
        if drop.protected() {
            // Delta Spark retries twice with an earlier checkpoint. Ensure all three
            // possible starting points are clean before lowering the protocol.
            for _ in 0..3 {
                self.barrier().await?;
            }
            return Ok(());
        }
        self.barrier().await?;
        let name = drop.feature.as_str();
        if changed {
            return exec_err!(
                "[DELTA_FEATURE_DROP_WAIT_FOR_RETENTION_PERIOD] Removed {name} from the current snapshot. Retry after {RETENTION}."
            );
        }
        self.truncate_expired_logs().await?;
        if self.historical_traces(&drop.feature).await? {
            return exec_err!(
                "[DELTA_FEATURE_DROP_HISTORICAL_VERSIONS_EXIST] Retained history still uses {name}. Retry after {RETENTION}."
            );
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct RetainedHistory {
    first_version: i64,
    has_boundary_checkpoint: bool,
}

fn retained_history(entries: Vec<ObjectMeta>, target_version: i64) -> Result<RetainedHistory> {
    let commits: BTreeSet<i64> = entries
        .iter()
        .filter_map(|m| parse_commit_version_from_location(&m.location))
        .filter(|v| *v <= target_version)
        .collect();
    let checkpoints: BTreeSet<i64> = complete_checkpoint_file_sets(entries)
        .into_iter()
        .map(|set| set.version())
        .filter(|v| *v <= target_version)
        .collect();
    let first_version = match (commits.first(), checkpoints.first()) {
        (Some(&commit), Some(&checkpoint)) => commit.min(checkpoint),
        (Some(&commit), None) => commit,
        (None, Some(&checkpoint)) => checkpoint,
        (None, None) => return exec_err!("Missing Delta history during DROP FEATURE"),
    };
    let has_boundary_checkpoint = checkpoints.contains(&first_version);
    let contiguous = if has_boundary_checkpoint {
        first_version == target_version
            || ((first_version + 1)..=target_version).all(|v| commits.contains(&v))
    } else {
        first_version == 0 && (0..=target_version).all(|v| commits.contains(&v))
    };
    if !contiguous {
        return exec_err!("Incomplete Delta history during DROP FEATURE");
    }
    Ok(RetainedHistory {
        first_version,
        has_boundary_checkpoint,
    })
}

fn metadata_uses(metadata: &Metadata, feature: &TableFeature) -> Result<bool> {
    let config = metadata.configuration();
    Ok(match feature {
        TableFeature::DeletionVectors => config
            .get("delta.enableDeletionVectors")
            .is_some_and(|v| v.eq_ignore_ascii_case("true")),
        TableFeature::ColumnMapping => config
            .get("delta.columnMapping.mode")
            .is_some_and(|v| !v.eq_ignore_ascii_case("none")),
        TableFeature::V2Checkpoint => config
            .get("delta.checkpointPolicy")
            .is_some_and(|v| v.eq_ignore_ascii_case("v2")),
        TableFeature::TypeWidening | TableFeature::TypeWideningPreview => {
            schema_contains_type_widening_metadata(&metadata.parse_schema()?)
        }
        _ => false,
    })
}

#[cfg(test)]
#[expect(clippy::unwrap_used)]
mod tests {
    use std::collections::HashMap;
    use std::sync::Arc;

    use object_store::memory::InMemory;
    use object_store::path::Path;
    use object_store::{ObjectStore, ObjectStoreExt};
    use url::Url;

    use super::*;
    use crate::checkpoint::{ReconciledCheckpointState, write_classic_checkpoint_file};
    use crate::delta_log::{StorageConfig, default_logstore};
    use crate::snapshot::DeltaSnapshotConfig;
    use crate::spec::{
        CommitInfo, DataType, DeletionVectorDescriptor, Protocol, Remove, StorageType, StructField,
        StructType, checkpoint_path, commit_path,
    };

    fn meta(location: impl Into<String>) -> ObjectMeta {
        ObjectMeta {
            location: Path::from(location.into()),
            last_modified: Utc::now(),
            size: 128,
            e_tag: None,
            version: None,
        }
    }

    fn commit_meta(version: i64) -> ObjectMeta {
        meta(commit_path(version).as_ref())
    }

    fn checkpoint_meta(version: i64) -> ObjectMeta {
        meta(checkpoint_path(version).as_ref())
    }

    #[test]
    fn retained_history_accepts_checkpoint_boundary_without_json() {
        let entries = vec![
            checkpoint_meta(10),
            commit_meta(11),
            commit_meta(12),
            commit_meta(13),
        ];
        assert_eq!(
            retained_history(entries, 13).unwrap(),
            RetainedHistory {
                first_version: 10,
                has_boundary_checkpoint: true,
            }
        );

        let entries_with_json = vec![
            checkpoint_meta(10),
            commit_meta(10),
            commit_meta(11),
            commit_meta(12),
            commit_meta(13),
        ];
        assert_eq!(
            retained_history(entries_with_json, 13).unwrap(),
            RetainedHistory {
                first_version: 10,
                has_boundary_checkpoint: true,
            }
        );

        let checkpoint_only_target = vec![checkpoint_meta(10)];
        assert_eq!(
            retained_history(checkpoint_only_target, 10).unwrap(),
            RetainedHistory {
                first_version: 10,
                has_boundary_checkpoint: true,
            }
        );

        let zero_checkpoint_without_json = vec![checkpoint_meta(0), commit_meta(1), commit_meta(2)];
        assert_eq!(
            retained_history(zero_checkpoint_without_json, 2).unwrap(),
            RetainedHistory {
                first_version: 0,
                has_boundary_checkpoint: true,
            }
        );

        let full_from_zero = vec![commit_meta(0), commit_meta(1), commit_meta(2)];
        assert_eq!(
            retained_history(full_from_zero, 2).unwrap(),
            RetainedHistory {
                first_version: 0,
                has_boundary_checkpoint: false,
            }
        );

        let v2_checkpoint_without_json = vec![
            meta(
                "_delta_log/00000000000000000010.checkpoint.01950000-0000-7000-8000-000000000001.parquet",
            ),
            commit_meta(11),
            commit_meta(12),
            commit_meta(14),
            checkpoint_meta(14),
        ];
        assert_eq!(
            retained_history(v2_checkpoint_without_json, 12).unwrap(),
            RetainedHistory {
                first_version: 10,
                has_boundary_checkpoint: true,
            }
        );
    }

    #[test]
    fn retained_history_rejects_gaps_and_unreplayable_prefixes() {
        for (label, entries, target) in [
            ("empty", vec![], 0),
            (
                "missing_zero_without_checkpoint",
                vec![commit_meta(1), commit_meta(2)],
                2,
            ),
            (
                "missing_commit_after_checkpoint",
                vec![checkpoint_meta(10), commit_meta(12), commit_meta(13)],
                13,
            ),
            (
                "gap_in_suffix",
                vec![checkpoint_meta(10), commit_meta(11), commit_meta(13)],
                13,
            ),
            (
                "missing_target_commit",
                vec![checkpoint_meta(10), commit_meta(11), commit_meta(12)],
                13,
            ),
            (
                "earlier_checkpoint_with_gap",
                vec![
                    checkpoint_meta(5),
                    checkpoint_meta(10),
                    commit_meta(11),
                    commit_meta(12),
                ],
                12,
            ),
            (
                "commit_before_checkpoint_without_checkpoint",
                vec![
                    commit_meta(9),
                    checkpoint_meta(10),
                    commit_meta(10),
                    commit_meta(11),
                ],
                11,
            ),
            (
                "incomplete_multipart_checkpoint",
                vec![
                    meta(
                        "_delta_log/00000000000000000010.checkpoint.0000000001.0000000002.parquet",
                    ),
                    commit_meta(11),
                    commit_meta(12),
                ],
                12,
            ),
        ] {
            assert!(
                retained_history(entries, target).is_err(),
                "expected error for case `{label}`"
            );
        }
    }

    fn test_metadata(config: &[(&str, &str)]) -> Metadata {
        Metadata::try_new(
            None,
            None,
            StructType::try_new([StructField::not_null("id", DataType::LONG)]).unwrap(),
            vec![],
            0,
            config
                .iter()
                .map(|(k, v)| ((*k).to_string(), (*v).to_string()))
                .collect::<HashMap<_, _>>(),
        )
        .unwrap()
    }

    async fn put_commit(store: &Arc<dyn ObjectStore>, version: i64, actions: &[Action]) {
        let mut bytes = Vec::new();
        for (idx, action) in actions.iter().enumerate() {
            if idx > 0 {
                bytes.push(b'\n');
            }
            serde_json::to_writer(&mut bytes, action).unwrap();
        }
        store
            .put(&commit_path(version), bytes.into())
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn historical_traces_supports_checkpoint_boundary_without_json() {
        let protocol = Protocol::new(
            3,
            7,
            Some(vec![TableFeature::DeletionVectors]),
            Some(vec![TableFeature::DeletionVectors]),
        );

        // Clean checkpoint 10 (without 10.json) + clean commit 11 -> no traces.
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let log = default_logstore(
            store.clone(),
            store.clone(),
            &Url::parse("memory:///clean_cp_no_json/").unwrap(),
            &StorageConfig,
        );
        let clean_metadata = test_metadata(&[]);
        write_classic_checkpoint_file(
            10,
            ReconciledCheckpointState {
                protocol: Some(protocol.clone()),
                metadata: Some(clean_metadata.clone()),
                ..Default::default()
            },
            store.clone(),
        )
        .await
        .unwrap();
        put_commit(&store, 11, &[Action::CommitInfo(CommitInfo::default())]).await;
        let snapshot = Arc::new(
            DeltaSnapshot::try_new_authoritative(
                log.as_ref(),
                DeltaSnapshotConfig::default(),
                Some(11),
            )
            .await
            .unwrap(),
        );
        let downgrade = Downgrade {
            snapshot,
            log,
            user_metadata: None,
            session_timezone: sail_common::datetime::timezone::SparkTimeZone::FixedOffset(0),
        };
        assert!(
            !downgrade
                .historical_traces(&TableFeature::DeletionVectors)
                .await
                .unwrap()
        );

        // Dirty checkpoint 10 (without 10.json, enableDeletionVectors=true) + clean commit 11 -> traces found.
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let log = default_logstore(
            store.clone(),
            store.clone(),
            &Url::parse("memory:///dirty_cp_no_json/").unwrap(),
            &StorageConfig,
        );
        let dirty_metadata = test_metadata(&[("delta.enableDeletionVectors", "true")]);
        write_classic_checkpoint_file(
            10,
            ReconciledCheckpointState {
                protocol: Some(protocol.clone()),
                metadata: Some(dirty_metadata),
                ..Default::default()
            },
            store.clone(),
        )
        .await
        .unwrap();
        put_commit(
            &store,
            11,
            &[
                Action::CommitInfo(CommitInfo::default()),
                Action::Metadata(clean_metadata.clone()),
            ],
        )
        .await;
        let snapshot = Arc::new(
            DeltaSnapshot::try_new_authoritative(
                log.as_ref(),
                DeltaSnapshotConfig::default(),
                Some(11),
            )
            .await
            .unwrap(),
        );
        let downgrade = Downgrade {
            snapshot,
            log,
            user_metadata: None,
            session_timezone: sail_common::datetime::timezone::SparkTimeZone::FixedOffset(0),
        };
        assert!(
            downgrade
                .historical_traces(&TableFeature::DeletionVectors)
                .await
                .unwrap()
        );

        // Clean checkpoint 10 WITH 10.json containing a DV remove -> traces still detected in 10.json.
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let log = default_logstore(
            store.clone(),
            store.clone(),
            &Url::parse("memory:///clean_cp_with_dv_json/").unwrap(),
            &StorageConfig,
        );
        write_classic_checkpoint_file(
            10,
            ReconciledCheckpointState {
                protocol: Some(protocol),
                metadata: Some(clean_metadata),
                ..Default::default()
            },
            store.clone(),
        )
        .await
        .unwrap();
        put_commit(
            &store,
            10,
            &[Action::Remove(Remove {
                path: "part-0.parquet".to_string(),
                data_change: false,
                deletion_vector: Some(DeletionVectorDescriptor {
                    storage_type: StorageType::UuidRelativePath,
                    path_or_inline_dv: "ab^-aqEH.-t@S}K{vb[*k^".to_string(),
                    offset: Some(1),
                    size_in_bytes: 40,
                    cardinality: 1,
                }),
                ..Default::default()
            })],
        )
        .await;
        put_commit(&store, 11, &[Action::CommitInfo(CommitInfo::default())]).await;
        let snapshot = Arc::new(
            DeltaSnapshot::try_new_authoritative(
                log.as_ref(),
                DeltaSnapshotConfig::default(),
                Some(11),
            )
            .await
            .unwrap(),
        );
        let downgrade = Downgrade {
            snapshot,
            log,
            user_metadata: None,
            session_timezone: sail_common::datetime::timezone::SparkTimeZone::FixedOffset(0),
        };
        assert!(
            downgrade
                .historical_traces(&TableFeature::DeletionVectors)
                .await
                .unwrap()
        );
    }
}
