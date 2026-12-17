// SPDX-License-Identifier: Apache-2.0
// SPDX-FileComment: Credit: https://github.com/delta-io/delta/blob/v4.5.0/spark/src/main/scala/org/apache/spark/sql/delta/TableFeature.scala
// SPDX-FileComment: Credit: https://github.com/delta-io/delta/blob/v4.5.0/spark/src/main/scala/org/apache/spark/sql/delta/commands/alterDeltaTableCommands.scala

use std::time::Duration;

use chrono::Utc;
use datafusion::common::{Result, exec_err};
use uuid::Uuid;

use super::{Downgrade, DropFeature};
use crate::checkpoint::{create_checkpoint_for, read_checkpoint_rows_from_checkpoint_files};
use crate::delta_log::cleanup::cleanup_expired_delta_log_files;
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
        create_checkpoint_for(version, self.log.as_ref(), Uuid::new_v4()).await?;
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
        cleanup_expired_delta_log_files(&self.snapshot, self.log.as_ref(), cutoff, None).await?;
        Ok(())
    }

    // Retained history must start at zero or a complete checkpoint and contain every
    // subsequent commit. A gap must never count as evidence that the feature is gone.
    async fn first_retained_version(&self) -> Result<i64> {
        let entries = list_delta_log_entries_from(self.log.object_store(None), 0).await?;
        let mut versions: Vec<_> = entries
            .iter()
            .filter_map(|m| parse_commit_version_from_location(&m.location))
            .filter(|v| *v <= self.snapshot.version())
            .collect();
        versions.sort_unstable();
        let Some(&first) = versions.first() else {
            return exec_err!("Missing Delta history during DROP FEATURE");
        };
        if versions.last() != Some(&self.snapshot.version())
            || versions.windows(2).any(|pair| pair[1] != pair[0] + 1)
            || (first > 0
                && !complete_checkpoint_file_sets(entries)
                    .iter()
                    .any(|set| set.version() == first))
        {
            return exec_err!("Incomplete Delta history during DROP FEATURE");
        }
        Ok(first)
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
        if self.first_retained_version().await? < protected {
            self.barrier().await?;
            self.truncate_expired_logs().await?;
            if self.first_retained_version().await? < protected {
                return exec_err!(
                    "[DELTA_FEATURE_DROP_CHECKPOINT_PROTECTION_WAIT_FOR_RETENTION_PERIOD] Protected history has not expired. Retry after {RETENTION}."
                );
            }
        }
        Ok(())
    }

    async fn historical_traces(&self, feature: &TableFeature) -> Result<bool> {
        let first = self.first_retained_version().await?;
        let snapshot = DeltaSnapshot::try_new_authoritative(
            self.log.as_ref(),
            self.snapshot.load_config().clone(),
            Some(first),
        )
        .await?;
        // Ignore pre-boundary tombstones in the earliest retained checkpoint.
        if metadata_uses(snapshot.metadata(), feature)?
            || (*feature == TableFeature::DeletionVectors
                && snapshot.adds().iter().any(|a| a.deletion_vector.is_some()))
        {
            return Ok(true);
        }
        for v in first..=self.snapshot.version() {
            let Some(bytes) = self.log.read_commit_entry(v).await? else {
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
