// SPDX-License-Identifier: Apache-2.0
// SPDX-FileComment: Credit: https://github.com/delta-io/delta-rs/blob/1f0b4d0965a85400c1effc6e9b4c7ebbb6795978/crates/core/src/kernel/transaction/mod.rs
// SPDX-FileAttributionText: License: https://github.com/delta-io/delta-rs/blob/5575ad16bf641420404611d65f4ad7626e9acb16/LICENSE.txt
// SPDX-FileCopyrightText: Copyright (2020) QP Hou and a number of other contributors.
// SPDX-FileCopyrightText: Portions Copyright (2025) LakeSail, Inc.
// SPDX-FileContributor: Modified by LakeSail, Inc. in 2025

use std::borrow::Cow;
use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use async_trait::async_trait;
use bytes::Bytes;
use chrono::Utc;
use datafusion::prelude::SessionConfig;
use futures::future::BoxFuture;
use log::*;
use object_store::{Error as ObjectStoreError, ObjectStoreExt, PutMode, PutOptions};
use sail_common_datafusion::catalog::delta::DeltaCreatedVersion;
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use serde_json::Value;
use uuid::Uuid;

use crate::checkpoint::{
    create_checkpoint_for, create_log_compaction_for, should_create_compaction,
};
use crate::delta_log::cleanup::cleanup_expired_delta_log_files;
use crate::delta_log::{CommitOrBytes, LogStoreRef, ObjectStoreRef, resolve_version_timestamp};
use crate::options::{AllFilesInCrc, session_user_metadata};
use crate::snapshot::{CatalogManagedCommitSet, DeltaSnapshotConfig};
use crate::spec::checksum::DeletionVectorChecksumStats;
use crate::spec::{
    Action, CLUSTERING_DOMAIN_NAME, CommitAction, DeletedRecordCountsHistogram, DeltaError,
    DeltaOperation, DeltaResult, ExistingClusteringContext, FileSizeHistogram, LogicalFileKey,
    MATERIALIZED_ROW_COMMIT_VERSION_COLUMN_NAME_KEY,
    MATERIALIZED_ROW_COMMIT_VERSION_COLUMN_NAME_PREFIX, MATERIALIZED_ROW_ID_COLUMN_NAME_KEY,
    MATERIALIZED_ROW_ID_COLUMN_NAME_PREFIX, Metadata, Protocol, SaveMode, TableFeature,
    Transaction, VersionChecksum, checksum_path, clustering_columns, commit_path,
    deletion_vectors_readable, deletion_vectors_writable, logical_file_key, row_tracking_enabled,
    row_tracking_suspended, staged_commit_path, temp_commit_path,
};
pub use crate::spec::{CommitConflictError, TransactionError};
use crate::table::DeltaSnapshot;
pub use crate::transaction::conflict_checker::CommitReadScope;
pub(crate) use crate::transaction::conflict_checker::{
    PreparedConflictChecker, WinningCommitSummary, effective_isolation_level,
};
pub(crate) use crate::transaction::partition_predicate::extract_add_partition_key;

pub(crate) mod clustering;
mod conflict_checker;
mod partition_predicate;
mod protocol;
pub(crate) mod row_tracking;

pub use protocol::INSTANCE as PROTOCOL;

pub(crate) const DEFAULT_RETRIES: usize = 15;

pub(crate) async fn commit_retry_backoff(attempt_number: usize) {
    let shift = attempt_number.saturating_sub(1).min(5) as u32;
    let base_ms = 5u64.saturating_mul(1u64 << shift);
    let jitter_ms = (Uuid::new_v4().as_u128() as u64) % base_ms.max(1);
    let sleep_ms = base_ms.saturating_add(jitter_ms).min(250);
    tokio::time::sleep(std::time::Duration::from_millis(sleep_ms)).await;
}

#[derive(Default, Debug, PartialEq, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CommitMetrics {
    pub num_retries: u64,
}

#[derive(Default, Debug, PartialEq, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Metrics {
    pub num_retries: u64,
    pub new_checkpoint_created: bool,
    pub num_log_files_cleaned_up: u64,
}

/// Metrics serialized as `commitInfo.operationMetrics`. `None` fields are omitted.
#[derive(Default, Debug, PartialEq, Clone)]
pub struct OperationMetrics {
    pub num_files: Option<u64>,
    pub num_output_rows: Option<u64>,
    pub num_output_bytes: Option<u64>,
    pub execution_time_ms: Option<u64>,
    pub materialize_source_time_ms: Option<u64>,
    pub scan_time_ms: Option<u64>,
    pub rewrite_time_ms: Option<u64>,
    pub write_time_ms: Option<u64>,
    pub num_removed_files: Option<u64>,
    pub num_added_files: Option<u64>,
    pub num_output_files: Option<u64>,
    pub num_added_bytes: Option<u64>,
    pub num_removed_bytes: Option<u64>,
    pub num_added_change_files: Option<u64>,
    pub change_file_bytes: Option<u64>,
    pub num_deleted_rows: Option<u64>,
    pub num_updated_rows: Option<u64>,
    pub num_copied_rows: Option<u64>,
    pub num_touched_rows: Option<u64>,
    pub num_source_rows: Option<u64>,
    pub num_target_rows_inserted: Option<u64>,
    pub num_target_rows_updated: Option<u64>,
    pub num_target_rows_matched_updated: Option<u64>,
    pub num_target_rows_not_matched_by_source_updated: Option<u64>,
    pub num_target_rows_deleted: Option<u64>,
    pub num_target_rows_matched_deleted: Option<u64>,
    pub num_target_rows_not_matched_by_source_deleted: Option<u64>,
    pub num_target_rows_copied: Option<u64>,
    pub num_target_files_added: Option<u64>,
    pub num_target_files_removed: Option<u64>,
    pub num_target_bytes_added: Option<u64>,
    pub num_target_bytes_removed: Option<u64>,
    pub num_target_change_files_added: Option<u64>,
    pub num_target_change_file_bytes: Option<u64>,
    pub num_target_deletion_vectors_added: Option<u64>,
    pub num_target_deletion_vectors_updated: Option<u64>,
    pub num_target_deletion_vectors_removed: Option<u64>,
    pub num_deletion_vectors_added: Option<u64>,
    pub num_deletion_vectors_updated: Option<u64>,
    pub num_deletion_vectors_removed: Option<u64>,
    pub extra: HashMap<String, Value>,
}

impl Serialize for OperationMetrics {
    fn serialize<S>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        self.clone().into_map().serialize(serializer)
    }
}

impl<'de> Deserialize<'de> for OperationMetrics {
    fn deserialize<D>(deserializer: D) -> std::result::Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        HashMap::<String, Value>::deserialize(deserializer).map(Self::from)
    }
}

impl OperationMetrics {
    pub fn into_map(self) -> HashMap<String, Value> {
        let mut out = self.extra;
        macro_rules! insert_opt {
            ($key:literal, $field:expr_2021) => {
                if let Some(v) = $field {
                    out.insert($key.to_string(), Value::from(v));
                }
            };
        }
        insert_opt!("numFiles", self.num_files);
        insert_opt!("numOutputRows", self.num_output_rows);
        insert_opt!("numOutputBytes", self.num_output_bytes);
        insert_opt!("executionTimeMs", self.execution_time_ms);
        insert_opt!("materializeSourceTimeMs", self.materialize_source_time_ms);
        insert_opt!("scanTimeMs", self.scan_time_ms);
        insert_opt!("rewriteTimeMs", self.rewrite_time_ms);
        insert_opt!("writeTimeMs", self.write_time_ms);
        insert_opt!("numRemovedFiles", self.num_removed_files);
        insert_opt!("numAddedFiles", self.num_added_files);
        insert_opt!("numOutputFiles", self.num_output_files);
        insert_opt!("numAddedBytes", self.num_added_bytes);
        insert_opt!("numRemovedBytes", self.num_removed_bytes);
        insert_opt!("numAddedChangeFiles", self.num_added_change_files);
        insert_opt!("changeFileBytes", self.change_file_bytes);
        insert_opt!("numDeletedRows", self.num_deleted_rows);
        insert_opt!("numUpdatedRows", self.num_updated_rows);
        insert_opt!("numCopiedRows", self.num_copied_rows);
        insert_opt!("numTouchedRows", self.num_touched_rows);
        insert_opt!("numSourceRows", self.num_source_rows);
        insert_opt!("numTargetRowsInserted", self.num_target_rows_inserted);
        insert_opt!("numTargetRowsUpdated", self.num_target_rows_updated);
        insert_opt!(
            "numTargetRowsMatchedUpdated",
            self.num_target_rows_matched_updated
        );
        insert_opt!(
            "numTargetRowsNotMatchedBySourceUpdated",
            self.num_target_rows_not_matched_by_source_updated
        );
        insert_opt!("numTargetRowsDeleted", self.num_target_rows_deleted);
        insert_opt!(
            "numTargetRowsMatchedDeleted",
            self.num_target_rows_matched_deleted
        );
        insert_opt!(
            "numTargetRowsNotMatchedBySourceDeleted",
            self.num_target_rows_not_matched_by_source_deleted
        );
        insert_opt!("numTargetRowsCopied", self.num_target_rows_copied);
        insert_opt!("numTargetFilesAdded", self.num_target_files_added);
        insert_opt!("numTargetFilesRemoved", self.num_target_files_removed);
        insert_opt!("numTargetBytesAdded", self.num_target_bytes_added);
        insert_opt!("numTargetBytesRemoved", self.num_target_bytes_removed);
        insert_opt!(
            "numTargetChangeFilesAdded",
            self.num_target_change_files_added
        );
        insert_opt!(
            "numTargetChangeFileBytes",
            self.num_target_change_file_bytes
        );
        insert_opt!(
            "numTargetDeletionVectorsAdded",
            self.num_target_deletion_vectors_added
        );
        insert_opt!(
            "numTargetDeletionVectorsUpdated",
            self.num_target_deletion_vectors_updated
        );
        insert_opt!(
            "numTargetDeletionVectorsRemoved",
            self.num_target_deletion_vectors_removed
        );
        insert_opt!("numDeletionVectorsAdded", self.num_deletion_vectors_added);
        insert_opt!(
            "numDeletionVectorsUpdated",
            self.num_deletion_vectors_updated
        );
        insert_opt!(
            "numDeletionVectorsRemoved",
            self.num_deletion_vectors_removed
        );
        out
    }

    pub fn merge(&mut self, other: Self) {
        fn merge_opt(target: &mut Option<u64>, source: Option<u64>) {
            if let Some(source) = source {
                let merged = target.unwrap_or_default().saturating_add(source);
                *target = Some(merged);
            }
        }

        merge_opt(&mut self.num_files, other.num_files);
        merge_opt(&mut self.num_output_rows, other.num_output_rows);
        merge_opt(&mut self.num_output_bytes, other.num_output_bytes);
        merge_opt(&mut self.execution_time_ms, other.execution_time_ms);
        merge_opt(
            &mut self.materialize_source_time_ms,
            other.materialize_source_time_ms,
        );
        merge_opt(&mut self.scan_time_ms, other.scan_time_ms);
        merge_opt(&mut self.rewrite_time_ms, other.rewrite_time_ms);
        merge_opt(&mut self.write_time_ms, other.write_time_ms);
        merge_opt(&mut self.num_removed_files, other.num_removed_files);
        merge_opt(&mut self.num_added_files, other.num_added_files);
        merge_opt(&mut self.num_output_files, other.num_output_files);
        merge_opt(&mut self.num_added_bytes, other.num_added_bytes);
        merge_opt(&mut self.num_removed_bytes, other.num_removed_bytes);
        merge_opt(
            &mut self.num_added_change_files,
            other.num_added_change_files,
        );
        merge_opt(&mut self.change_file_bytes, other.change_file_bytes);
        merge_opt(&mut self.num_deleted_rows, other.num_deleted_rows);
        merge_opt(&mut self.num_updated_rows, other.num_updated_rows);
        merge_opt(&mut self.num_copied_rows, other.num_copied_rows);
        merge_opt(&mut self.num_touched_rows, other.num_touched_rows);
        merge_opt(&mut self.num_source_rows, other.num_source_rows);
        merge_opt(
            &mut self.num_target_rows_inserted,
            other.num_target_rows_inserted,
        );
        merge_opt(
            &mut self.num_target_rows_updated,
            other.num_target_rows_updated,
        );
        merge_opt(
            &mut self.num_target_rows_matched_updated,
            other.num_target_rows_matched_updated,
        );
        merge_opt(
            &mut self.num_target_rows_not_matched_by_source_updated,
            other.num_target_rows_not_matched_by_source_updated,
        );
        merge_opt(
            &mut self.num_target_rows_deleted,
            other.num_target_rows_deleted,
        );
        merge_opt(
            &mut self.num_target_rows_matched_deleted,
            other.num_target_rows_matched_deleted,
        );
        merge_opt(
            &mut self.num_target_rows_not_matched_by_source_deleted,
            other.num_target_rows_not_matched_by_source_deleted,
        );
        merge_opt(
            &mut self.num_target_rows_copied,
            other.num_target_rows_copied,
        );
        merge_opt(
            &mut self.num_target_files_added,
            other.num_target_files_added,
        );
        merge_opt(
            &mut self.num_target_files_removed,
            other.num_target_files_removed,
        );
        merge_opt(
            &mut self.num_target_bytes_added,
            other.num_target_bytes_added,
        );
        merge_opt(
            &mut self.num_target_bytes_removed,
            other.num_target_bytes_removed,
        );
        merge_opt(
            &mut self.num_target_change_files_added,
            other.num_target_change_files_added,
        );
        merge_opt(
            &mut self.num_target_change_file_bytes,
            other.num_target_change_file_bytes,
        );
        merge_opt(
            &mut self.num_target_deletion_vectors_added,
            other.num_target_deletion_vectors_added,
        );
        merge_opt(
            &mut self.num_target_deletion_vectors_updated,
            other.num_target_deletion_vectors_updated,
        );
        merge_opt(
            &mut self.num_target_deletion_vectors_removed,
            other.num_target_deletion_vectors_removed,
        );
        merge_opt(
            &mut self.num_deletion_vectors_added,
            other.num_deletion_vectors_added,
        );
        merge_opt(
            &mut self.num_deletion_vectors_updated,
            other.num_deletion_vectors_updated,
        );
        merge_opt(
            &mut self.num_deletion_vectors_removed,
            other.num_deletion_vectors_removed,
        );

        self.extra.extend(other.extra);
    }

    /// Derive operation-specific metrics from generic counters. Call once at commit time.
    pub fn finalize_for(&mut self, operation: &crate::spec::DeltaOperation) {
        use crate::spec::DeltaOperation;

        match operation {
            DeltaOperation::Truncate {} => {
                self.num_deleted_rows = self.num_touched_rows.take();
                self.scan_time_ms = None;
            }
            DeltaOperation::Delete { .. } => {
                if self.num_copied_rows.is_none() {
                    self.num_copied_rows = self.num_output_rows;
                }
                if self.num_deleted_rows.is_none()
                    && let (Some(touched), Some(copied)) =
                        (self.num_touched_rows, self.num_copied_rows)
                {
                    self.num_deleted_rows = Some(touched.saturating_sub(copied));
                }
                if self.rewrite_time_ms.is_none() {
                    self.rewrite_time_ms = self.write_time_ms;
                }
                self.num_added_change_files.get_or_insert(0);
                self.num_deletion_vectors_added.get_or_insert(0);
                self.num_deletion_vectors_updated.get_or_insert(0);
                if self.num_deletion_vectors_removed.is_none() {
                    self.num_deletion_vectors_removed = self.num_deletion_vectors_updated;
                }
            }
            DeltaOperation::Update { .. } => {
                if self.num_copied_rows.is_none() {
                    self.num_copied_rows = self.num_output_rows;
                }
                if self.num_updated_rows.is_none()
                    && let (Some(touched), Some(copied)) =
                        (self.num_touched_rows, self.num_copied_rows)
                {
                    self.num_updated_rows = Some(touched.saturating_sub(copied));
                }
                if let (Some(updated), Some(copied)) = (self.num_updated_rows, self.num_copied_rows)
                {
                    self.num_touched_rows = Some(updated.saturating_add(copied));
                }
                if self.rewrite_time_ms.is_none() {
                    self.rewrite_time_ms = self.write_time_ms;
                }
            }
            DeltaOperation::Merge { .. } => {
                if self.num_target_files_added.is_none() {
                    self.num_target_files_added = self.num_added_files;
                }
                if self.num_target_files_removed.is_none() {
                    self.num_target_files_removed = self.num_removed_files;
                }
                if self.num_target_bytes_added.is_none() {
                    self.num_target_bytes_added = self.num_added_bytes;
                }
                if self.num_target_bytes_removed.is_none() {
                    self.num_target_bytes_removed = self.num_removed_bytes;
                }
                if self.rewrite_time_ms.is_none() {
                    self.rewrite_time_ms = self.write_time_ms;
                }
                if self.num_target_rows_deleted.is_none()
                    && let (Some(touched), Some(copied), Some(updated)) = (
                        self.num_touched_rows,
                        self.num_target_rows_copied,
                        self.num_target_rows_updated,
                    )
                {
                    self.num_target_rows_deleted =
                        Some(touched.saturating_sub(copied.saturating_add(updated)));
                }
                self.num_target_rows_inserted.get_or_insert(0);
                self.num_target_rows_updated.get_or_insert(0);
                self.num_target_rows_deleted.get_or_insert(0);
                self.num_target_rows_copied.get_or_insert(0);
                if self.num_output_rows.is_none() {
                    self.num_output_rows = Some(
                        self.num_target_rows_inserted.unwrap_or_default()
                            + self.num_target_rows_updated.unwrap_or_default()
                            + self.num_target_rows_copied.unwrap_or_default(),
                    );
                }
                if self.num_source_rows.is_none() {
                    self.num_source_rows = Some(
                        self.num_target_rows_inserted.unwrap_or_default()
                            + self.num_target_rows_updated.unwrap_or_default()
                            + self.num_target_rows_deleted.unwrap_or_default(),
                    );
                }
                self.num_target_change_files_added
                    .get_or_insert(self.num_added_change_files.take().unwrap_or_default());
                self.num_target_change_file_bytes = self
                    .num_target_change_file_bytes
                    .or(self.change_file_bytes.take());
                self.num_target_deletion_vectors_added.get_or_insert(0);
                self.num_target_deletion_vectors_updated.get_or_insert(0);
                if self.num_target_deletion_vectors_removed.is_none() {
                    self.num_target_deletion_vectors_removed =
                        self.num_target_deletion_vectors_updated;
                }
            }
            DeltaOperation::FileSystemCheck { .. } => {
                self.num_added_files = None;
                self.num_added_bytes = None;
                self.num_output_rows = None;
                self.num_output_bytes = None;
                self.num_output_files = None;
            }
            DeltaOperation::Clone { .. }
            | DeltaOperation::Convert { .. }
            | DeltaOperation::Restore { .. }
            | DeltaOperation::Write { .. }
            | DeltaOperation::DynamicPartitionOverwrite { .. }
            | DeltaOperation::Create { .. }
            | DeltaOperation::SetTableProperties { .. }
            | DeltaOperation::AddConstraint { .. }
            | DeltaOperation::DropConstraint { .. }
            | DeltaOperation::UnsetTableProperties { .. }
            | DeltaOperation::AddColumns { .. }
            | DeltaOperation::DropColumns { .. }
            | DeltaOperation::RenameColumn { .. }
            | DeltaOperation::ReplaceColumns { .. }
            | DeltaOperation::AlterColumn { .. }
            | DeltaOperation::ClusterBy { .. }
            | DeltaOperation::Optimize { .. }
            | DeltaOperation::Reorg { .. }
            | DeltaOperation::DropFeature { .. }
            | DeltaOperation::UnsetFeatureProperties { .. }
            | DeltaOperation::EmptyCommit {}
            | DeltaOperation::DeletionVectorTombstones {}
            | DeltaOperation::DomainMetadataCleanup { .. }
            | DeltaOperation::RowTrackingUnbackfill {}
            | DeltaOperation::VacuumStart { .. }
            | DeltaOperation::VacuumEnd {} => {}
        }
    }
}

impl From<HashMap<String, Value>> for OperationMetrics {
    fn from(mut value: HashMap<String, Value>) -> Self {
        fn take_u64(map: &mut HashMap<String, Value>, key: &str) -> Option<u64> {
            match map.remove(key) {
                Some(Value::Number(n)) => n.as_u64(),
                Some(other) => {
                    map.insert(key.to_string(), other);
                    None
                }
                None => None,
            }
        }

        let num_files = take_u64(&mut value, "numFiles");
        let num_output_rows = take_u64(&mut value, "numOutputRows");
        let num_output_bytes = take_u64(&mut value, "numOutputBytes");
        let execution_time_ms = take_u64(&mut value, "executionTimeMs");
        let materialize_source_time_ms = take_u64(&mut value, "materializeSourceTimeMs");
        let scan_time_ms = take_u64(&mut value, "scanTimeMs");
        let rewrite_time_ms = take_u64(&mut value, "rewriteTimeMs");
        let write_time_ms = take_u64(&mut value, "writeTimeMs");
        let num_removed_files = take_u64(&mut value, "numRemovedFiles");
        let num_added_files = take_u64(&mut value, "numAddedFiles");
        let num_output_files = take_u64(&mut value, "numOutputFiles");
        let num_added_bytes = take_u64(&mut value, "numAddedBytes");
        let num_removed_bytes = take_u64(&mut value, "numRemovedBytes");
        let num_added_change_files = take_u64(&mut value, "numAddedChangeFiles");
        let change_file_bytes = take_u64(&mut value, "changeFileBytes");
        let num_deleted_rows = take_u64(&mut value, "numDeletedRows");
        let num_updated_rows = take_u64(&mut value, "numUpdatedRows");
        let num_copied_rows = take_u64(&mut value, "numCopiedRows");
        let num_touched_rows = take_u64(&mut value, "numTouchedRows");
        let num_source_rows = take_u64(&mut value, "numSourceRows");
        let num_target_rows_inserted = take_u64(&mut value, "numTargetRowsInserted");
        let num_target_rows_updated = take_u64(&mut value, "numTargetRowsUpdated");
        let num_target_rows_matched_updated = take_u64(&mut value, "numTargetRowsMatchedUpdated");
        let num_target_rows_not_matched_by_source_updated =
            take_u64(&mut value, "numTargetRowsNotMatchedBySourceUpdated");
        let num_target_rows_deleted = take_u64(&mut value, "numTargetRowsDeleted");
        let num_target_rows_matched_deleted = take_u64(&mut value, "numTargetRowsMatchedDeleted");
        let num_target_rows_not_matched_by_source_deleted =
            take_u64(&mut value, "numTargetRowsNotMatchedBySourceDeleted");
        let num_target_rows_copied = take_u64(&mut value, "numTargetRowsCopied");
        let num_target_files_added = take_u64(&mut value, "numTargetFilesAdded");
        let num_target_files_removed = take_u64(&mut value, "numTargetFilesRemoved");
        let num_target_bytes_added = take_u64(&mut value, "numTargetBytesAdded");
        let num_target_bytes_removed = take_u64(&mut value, "numTargetBytesRemoved");
        let num_target_change_files_added = take_u64(&mut value, "numTargetChangeFilesAdded");
        let num_target_change_file_bytes = take_u64(&mut value, "numTargetChangeFileBytes");
        let num_target_deletion_vectors_added =
            take_u64(&mut value, "numTargetDeletionVectorsAdded");
        let num_target_deletion_vectors_updated =
            take_u64(&mut value, "numTargetDeletionVectorsUpdated");
        let num_target_deletion_vectors_removed =
            take_u64(&mut value, "numTargetDeletionVectorsRemoved");
        let num_deletion_vectors_added = take_u64(&mut value, "numDeletionVectorsAdded");
        let num_deletion_vectors_updated = take_u64(&mut value, "numDeletionVectorsUpdated");
        let num_deletion_vectors_removed = take_u64(&mut value, "numDeletionVectorsRemoved");

        Self {
            num_files,
            num_output_rows,
            num_output_bytes,
            execution_time_ms,
            materialize_source_time_ms,
            scan_time_ms,
            rewrite_time_ms,
            write_time_ms,
            num_removed_files,
            num_added_files,
            num_output_files,
            num_added_bytes,
            num_removed_bytes,
            num_added_change_files,
            change_file_bytes,
            num_deleted_rows,
            num_updated_rows,
            num_copied_rows,
            num_touched_rows,
            num_source_rows,
            num_target_rows_inserted,
            num_target_rows_updated,
            num_target_rows_matched_updated,
            num_target_rows_not_matched_by_source_updated,
            num_target_rows_deleted,
            num_target_rows_matched_deleted,
            num_target_rows_not_matched_by_source_deleted,
            num_target_rows_copied,
            num_target_files_added,
            num_target_files_removed,
            num_target_bytes_added,
            num_target_bytes_removed,
            num_target_change_files_added,
            num_target_change_file_bytes,
            num_target_deletion_vectors_added,
            num_target_deletion_vectors_updated,
            num_target_deletion_vectors_removed,
            num_deletion_vectors_added,
            num_deletion_vectors_updated,
            num_deletion_vectors_removed,
            extra: value,
        }
    }
}

/// Writes the actions of a commit with a line terminator after every action, as Delta Spark
/// does, so that a writer that copies the lines of a commit writes the same bytes.
fn actions_to_log_bytes(actions: &[CommitAction]) -> Result<Bytes, TransactionError> {
    let mut buf: Vec<u8> = Vec::new();
    for action in actions {
        serde_json::to_writer(&mut buf, action)
            .map_err(|e| TransactionError::SerializeLogJson { json_err: e })?;
        buf.push(b'\n');
    }
    Ok(Bytes::from(buf))
}

#[derive(Debug)]
pub struct CommitData {
    pub actions: Vec<CommitAction>,
    pub operation: DeltaOperation,
}

impl CommitData {
    pub fn new(
        mut actions: Vec<CommitAction>,
        operation: DeltaOperation,
        mut app_metadata: HashMap<String, Value>,
        operation_metrics: OperationMetrics,
        app_transactions: Vec<Transaction>,
        user_metadata: Option<String>,
        reads_target_table: bool,
    ) -> Self {
        let is_blind_append = Self::is_blind_append(&actions, &operation, reads_target_table);
        let mut commit_info = actions
            .iter()
            .find_map(|action| match action {
                CommitAction::CommitInfo(info) => Some(info.clone()),
                _ => None,
            })
            .unwrap_or_else(|| operation.get_commit_info());
        if let Some(value) = user_metadata {
            commit_info.user_metadata = Some(value);
        }
        if commit_info.in_commit_timestamp.is_none() {
            commit_info.in_commit_timestamp = commit_info
                .info
                .remove("inCommitTimestamp")
                .and_then(|value| value.as_i64());
        } else {
            commit_info.info.remove("inCommitTimestamp");
        }
        for raw_tags in [commit_info.info.remove("tags"), app_metadata.remove("tags")]
            .into_iter()
            .flatten()
        {
            if let Value::Object(map) = raw_tags {
                let tags = commit_info.tags.get_or_insert_with(HashMap::new);
                for (key, value) in map {
                    if let Value::String(value) = value {
                        tags.insert(key, value);
                    }
                }
            }
        }
        commit_info.is_blind_append = Some(is_blind_append);
        app_metadata
            .entry("clientVersion".to_string())
            .or_insert_with(|| {
                Value::String(format!("sail-delta-lake.{}", env!("CARGO_PKG_VERSION")))
            });
        // Merge operationMetrics into the final commitInfo.info.
        // If the caller also provided `operationMetrics` in app metadata, merge both.
        let mut merged_operation_metrics: HashMap<String, Value> = HashMap::new();
        if let Some(Value::Object(obj)) = commit_info.info.get("operationMetrics").cloned() {
            merged_operation_metrics.extend(obj);
        }
        if let Some(Value::Object(obj)) = app_metadata.get("operationMetrics").cloned() {
            merged_operation_metrics.extend(obj);
        }
        merged_operation_metrics.extend(operation_metrics.into_map());

        // Merge base info + app metadata (app metadata wins on conflicts).
        let mut merged_info = commit_info.info.clone();
        merged_info.extend(app_metadata.clone());
        if matches!(
            operation,
            DeltaOperation::Write { .. } | DeltaOperation::DynamicPartitionOverwrite { .. }
        ) {
            let data_change = actions.iter().any(|action| match action {
                CommitAction::Add(add) => add.data_change,
                CommitAction::Remove(remove) => remove.data_change,
                _ => false,
            });
            merged_info.insert("dataChange".to_string(), Value::Bool(data_change));
        }
        if Self::actions_enable_catalog_managed(&actions) {
            merged_info
                .entry("txnId".to_string())
                .or_insert_with(|| Value::String(Uuid::new_v4().to_string()));
        }
        if !merged_operation_metrics.is_empty() {
            merged_info.insert(
                "operationMetrics".to_string(),
                Value::Object(merged_operation_metrics.into_iter().collect()),
            );
        }
        commit_info.info = merged_info;
        actions.retain(|action| !matches!(action, CommitAction::CommitInfo(_)));
        actions.insert(0, CommitAction::CommitInfo(commit_info));

        for txn in &app_transactions {
            actions.push(CommitAction::Txn(txn.clone()));
        }

        Self { actions, operation }
    }

    fn commit_info(&self) -> Option<&crate::spec::CommitInfo> {
        self.actions.iter().find_map(|action| match action {
            CommitAction::CommitInfo(info) => Some(info),
            _ => None,
        })
    }

    fn version_checksum_txn_id(&self) -> Option<String> {
        self.commit_info().and_then(|info| {
            info.info
                .get("txnId")
                .and_then(Value::as_str)
                .map(str::to_owned)
        })
    }

    fn version_checksum_in_commit_timestamp(&self) -> Option<i64> {
        self.commit_info().and_then(|info| info.in_commit_timestamp)
    }

    pub(crate) fn is_blind_append(
        actions: &[CommitAction],
        operation: &DeltaOperation,
        reads_target_table: bool,
    ) -> bool {
        if reads_target_table {
            return false;
        }
        match operation {
            DeltaOperation::Write {
                mode: SaveMode::Append,
                predicate,
                ..
            } if predicate.is_none() => actions.iter().all(|action| {
                matches!(
                    action,
                    CommitAction::Add(_) | CommitAction::Txn(_) | CommitAction::CommitInfo(_)
                )
            }),
            _ => false,
        }
    }

    fn actions_enable_catalog_managed(actions: &[CommitAction]) -> bool {
        actions.iter().any(|action| {
            let CommitAction::Protocol(protocol) = action else {
                return false;
            };
            protocol.is_catalog_managed()
        })
    }
}

async fn write_tmp_commit(log_entry: Bytes, store: ObjectStoreRef) -> DeltaResult<CommitOrBytes> {
    let token = uuid::Uuid::new_v4().to_string();
    let path = temp_commit_path(&token);
    store.put(&path, log_entry.into()).await?;
    Ok(CommitOrBytes::TmpCommit(path))
}

async fn prepare_commit_or_bytes(
    log_store: &LogStoreRef,
    operation_id: Uuid,
    actions: &[CommitAction],
) -> DeltaResult<CommitOrBytes> {
    let log_entry = actions_to_log_bytes(actions)?;
    if ["LakeFSLogStore", "DefaultLogStore"].contains(&log_store.name().as_str()) {
        Ok(CommitOrBytes::LogBytes(log_entry))
    } else {
        write_tmp_commit(log_entry, log_store.object_store(Some(operation_id))).await
    }
}

async fn previous_effective_commit_timestamp(
    log_store: &LogStoreRef,
    snapshot: Option<&Arc<DeltaSnapshot>>,
    catalog_managed_commits: Option<&CatalogManagedCommitSet>,
) -> DeltaResult<Option<i64>> {
    let Some(snapshot) = snapshot else {
        return Ok(None);
    };
    let catalog_managed_commits =
        catalog_managed_commits.or(snapshot.load_config().catalog_managed_commits.as_ref());
    resolve_version_timestamp(
        log_store.as_ref(),
        snapshot.version(),
        snapshot.version_timestamp(snapshot.version()),
        snapshot.protocol(),
        snapshot.metadata(),
        catalog_managed_commits,
    )
    .await
    .map(Some)
}

fn find_last_protocol_and_metadata(
    actions: &[CommitAction],
) -> (Option<&Protocol>, Option<&Metadata>) {
    let mut protocol = None;
    let mut metadata = None;
    for action in actions.iter().rev() {
        match action {
            CommitAction::Protocol(p) if protocol.is_none() => protocol = Some(p),
            CommitAction::Metadata(m) if metadata.is_none() => metadata = Some(m),
            _ => {}
        }
        if protocol.is_some() && metadata.is_some() {
            break;
        }
    }
    (protocol, metadata)
}

/// Resolves the effective protocol and metadata from a slice of commit actions
/// and an optional read snapshot in a single reverse scan without cloning actions.
pub(super) fn effective_protocol_and_metadata_for_commit<'a>(
    actions: &'a [CommitAction],
    read_snapshot: Option<&'a DeltaSnapshot>,
) -> Option<(&'a Protocol, &'a Metadata)> {
    let (protocol, metadata) = find_last_protocol_and_metadata(actions);
    let protocol = protocol.or_else(|| read_snapshot.map(|snapshot| snapshot.protocol()))?;
    let metadata = metadata.or_else(|| read_snapshot.map(|snapshot| snapshot.metadata()))?;
    Some((protocol, metadata))
}

fn effective_protocol_and_metadata_cow<'a>(
    actions: &[CommitAction],
    read_snapshot: Option<&'a DeltaSnapshot>,
) -> Option<(Cow<'a, Protocol>, Cow<'a, Metadata>)> {
    let (protocol, metadata) = find_last_protocol_and_metadata(actions);
    let protocol = protocol
        .map(|p| Cow::Owned(p.clone()))
        .or_else(|| read_snapshot.map(|snapshot| Cow::Borrowed(snapshot.protocol())))?;
    let metadata = metadata
        .map(|m| Cow::Owned(m.clone()))
        .or_else(|| read_snapshot.map(|snapshot| Cow::Borrowed(snapshot.metadata())))?;
    Some((protocol, metadata))
}

fn is_generated_materialized_column_value(key: &str, value: &str) -> bool {
    match key {
        MATERIALIZED_ROW_ID_COLUMN_NAME_KEY => {
            value.starts_with(MATERIALIZED_ROW_ID_COLUMN_NAME_PREFIX)
        }
        MATERIALIZED_ROW_COMMIT_VERSION_COLUMN_NAME_KEY => {
            value.starts_with(MATERIALIZED_ROW_COMMIT_VERSION_COLUMN_NAME_PREFIX)
        }
        _ => false,
    }
}

/// Whether two table configurations are the same, except for differing generated names
/// (`_row-id-col-*` / `_row-commit-version-col-*`) of the materialized row tracking columns.
fn same_configuration_for_create(
    left: &HashMap<String, String>,
    right: &HashMap<String, String>,
) -> bool {
    if left.len() != right.len() {
        return false;
    }
    left.iter().all(|(key, left_value)| {
        let Some(right_value) = right.get(key) else {
            return false;
        };
        left_value == right_value
            || (is_generated_materialized_column_value(key, left_value)
                && is_generated_materialized_column_value(key, right_value))
    })
}

/// Returns `true` if `existing` and `new_metadata` represent the same table definition for a
/// concurrent or idempotent table creation, ignoring only differing generated materialized
/// row-tracking column names.
pub(crate) fn create_metadata_matches(
    create_metadata: &Metadata,
    existing_metadata: &Metadata,
    catalog_managed: bool,
) -> DeltaResult<bool> {
    let create_schema = create_metadata.parse_schema()?;
    let existing_schema = existing_metadata.parse_schema()?;
    let schema_matches = if catalog_managed {
        // The JSON form is compared, as the order of the fields is part of it.
        let fields = |schema| {
            serde_json::to_value(crate::schema::column_mapping_metadata_only(schema))
                .map_err(|e| DeltaError::generic(e.to_string()))
        };
        fields(&create_schema)? == fields(&existing_schema)?
            && crate::schema::column_mapping_mode(create_metadata.configuration())
                == crate::schema::column_mapping_mode(existing_metadata.configuration())
    } else {
        create_schema == existing_schema
    };
    Ok(schema_matches
        && create_metadata.partition_columns() == existing_metadata.partition_columns()
        && (catalog_managed
            || same_configuration_for_create(
                create_metadata.configuration(),
                existing_metadata.configuration(),
            )))
}

/// Checks whether an existing table snapshot has domain metadata that conflicts with a pending
/// creation commit: rejects colliding active `domainMetadata` domains and non-empty or malformed
/// `delta.clustering` columns while allowing adoption of empty `delta.clustering` (`[]`).
pub(crate) fn check_creation_domain_metadata_conflicts(
    snapshot: &DeltaSnapshot,
    actions: &[CommitAction],
) -> Result<(), CommitConflictError> {
    for action in actions {
        if let CommitAction::DomainMetadata(domain) = action
            && snapshot
                .domain_metadata()
                .get(&domain.domain)
                .is_some_and(|existing| !existing.removed)
        {
            return Err(CommitConflictError::ConcurrentDomainMetadata(
                domain.domain.clone(),
            ));
        }
    }

    let has_non_empty_clustering =
        match clustering_columns(snapshot.protocol(), snapshot.domain_metadata()) {
            Ok(columns) => !columns.is_empty(),
            Err(_) => true,
        };
    if has_non_empty_clustering {
        return Err(CommitConflictError::ConcurrentDomainMetadata(
            CLUSTERING_DOMAIN_NAME.to_string(),
        ));
    }

    Ok(())
}

/// Returns the actions of an attempt to commit the actions at the version, on top of the
/// read snapshot, which is the latest snapshot of the table.
async fn finalize_attempt(
    log_store: &LogStoreRef,
    actions: &[CommitAction],
    read_snapshot: Option<&Arc<DeltaSnapshot>>,
    read_version: Option<i64>,
    catalog_managed_commits: Option<&CatalogManagedCommitSet>,
    version: i64,
    operation: &DeltaOperation,
) -> DeltaResult<Vec<CommitAction>> {
    // Phase 1: pre-mutation protocol, metadata, row-tracking, and clustering validation.
    let (pre_protocol, pre_metadata) =
        effective_protocol_and_metadata_for_commit(actions, read_snapshot.map(Arc::as_ref))
            .ok_or_else(|| {
                DeltaError::generic(
                    "Cannot validate commit without effective protocol and metadata",
                )
            })?;
    let clustering_plan = validate_pre_mutation(
        read_snapshot,
        actions,
        pre_protocol,
        pre_metadata,
        operation,
    )?;

    // Phase 2: action synthesis (timestamps, ICT enablement, row tracking, clustering domain).
    let previous_commit_timestamp =
        previous_effective_commit_timestamp(log_store, read_snapshot, catalog_managed_commits)
            .await?;
    let mut finalized_actions = finalize_attempt_actions(
        actions,
        operation,
        read_snapshot,
        read_version,
        version,
        previous_commit_timestamp,
        Utc::now().timestamp_millis(),
    )?;
    let (protocol, metadata) =
        effective_protocol_and_metadata_cow(&finalized_actions, read_snapshot.map(Arc::as_ref))
            .ok_or_else(|| {
                DeltaError::generic(
                    "Cannot validate commit without effective protocol and metadata",
                )
            })?;
    row_tracking::assign_row_tracking(
        &mut finalized_actions,
        read_snapshot,
        protocol.as_ref(),
        metadata.as_ref(),
        version,
        operation,
    )?;
    clustering::finalize_clustering(&mut finalized_actions, clustering_plan)?;

    // Phase 3: final action-set invariants (including duplicate domain metadata, CDC, and DVs).
    validate_final_actions(
        read_snapshot,
        &finalized_actions,
        protocol.as_ref(),
        metadata.as_ref(),
        operation,
    )?;
    Ok(finalized_actions)
}

fn finalized_commit_info(
    actions: &mut [CommitAction],
) -> DeltaResult<&mut crate::spec::CommitInfo> {
    actions
        .iter_mut()
        .find_map(|action| match action {
            CommitAction::CommitInfo(info) => Some(info),
            _ => None,
        })
        .ok_or_else(|| {
            DeltaError::generic("commit actions must contain a commitInfo action".to_string())
        })
}

fn finalize_attempt_actions(
    base_actions: &[CommitAction],
    operation: &DeltaOperation,
    read_snapshot: Option<&Arc<DeltaSnapshot>>,
    read_version: Option<i64>,
    version: i64,
    previous_commit_timestamp: Option<i64>,
    now_ms: i64,
) -> DeltaResult<Vec<CommitAction>> {
    let mut finalized_actions = base_actions.to_vec();
    let old_in_commit_timestamps_enabled = read_snapshot
        .map(|snapshot| snapshot.in_commit_timestamps_enabled())
        .unwrap_or(false);
    let effective_protocol_and_metadata = effective_protocol_and_metadata_for_commit(
        &finalized_actions,
        read_snapshot.map(Arc::as_ref),
    );
    let table_isolation_level = effective_protocol_and_metadata
        .as_ref()
        .map(|(_, metadata)| {
            crate::spec::TableProperties::from(metadata.configuration().iter()).isolation_level()
        })
        .unwrap_or_default();
    let commit_isolation_level =
        effective_isolation_level(&finalized_actions, operation, table_isolation_level);
    let new_in_commit_timestamps_enabled = effective_protocol_and_metadata
        .as_ref()
        .map(|(protocol, metadata)| {
            let table_properties =
                crate::spec::TableProperties::from(metadata.configuration().iter());
            protocol.is_in_commit_timestamps_enabled(&table_properties)
        })
        .unwrap_or(false);
    let mut in_commit_timestamp = None;

    {
        let commit_info = finalized_commit_info(&mut finalized_actions)?;
        commit_info.timestamp = Some(now_ms);
        commit_info.read_version = read_version;
        commit_info.isolation_level = Some(commit_isolation_level);
        commit_info.info.remove("inCommitTimestamp");
        if new_in_commit_timestamps_enabled {
            let min_timestamp = previous_commit_timestamp
                .map(|timestamp| timestamp.saturating_add(1))
                .unwrap_or(now_ms);
            in_commit_timestamp = Some(now_ms.max(min_timestamp));
            commit_info.in_commit_timestamp = in_commit_timestamp;
        } else {
            commit_info.in_commit_timestamp = None;
        }
    }

    if let Some(snapshot) = read_snapshot
        && new_in_commit_timestamps_enabled
        && let Some(metadata) = finalized_actions
            .iter_mut()
            .rev()
            .find_map(|action| match action {
                CommitAction::Metadata(metadata) => Some(metadata),
                _ => None,
            })
    {
        if !old_in_commit_timestamps_enabled {
            if let Some(in_commit_timestamp) = in_commit_timestamp {
                *metadata = metadata
                    .clone()
                    .add_config_key(
                        "delta.inCommitTimestampEnablementVersion".to_string(),
                        version.to_string(),
                    )
                    .add_config_key(
                        "delta.inCommitTimestampEnablementTimestamp".to_string(),
                        in_commit_timestamp.to_string(),
                    );
            }
        } else {
            let config = metadata.configuration();
            let new_ver = config.get("delta.inCommitTimestampEnablementVersion");
            let new_ts = config.get("delta.inCommitTimestampEnablementTimestamp");
            match (snapshot.in_commit_timestamp_enablement(), new_ver, new_ts) {
                (Some((existing_ver, existing_ts)), None, None) => {
                    *metadata = metadata
                        .clone()
                        .add_config_key(
                            "delta.inCommitTimestampEnablementVersion".to_string(),
                            existing_ver.to_string(),
                        )
                        .add_config_key(
                            "delta.inCommitTimestampEnablementTimestamp".to_string(),
                            existing_ts.to_string(),
                        );
                }
                (Some((existing_ver, existing_ts)), Some(v), Some(t))
                    if v.parse::<i64>().ok() == Some(existing_ver)
                        && t.parse::<i64>().ok() == Some(existing_ts) => {}
                (None, None, None) => {}
                _ => {
                    return Err(DeltaError::generic(
                        "Cannot modify or partially unset delta.inCommitTimestampEnablementVersion \
                         or delta.inCommitTimestampEnablementTimestamp while in-commit timestamps \
                         remain enabled",
                    ));
                }
            }
        }
    }

    Ok(finalized_actions)
}

fn table_property_enabled(configuration: &HashMap<String, String>, key: &str) -> bool {
    configuration
        .get(key)
        .is_some_and(|value| value.eq_ignore_ascii_case("true"))
}

fn protocol_supports_legacy_change_data_feed(protocol: &crate::spec::Protocol) -> bool {
    matches!(protocol.min_writer_version(), 4..=6)
}

fn validate_deletion_vector_add_stats(actions: &[CommitAction]) -> DeltaResult<()> {
    for (add, deletion_vector) in actions.iter().filter_map(|action| match action {
        CommitAction::Add(add) => add
            .deletion_vector
            .as_ref()
            .map(|deletion_vector| (add, deletion_vector)),
        _ => None,
    }) {
        let num_records = add
            .num_records()
            .map_err(|error| {
                DeltaError::generic(format!(
                    "Add action `{}` with a deletion vector has invalid stats.numRecords: {error}",
                    add.path
                ))
            })?
            .ok_or_else(|| {
                DeltaError::generic(format!(
                    "Add action `{}` with a deletion vector requires stats.numRecords",
                    add.path
                ))
            })?;
        if num_records < 0 {
            return Err(DeltaError::generic(format!(
                "Add action `{}` with a deletion vector has negative stats.numRecords: {}",
                add.path, num_records
            )));
        }
        if deletion_vector.cardinality < 0 {
            return Err(DeltaError::generic(format!(
                "Add action `{}` has negative deletion vector cardinality: {}",
                add.path, deletion_vector.cardinality
            )));
        }
        if deletion_vector.cardinality > num_records {
            return Err(DeltaError::generic(format!(
                "Add action `{}` has deletion vector cardinality {} greater than stats.numRecords {}",
                add.path, deletion_vector.cardinality, num_records
            )));
        }
    }
    Ok(())
}

fn validate_pre_mutation(
    read_snapshot: Option<&Arc<DeltaSnapshot>>,
    actions: &[CommitAction],
    protocol: &Protocol,
    metadata: &Metadata,
    operation: &DeltaOperation,
) -> DeltaResult<clustering::ClusteringCommitPlan> {
    PROTOCOL.can_write_to_protocol(protocol)?;
    if read_snapshot.is_some_and(|snapshot| !snapshot.protocol().is_catalog_managed())
        && protocol.is_catalog_managed()
    {
        return Err(DeltaError::Unsupported(
            "Upgrading an existing Delta table to catalogManaged is not supported".to_string(),
        ));
    }
    let key = crate::spec::properties::CHECKPOINT_PROTECTION_VERSION;
    if !matches!(
        operation,
        DeltaOperation::DropFeature { .. } | DeltaOperation::UnsetFeatureProperties { .. }
    ) && metadata.configuration().get(key)
        != read_snapshot.and_then(|snapshot| snapshot.metadata().configuration().get(key))
    {
        return Err(DeltaError::generic(
            "Cannot change the checkpoint protection version",
        ));
    }
    let schema = metadata.parse_schema()?;
    PROTOCOL.check_can_write_timestamp_ntz_to_protocol(protocol, &schema)?;
    PROTOCOL.check_can_write_variant_to_protocol(protocol, &schema)?;
    PROTOCOL.check_can_write_variant_shredding_to_protocol(
        protocol,
        table_property_enabled(metadata.configuration(), "delta.enableVariantShredding"),
    )?;

    if actions
        .iter()
        .any(|action| matches!(action, CommitAction::DomainMetadata(_)))
        && !protocol.supports_domain_metadata()
    {
        return Err(TransactionError::TableFeaturesRequired(TableFeature::DomainMetadata).into());
    }

    row_tracking::validate_row_tracking(read_snapshot, protocol, metadata, &schema, operation)?;
    row_tracking::validate_untracked_files_replaced(read_snapshot, actions, protocol, metadata)?;
    if !matches!(
        operation,
        DeltaOperation::DropFeature {
            feature: TableFeature::RowTracking,
            ..
        } | DeltaOperation::DomainMetadataCleanup { .. }
    ) {
        row_tracking::validate_no_manual_row_tracking_domain(actions)?;
    }

    let existing_schema = read_snapshot
        .map(|snapshot| snapshot.metadata().parse_schema())
        .transpose()?;
    let existing_ctx = read_snapshot.map(|snapshot| ExistingClusteringContext {
        protocol: snapshot.protocol(),
        domain_metadata: snapshot.domain_metadata(),
        schema: existing_schema
            .as_ref()
            .map(|schema| (schema, snapshot.effective_column_mapping_mode())),
    });
    clustering::plan_clustering_commit(
        existing_ctx.as_ref(),
        actions,
        protocol,
        metadata,
        &schema,
        operation,
    )
}

fn validate_final_actions(
    read_snapshot: Option<&Arc<DeltaSnapshot>>,
    actions: &[CommitAction],
    protocol: &Protocol,
    metadata: &Metadata,
    operation: &DeltaOperation,
) -> DeltaResult<()> {
    let mut seen_domains = HashSet::new();
    let mut has_cdc = false;
    let mut has_cdc_data_change = false;
    let mut has_deletion_vector = false;
    let mut has_add_deletion_vector = false;
    for action in actions {
        match action {
            CommitAction::DomainMetadata(domain) => {
                if !protocol.supports_domain_metadata() {
                    return Err(TransactionError::TableFeaturesRequired(
                        TableFeature::DomainMetadata,
                    )
                    .into());
                }
                if !seen_domains.insert(domain.domain.as_str()) {
                    return Err(DeltaError::generic(format!(
                        "Commit contains duplicate domainMetadata actions for domain `{}`",
                        domain.domain
                    )));
                }
            }
            CommitAction::Cdc(cdc) => {
                has_cdc = true;
                if cdc.data_change {
                    has_cdc_data_change = true;
                }
            }
            CommitAction::Add(add) if add.deletion_vector.is_some() => {
                has_deletion_vector = true;
                has_add_deletion_vector = true;
            }
            CommitAction::Remove(remove) if remove.deletion_vector.is_some() => {
                has_deletion_vector = true;
            }
            _ => {}
        }
    }

    if has_cdc
        && !protocol_supports_legacy_change_data_feed(protocol)
        && !protocol.supports_writer_feature(&TableFeature::ChangeDataFeed)
    {
        return Err(TransactionError::TableFeaturesRequired(TableFeature::ChangeDataFeed).into());
    }

    if has_deletion_vector
        && !protocol.supports_reader_writer_feature(&TableFeature::DeletionVectors)
    {
        return Err(TransactionError::TableFeaturesRequired(TableFeature::DeletionVectors).into());
    }
    if !matches!(operation, DeltaOperation::Restore { .. })
        && !table_property_enabled(metadata.configuration(), "delta.enableDeletionVectors")
        && has_add_deletion_vector
        && !matches!(
            operation,
            DeltaOperation::Clone {
                is_shallow: true,
                ..
            }
        )
    {
        let existing_deletion_vectors: HashSet<_> = read_snapshot
            .into_iter()
            .flat_map(|snapshot| snapshot.adds())
            .filter(|add| add.deletion_vector.is_some())
            .map(|add| logical_file_key(&add.path, add.deletion_vector.as_ref()))
            .collect();
        let creates_deletion_vector = actions.iter().any(|action| match action {
            CommitAction::Add(add) if add.deletion_vector.is_some() => !existing_deletion_vectors
                .contains(&logical_file_key(&add.path, add.deletion_vector.as_ref())),
            _ => false,
        });
        if creates_deletion_vector {
            return Err(DeltaError::generic(
                "Cannot add a new deletion vector when delta.enableDeletionVectors is not true",
            ));
        }
    }
    validate_deletion_vector_add_stats(actions)?;

    if table_property_enabled(metadata.configuration(), "delta.enableChangeDataFeed") {
        if !protocol_supports_legacy_change_data_feed(protocol)
            && !protocol.supports_writer_feature(&TableFeature::ChangeDataFeed)
        {
            return Err(
                TransactionError::TableFeaturesRequired(TableFeature::ChangeDataFeed).into(),
            );
        }
        crate::change_data_feed::validate_schema(&metadata.parse_schema_arrow()?)
            .map_err(|error| DeltaError::generic(error.to_string()))?;
    }
    if has_cdc_data_change {
        return Err(DeltaError::generic(
            "CDC actions must have dataChange=false",
        ));
    }

    if table_property_enabled(metadata.configuration(), "delta.enableDeletionVectors")
        && !protocol.supports_reader_writer_feature(&TableFeature::DeletionVectors)
    {
        return Err(TransactionError::TableFeaturesRequired(TableFeature::DeletionVectors).into());
    }

    Ok(())
}

#[async_trait]
pub trait CustomExecuteHandler: Send + Sync {
    async fn before_post_commit_hook(
        &self,
        log_store: &LogStoreRef,
        file_operation: bool,
        operation_id: Uuid,
    ) -> DeltaResult<()>;

    async fn after_post_commit_hook(
        &self,
        log_store: &LogStoreRef,
        file_operation: bool,
        operation_id: Uuid,
    ) -> DeltaResult<()>;
}

#[derive(Clone, Debug, Copy)]
/// Properties for post commit hook.
pub struct PostCommitHookProperties {
    all_files_in_crc: Option<AllFilesInCrc>,
    create_checkpoint: bool,
    /// Override the EnableExpiredLogCleanUp setting, if None config setting is used
    cleanup_expired_logs: Option<bool>,
}

pub(crate) const IDENTITY_COMMITINFO_TAG: &str = "delta.identity.schemaUpdate";

#[derive(Clone, Debug)]
/// End user facing interface to be used by operations on the table.
/// Enable controlling commit behaviour and modifying metadata that is written during a commit.
pub struct CommitProperties {
    all_files_in_crc: Option<AllFilesInCrc>,
    pub(crate) app_metadata: HashMap<String, Value>,
    pub(crate) operation_metrics: OperationMetrics,
    pub(crate) app_transaction: Vec<Transaction>,
    pub(crate) user_metadata: Option<String>,
    pub(crate) reads_target_table: bool,
    pub(crate) read_scope: Option<CommitReadScope>,
    max_retries: usize,
    create_checkpoint: bool,
    cleanup_expired_logs: Option<bool>,
}

impl Default for CommitProperties {
    fn default() -> Self {
        Self {
            app_metadata: Default::default(),
            operation_metrics: Default::default(),
            app_transaction: Vec::new(),
            user_metadata: None,
            reads_target_table: false,
            read_scope: None,
            max_retries: DEFAULT_RETRIES,
            all_files_in_crc: None,
            create_checkpoint: true,
            cleanup_expired_logs: None,
        }
    }
}

impl CommitProperties {
    /// Captures current session metadata for this commit and its retries.
    pub(crate) fn from_session_config(config: &SessionConfig) -> datafusion_common::Result<Self> {
        Ok(Self::with_checksum_config(config)?.with_user_metadata(session_user_metadata(config)?))
    }

    pub(crate) fn with_checksum_config(config: &SessionConfig) -> datafusion_common::Result<Self> {
        Ok(Self {
            all_files_in_crc: AllFilesInCrc::from_session(config)?,
            ..Self::default()
        })
    }

    /// Attach operation metrics that will be merged into the Delta log `commitInfo` action
    /// under the `operationMetrics` key.
    pub(crate) fn with_operation_metrics(
        mut self,
        operation_metrics: impl Into<OperationMetrics>,
    ) -> Self {
        self.operation_metrics = operation_metrics.into();
        self
    }

    /// Set the user-defined commit metadata string written to `commitInfo.userMetadata`.
    pub(crate) fn with_user_metadata(mut self, user_metadata: Option<String>) -> Self {
        self.user_metadata = user_metadata;
        self
    }

    /// Attach a string tag written to `commitInfo.tags`.
    pub(crate) fn with_tag(mut self, key: impl Into<String>, value: impl Into<String>) -> Self {
        let entry = self
            .app_metadata
            .entry("tags".to_string())
            .or_insert_with(|| Value::Object(serde_json::Map::new()));
        if !entry.is_object() {
            *entry = Value::Object(serde_json::Map::new());
        }
        if let Value::Object(map) = entry {
            map.insert(key.into(), Value::String(value.into()));
        }
        self
    }

    /// Record whether the committing statement read its own target table at the current snapshot.
    pub(crate) fn with_reads_target_table(mut self, reads_target_table: bool) -> Self {
        self.reads_target_table = reads_target_table;
        self
    }

    /// Explicitly specify the read scope used for optimistic concurrency conflict detection.
    pub(crate) fn with_read_scope(mut self, read_scope: Option<CommitReadScope>) -> Self {
        self.read_scope = read_scope;
        self
    }

    pub(crate) fn with_max_retries(mut self, max_retries: usize) -> Self {
        self.max_retries = max_retries;
        self
    }

    pub(crate) fn max_retries(&self) -> usize {
        self.max_retries
    }

    pub(crate) fn without_checkpoint(mut self) -> Self {
        self.create_checkpoint = false;
        self
    }

    pub(crate) fn create_checkpoint(&self) -> bool {
        self.create_checkpoint
    }
}

// impl CommitProperties {
//     /// Specify metadata the be committed
//     pub fn with_metadata(
//         mut self,
//         metadata: impl IntoIterator<Item = (String, serde_json::Value)>,
//     ) -> Self {
//         self.app_metadata = HashMap::from_iter(metadata);
//         self
//     }

//     /// Specify if it should create a checkpoint when the commit interval condition is met
//     pub fn with_create_checkpoint(mut self, create_checkpoint: bool) -> Self {
//         self.create_checkpoint = create_checkpoint;
//         self
//     }

//     /// Add an additional application transaction to the commit
//     pub fn with_application_transaction(mut self, txn: Transaction) -> Self {
//         self.app_transaction.push(txn);
//         self
//     }

//     /// Override application transactions for the commit
//     pub fn with_application_transactions(mut self, txn: Vec<Transaction>) -> Self {
//         self.app_transaction = txn;
//         self
//     }

//     /// Specify if it should clean up the logs when the logRetentionDuration interval is met
//     pub fn with_cleanup_expired_logs(mut self, cleanup_expired_logs: Option<bool>) -> Self {
//         self.cleanup_expired_logs = cleanup_expired_logs;
//         self
//     }
// }

impl From<CommitProperties> for CommitBuilder {
    fn from(value: CommitProperties) -> Self {
        CommitBuilder {
            max_retries: value.max_retries,
            app_metadata: value.app_metadata,
            operation_metrics: value.operation_metrics,
            post_commit_hook: Some(PostCommitHookProperties {
                all_files_in_crc: value.all_files_in_crc,
                create_checkpoint: value.create_checkpoint,
                cleanup_expired_logs: value.cleanup_expired_logs,
            }),
            app_transaction: value.app_transaction,
            user_metadata: value.user_metadata,
            reads_target_table: value.reads_target_table,
            read_scope: value.read_scope,
            ..Default::default()
        }
    }
}

/// Prepare data to be committed to the Delta log and control how the commit is performed
pub struct CommitBuilder {
    actions: Vec<CommitAction>,
    app_metadata: HashMap<String, Value>,
    operation_metrics: OperationMetrics,
    app_transaction: Vec<Transaction>,
    user_metadata: Option<String>,
    reads_target_table: bool,
    reject_concurrent_creation: bool,
    max_retries: usize,
    read_scope: Option<CommitReadScope>,
    post_commit_hook: Option<PostCommitHookProperties>,
    post_commit_hook_handler: Option<Arc<dyn CustomExecuteHandler>>,
    operation_id: Uuid,
}

impl Default for CommitBuilder {
    fn default() -> Self {
        CommitBuilder {
            actions: Vec::new(),
            app_metadata: HashMap::new(),
            operation_metrics: OperationMetrics::default(),
            app_transaction: Vec::new(),
            user_metadata: None,
            reads_target_table: false,
            reject_concurrent_creation: false,
            max_retries: DEFAULT_RETRIES,
            read_scope: None,
            post_commit_hook: None,
            post_commit_hook_handler: None,
            operation_id: Uuid::new_v4(),
        }
    }
}

impl CommitBuilder {
    /// Actions to be included in the commit.
    ///
    /// Accepts [`CommitAction`] only — checkpoint-only actions (`Sidecar`,
    /// `CheckpointMetadata`) are rejected at compile time.
    pub fn with_actions(mut self, actions: Vec<CommitAction>) -> Self {
        self.actions = actions;
        self
    }

    /// Explicitly specify the read scope used for optimistic concurrency conflict detection.
    pub fn with_read_scope(mut self, read_scope: CommitReadScope) -> Self {
        self.read_scope = Some(read_scope);
        self
    }

    /// Require a snapshotless commit to write version 0 instead of adopting a
    /// concurrently created Delta log as an append.
    pub fn with_reject_concurrent_creation(mut self, reject: bool) -> Self {
        self.reject_concurrent_creation = reject;
        self
    }

    /// In a discovery catalog the version-zero commit publishes the name. A
    /// concurrent creator wins whether we see its log on refresh or on PUT.
    pub(crate) async fn commit_or_discover(
        self,
        table_data: Option<Arc<DeltaSnapshot>>,
        log_store: LogStoreRef,
        operation: DeltaOperation,
        discover_existing: bool,
    ) -> DeltaResult<Option<FinalizedCommit>> {
        let creating = discover_existing && table_data.is_none();
        match self
            .with_reject_concurrent_creation(creating)
            .build(table_data, log_store, operation)
            .await
        {
            Ok(commit) => Ok(Some(commit)),
            Err(DeltaError::Transaction(TransactionError::CommitConflict(
                CommitConflictError::MetadataChanged,
            ))) if creating => Ok(None),
            Err(err) => Err(err),
        }
    }

    // /// Metadata for the operation performed like metrics, user, and notebook
    // pub fn with_app_metadata(mut self, app_metadata: HashMap<String, Value>) -> Self {
    //     self.app_metadata = app_metadata;
    //     self
    // }

    // /// Specify all the post commit hook properties
    // pub fn with_post_commit_hook(mut self, post_commit_hook: PostCommitHookProperties) -> Self {
    //     self.post_commit_hook = Some(post_commit_hook);
    //     self
    // }

    // /// Propagate operation id to log store
    // pub fn with_operation_id(mut self, operation_id: Uuid) -> Self {
    //     self.operation_id = operation_id;
    //     self
    // }

    // /// Set a custom execute handler, for pre and post execution
    // pub fn with_post_commit_hook_handler(
    //     mut self,
    //     handler: Option<Arc<dyn CustomExecuteHandler>>,
    // ) -> Self {
    //     self.post_commit_hook_handler = handler;
    //     self
    // }

    /// Prepare a Commit operation using the configured builder
    pub fn build(
        self,
        table_data: Option<Arc<DeltaSnapshot>>,
        log_store: LogStoreRef,
        operation: DeltaOperation,
    ) -> PreCommit {
        let data = CommitData::new(
            self.actions,
            operation,
            self.app_metadata,
            self.operation_metrics,
            self.app_transaction,
            self.user_metadata,
            self.reads_target_table,
        );
        let read_scope = self.read_scope.unwrap_or_else(|| {
            CommitReadScope::infer(&data.actions, &data.operation, self.reads_target_table)
        });
        PreCommit {
            log_store,
            table_data,
            max_retries: self.max_retries,
            read_scope,
            reject_concurrent_creation: self.reject_concurrent_creation,
            data,
            post_commit_hook: self.post_commit_hook,
            post_commit_hook_handler: self.post_commit_hook_handler,
            operation_id: self.operation_id,
        }
    }
}

/// Represents a commit that has not yet started but all details are finalized
pub struct PreCommit {
    log_store: LogStoreRef,
    table_data: Option<Arc<DeltaSnapshot>>,
    data: CommitData,
    max_retries: usize,
    read_scope: CommitReadScope,
    reject_concurrent_creation: bool,
    post_commit_hook: Option<PostCommitHookProperties>,
    post_commit_hook_handler: Option<Arc<dyn CustomExecuteHandler>>,
    operation_id: Uuid,
}

impl std::future::IntoFuture for PreCommit {
    type Output = DeltaResult<FinalizedCommit>;
    type IntoFuture = BoxFuture<'static, Self::Output>;

    fn into_future(self) -> Self::IntoFuture {
        Box::pin(async move { self.into_prepared_commit_future().await?.await?.await })
    }
}

impl PreCommit {
    /// Prepare the commit but do not finalize it
    pub fn into_prepared_commit_future(self) -> BoxFuture<'static, DeltaResult<PreparedCommit>> {
        let this = self;

        Box::pin(async move {
            if let Some(table_reference) = &this.table_data {
                // Convert CommitAction → Action only for the protocol-checker call site,
                // which still uses the broader Action type.
                let actions_for_check: Vec<Action> = this
                    .data
                    .actions
                    .iter()
                    .cloned()
                    .map(Action::from)
                    .collect();
                PROTOCOL.can_commit(
                    table_reference.as_ref(),
                    &actions_for_check,
                    &this.data.operation,
                )?;
            }

            Ok(PreparedCommit {
                log_store: this.log_store,
                table_data: this.table_data,
                max_retries: this.max_retries,
                read_scope: this.read_scope,
                reject_concurrent_creation: this.reject_concurrent_creation,
                data: this.data,
                post_commit: this.post_commit_hook,
                post_commit_hook_handler: this.post_commit_hook_handler,
                operation_id: this.operation_id,
            })
        })
    }

    /// Prepare the commit and write it as a Delta catalog-managed staged commit file using
    /// the catalog-ratified latest table version as the commit version source of truth.
    pub fn into_staged_commit_future_with_catalog_latest_version(
        self,
        latest_catalog_version: i64,
        catalog_managed_commits: Option<CatalogManagedCommitSet>,
        read_version: Option<i64>,
    ) -> BoxFuture<'static, DeltaResult<CatalogManagedStagedCommit>> {
        Box::pin(async move {
            self.into_prepared_commit_future()
                .await?
                .into_staged_commit_future_with_catalog_latest_version(
                    latest_catalog_version,
                    catalog_managed_commits,
                    read_version,
                )
                .await
        })
    }
}

/// Represents a inflight commit
pub struct PreparedCommit {
    log_store: LogStoreRef,
    data: CommitData,
    table_data: Option<Arc<DeltaSnapshot>>,
    max_retries: usize,
    read_scope: CommitReadScope,
    reject_concurrent_creation: bool,
    post_commit: Option<PostCommitHookProperties>,
    post_commit_hook_handler: Option<Arc<dyn CustomExecuteHandler>>,
    operation_id: Uuid,
}

// impl PreparedCommit<'_> {
//     /// The temporary commit file created
//     pub fn commit_or_bytes(&self) -> &CommitOrBytes {
//         &self.commit_or_bytes
//     }
// }

impl std::future::IntoFuture for PreparedCommit {
    type Output = DeltaResult<PostCommit>;
    type IntoFuture = BoxFuture<'static, Self::Output>;

    fn into_future(self) -> Self::IntoFuture {
        let this = self;

        Box::pin(async move {
            let mut local_actions: Vec<_> = this.data.actions.to_vec();
            let creation_intent = this.table_data.is_none();
            let creation_protocol = local_actions.iter().find_map(|a| match a {
                CommitAction::Protocol(p) => Some(p.clone()),
                _ => None,
            });
            let creation_metadata = local_actions.iter().find_map(|a| match a {
                CommitAction::Metadata(m) => Some(m.clone()),
                _ => None,
            });
            let effective_max_retries = this.max_retries;
            let total_retries = effective_max_retries + 1;

            let mut read_scope = this.read_scope;
            let initial_read_snapshot: Option<Arc<DeltaSnapshot>> = this.table_data.clone();
            let mut read_snapshot: Option<Arc<DeltaSnapshot>> = this.table_data.clone();
            let mut creation_actions_stripped = false;
            for attempt_number in 1..=total_retries {
                let snapshot_version = read_snapshot.as_ref().map(|s| s.version()).unwrap_or(-1);
                let latest_version = match this.log_store.get_latest_version(snapshot_version).await
                {
                    Ok(v) => Some(v),
                    Err(DeltaError::MissingVersion) => None,
                    Err(err) => return Err(err),
                };

                if let Some(latest_version) = latest_version {
                    if creation_intent
                        && (this.reject_concurrent_creation
                            || matches!(
                                this.data.operation,
                                DeltaOperation::Clone { .. } | DeltaOperation::Convert { .. }
                            ))
                    {
                        return Err(TransactionError::CommitConflict(
                            CommitConflictError::MetadataChanged,
                        )
                        .into());
                    }
                    if read_snapshot.is_none() {
                        let snapshot = DeltaSnapshot::try_new(
                            this.log_store.as_ref(),
                            Default::default(),
                            Some(latest_version),
                            None,
                        )
                        .await?;
                        // A concurrent creator can win before we have a read snapshot
                        // against which to run the intervening-commit conflict checks.
                        if local_actions.iter().any(|action| matches!(
                            action, CommitAction::Txn(txn) if snapshot.app_txns().contains_key(&txn.app_id)
                        )) {
                            return Err(TransactionError::CommitConflict(CommitConflictError::ConcurrentTransaction).into());
                        }
                        read_snapshot = Some(Arc::new(snapshot));
                    }

                    if let Some(snapshot) = &read_snapshot {
                        // For creation attempts where the table now exists, ensure protocol/metadata match
                        // and strip creation-only actions before retrying as an append.
                        if creation_intent {
                            if let Some(txn_protocol) = creation_protocol.as_ref()
                                && txn_protocol != snapshot.protocol()
                            {
                                return Err(TransactionError::CommitConflict(
                                    CommitConflictError::ProtocolChanged("protocol changed".into()),
                                )
                                .into());
                            }

                            let metadata_compatible =
                                creation_metadata.as_ref().is_none_or(|txn| {
                                    create_metadata_matches(txn, snapshot.metadata(), false)
                                        .unwrap_or(false)
                                });
                            if !metadata_compatible {
                                return Err(TransactionError::CommitConflict(
                                    CommitConflictError::MetadataChanged,
                                )
                                .into());
                            }

                            check_creation_domain_metadata_conflicts(snapshot, &local_actions)
                                .map_err(TransactionError::CommitConflict)?;

                            if !creation_actions_stripped
                                && local_actions.iter().any(|action| {
                                    matches!(
                                        action,
                                        CommitAction::Protocol(_) | CommitAction::Metadata(_)
                                    )
                                })
                            {
                                local_actions.retain(|action| {
                                    !matches!(
                                        action,
                                        CommitAction::Protocol(_) | CommitAction::Metadata(_)
                                    )
                                });

                                for action in local_actions.iter_mut() {
                                    if let CommitAction::CommitInfo(info) = action {
                                        info.is_blind_append = Some(true);
                                    }
                                }
                                read_scope = CommitReadScope::None;
                                creation_actions_stripped = true;
                            }
                        }

                        if latest_version > snapshot.version() {
                            // If max_retries are set to 0, do not try to use the conflict checker to resolve the conflict
                            // and throw immediately
                            if effective_max_retries == 0 {
                                return Err(TransactionError::MaxCommitAttempts(
                                    effective_max_retries as i32,
                                )
                                .into());
                            }
                            warn!(
                                "Attempting to write a transaction {} but the underlying table has been updated to {latest_version} (log_store={})",
                                snapshot.version() + 1,
                                this.log_store.name()
                            );
                            let conflict_snapshot = initial_read_snapshot
                                .as_deref()
                                .unwrap_or(snapshot.as_ref());
                            let conflict_checker = PreparedConflictChecker::new(
                                conflict_snapshot,
                                &local_actions,
                                &read_scope,
                                Some(&this.data.operation),
                            );
                            for v in (snapshot.version() + 1)..=latest_version {
                                let summary = WinningCommitSummary::try_new(
                                    this.log_store.as_ref(),
                                    v - 1,
                                    v,
                                )
                                .await?;
                                check_row_tracking_concurrent_append(
                                    conflict_snapshot,
                                    &local_actions,
                                    &summary,
                                )
                                .map_err(TransactionError::CommitConflict)?;
                                if let Err(err) = conflict_checker.check_winning_commit(&summary) {
                                    return Err(TransactionError::CommitConflict(err).into());
                                }
                            }
                            // Update snapshot to latest version after successful conflict check
                            if let Some(snapshot) = &mut read_snapshot {
                                Arc::make_mut(snapshot)
                                    .update(this.log_store.as_ref(), Some(latest_version as u64))
                                    .await?;
                            }
                        }
                    }
                }
                let version: i64 = latest_version.map(|v| v + 1).unwrap_or(0);
                // The commits of a table with the catalog-managed protocol are ratified by the
                // catalog, and only version 0 of such a table is written to the file system.
                // A later version written to the file system cannot add the protocol either,
                // since only the catalog can manage the table.
                if version > 0
                    && (read_snapshot
                        .as_ref()
                        .is_some_and(|snapshot| snapshot.protocol().is_catalog_managed())
                        || CommitData::actions_enable_catalog_managed(&local_actions))
                {
                    return Err(DeltaError::generic(format!(
                        "version {version} of a catalog-managed Delta table must be committed to the catalog"
                    )));
                }
                let original_read_version = initial_read_snapshot
                    .as_ref()
                    .map(|snapshot| snapshot.version());
                let finalized_actions = finalize_attempt(
                    &this.log_store,
                    &local_actions,
                    read_snapshot.as_ref(),
                    original_read_version,
                    None,
                    version,
                    &this.data.operation,
                )
                .await?;
                let commit_or_bytes =
                    prepare_commit_or_bytes(&this.log_store, this.operation_id, &finalized_actions)
                        .await?;

                match this
                    .log_store
                    .write_commit_entry(version, commit_or_bytes.clone(), this.operation_id)
                    .await
                {
                    Ok(()) => {
                        return Ok(PostCommit {
                            all_files_in_crc: this.post_commit.and_then(|v| v.all_files_in_crc),
                            version,
                            data: CommitData {
                                actions: finalized_actions,
                                operation: this.data.operation.clone(),
                            },
                            create_checkpoint: this
                                .post_commit
                                .map(|v| v.create_checkpoint)
                                .unwrap_or_default(),
                            cleanup_expired_logs: this
                                .post_commit
                                .map(|v| v.cleanup_expired_logs)
                                .unwrap_or_default(),
                            log_store: this.log_store,
                            table_data: read_snapshot,
                            custom_execute_handler: this.post_commit_hook_handler,
                            metrics: CommitMetrics {
                                num_retries: attempt_number as u64 - 1,
                            },
                        });
                    }
                    Err(TransactionError::VersionAlreadyExists(version)) => {
                        this.log_store
                            .abort_commit_entry(version, commit_or_bytes, this.operation_id)
                            .await?;
                        if version == 0
                            && creation_intent
                            && (this.reject_concurrent_creation
                                || matches!(
                                    this.data.operation,
                                    DeltaOperation::Clone { .. } | DeltaOperation::Convert { .. }
                                ))
                        {
                            return Err(TransactionError::CommitConflict(
                                CommitConflictError::MetadataChanged,
                            )
                            .into());
                        }
                        warn!(
                            "The transaction {version} already exists, will retry (attempt {attempt_number}/{total_retries})!"
                        );
                        if attempt_number < total_retries {
                            commit_retry_backoff(attempt_number).await;
                        }
                        continue;
                    }
                    Err(err) => {
                        if matches!(this.data.operation, DeltaOperation::Clone { .. }) {
                            return Err(DeltaError::External(Box::new(
                                sail_common_datafusion::error::CommitStateUnknownError::with_source(
                                    "SHALLOW CLONE publication failed; inspect the destination log before retrying",
                                    err,
                                ),
                            )));
                        }
                        if matches!(this.data.operation, DeltaOperation::Convert { .. }) {
                            return Err(DeltaError::External(Box::new(
                                sail_common_datafusion::error::CommitStateUnknownError::with_source(
                                    "CONVERT TO DELTA publication failed; inspect the destination log before retrying",
                                    err,
                                ),
                            )));
                        }
                        this.log_store
                            .abort_commit_entry(version, commit_or_bytes, this.operation_id)
                            .await?;
                        return Err(err.into());
                    }
                }
            }

            Err(TransactionError::MaxCommitAttempts(effective_max_retries as i32).into())
        })
    }
}

impl PreparedCommit {
    pub fn into_staged_commit_future_with_catalog_latest_version(
        self,
        latest_catalog_version: i64,
        catalog_managed_commits: Option<CatalogManagedCommitSet>,
        read_version: Option<i64>,
    ) -> BoxFuture<'static, DeltaResult<CatalogManagedStagedCommit>> {
        self.into_staged_commit_future_inner(
            latest_catalog_version,
            catalog_managed_commits,
            read_version,
        )
    }

    fn into_staged_commit_future_inner(
        self,
        latest_catalog_version: i64,
        catalog_managed_commits: Option<CatalogManagedCommitSet>,
        read_version: Option<i64>,
    ) -> BoxFuture<'static, DeltaResult<CatalogManagedStagedCommit>> {
        let this = self;

        Box::pin(async move {
            let local_actions: Vec<_> = this.data.actions.to_vec();

            let read_snapshot: Arc<DeltaSnapshot> = this.table_data.ok_or_else(|| {
                DeltaError::generic("catalog-managed Delta commit requires a base snapshot")
            })?;
            let base_version = if latest_catalog_version >= 0 {
                if read_snapshot.version() != latest_catalog_version {
                    return Err(DeltaError::generic(format!(
                        "catalog-managed Delta commit was prepared from snapshot version {}, \
                         but the catalog latest ratified version is {latest_catalog_version}",
                        read_snapshot.version()
                    )));
                }
                latest_catalog_version
            } else {
                read_snapshot.version()
            };

            let version = base_version.checked_add(1).ok_or_else(|| {
                DeltaError::generic(format!("Delta table version overflow: {base_version}"))
            })?;
            if version <= 0 {
                return Err(DeltaError::generic(format!(
                    "catalog-managed staged Delta commit requires version >= 1, got {version}"
                )));
            }
            let mut finalized_actions = finalize_attempt(
                &this.log_store,
                &local_actions,
                Some(&read_snapshot),
                read_version.or(Some(read_snapshot.version())),
                catalog_managed_commits.as_ref(),
                version,
                &this.data.operation,
            )
            .await?;

            let txn_id = Uuid::new_v4().to_string();
            let in_commit_timestamp = {
                let commit_info = finalized_commit_info(&mut finalized_actions)?;
                commit_info
                    .info
                    .entry("txnId".to_string())
                    .or_insert_with(|| Value::String(txn_id));
                commit_info.in_commit_timestamp.ok_or_else(|| {
                    DeltaError::generic(
                        "catalog-managed Delta commits require inCommitTimestamp to be enabled",
                    )
                })?
            };

            let staged_id = Uuid::new_v4();
            let staged_path = staged_commit_path(version, &staged_id);
            let staged_file_name = staged_path
                .as_ref()
                .rsplit('/')
                .next()
                .unwrap_or(staged_path.as_ref())
                .to_string();
            let log_bytes = actions_to_log_bytes(&finalized_actions)?;
            let mut metadata = None;
            let mut protocol = None;
            let mut domain_metadata = Vec::new();
            for action in finalized_actions {
                match action {
                    CommitAction::Metadata(action) => metadata = Some(action),
                    CommitAction::Protocol(action) => protocol = Some(action),
                    CommitAction::DomainMetadata(domain) => domain_metadata.push(domain),
                    _ => {}
                }
            }
            let object_store = this.log_store.object_store(Some(this.operation_id));
            object_store
                .put_opts(
                    &staged_path,
                    log_bytes.clone().into(),
                    PutOptions {
                        mode: PutMode::Create,
                        ..Default::default()
                    },
                )
                .await?;
            let meta = object_store.head(&staged_path).await?;

            Ok(CatalogManagedStagedCommit {
                version,
                file_name: staged_file_name,
                file_size: i64::try_from(meta.size).unwrap_or(i64::MAX),
                file_modification_timestamp: meta.last_modified.timestamp_millis(),
                in_commit_timestamp,
                staged_path,
                log_bytes,
                metadata,
                protocol,
                domain_metadata,
                metrics: Metrics::default(),
            })
        })
    }
}

/// Fails if a winning commit added files while this commit transitions row tracking from
/// inactive (unsupported, suspended, or disabled) to enabled, or introduces the `rowTracking`
/// writer feature without suspending it. Such a commit removes the files of the table that it
/// read and assigns row IDs to the files it adds, so a concurrently added file could stay in the
/// table without row IDs.
fn check_row_tracking_concurrent_append(
    read_snapshot: &DeltaSnapshot,
    actions: &[CommitAction],
    winning_commit: &WinningCommitSummary,
) -> Result<(), CommitConflictError> {
    let is_active = |protocol: &Protocol, metadata: &Metadata| {
        let configuration = metadata.configuration();
        protocol.supports_writer_feature(&TableFeature::RowTracking)
            && row_tracking_enabled(configuration)
            && !row_tracking_suspended(configuration)
    };
    if is_active(read_snapshot.protocol(), read_snapshot.metadata()) {
        return Ok(());
    }
    let Some((protocol, metadata)) =
        effective_protocol_and_metadata_for_commit(actions, Some(read_snapshot))
    else {
        return Ok(());
    };
    let enabling_row_tracking = is_active(protocol, metadata)
        || (!read_snapshot
            .protocol()
            .supports_writer_feature(&TableFeature::RowTracking)
            && protocol.supports_writer_feature(&TableFeature::RowTracking)
            && !row_tracking_suspended(metadata.configuration()));
    if enabling_row_tracking && !winning_commit.added_files().is_empty() {
        return Err(CommitConflictError::ConcurrentAppend);
    }
    Ok(())
}

/// Checks the transaction against the commits that the catalog ratified after
/// `checked_version`, up to `latest_version`, using `read_snapshot` as the transaction's
/// original read snapshot. A commit that is not published yet is read from its staged commit
/// file in `commits`.
pub(crate) async fn check_catalog_managed_commit_conflicts(
    log_store: &LogStoreRef,
    read_snapshot: &DeltaSnapshot,
    checked_version: i64,
    commits: Option<&CatalogManagedCommitSet>,
    latest_version: i64,
    actions: &[CommitAction],
    operation: &DeltaOperation,
    read_scope: &CommitReadScope,
) -> DeltaResult<()> {
    let store = log_store.object_store(None);
    let conflict_checker =
        PreparedConflictChecker::new(read_snapshot, actions, read_scope, Some(operation));
    let Some(start_version) = checked_version.checked_add(1) else {
        return Ok(());
    };
    for version in start_version..=latest_version {
        let published_path = commit_path(version);
        let staged_path = commits
            .and_then(|commits| commits.commit_path(version))
            .filter(|path| *path != published_path);
        let bytes = match staged_path {
            Some(path) => match store.get(&path).await {
                Ok(result) => result.bytes().await?,
                Err(ObjectStoreError::NotFound { .. }) => {
                    store.get(&published_path).await?.bytes().await?
                }
                Err(err) => return Err(err.into()),
            },
            None => store.get(&published_path).await?.bytes().await?,
        };
        let summary = WinningCommitSummary::try_from_bytes(version, &bytes)?;
        check_row_tracking_concurrent_append(read_snapshot, actions, &summary)
            .map_err(TransactionError::CommitConflict)?;
        conflict_checker
            .check_winning_commit(&summary)
            .map_err(TransactionError::CommitConflict)?;
    }
    Ok(())
}

/// Represents items for the post commit hook
pub struct PostCommit {
    all_files_in_crc: Option<AllFilesInCrc>,
    /// The winning version number of the commit
    pub version: i64,
    /// The data that was committed to the log store
    pub data: CommitData,
    create_checkpoint: bool,
    cleanup_expired_logs: Option<bool>,
    log_store: LogStoreRef,
    table_data: Option<Arc<DeltaSnapshot>>,
    custom_execute_handler: Option<Arc<dyn CustomExecuteHandler>>,
    metrics: CommitMetrics,
}

fn apply_domain_metadata_actions(
    domain_map: &mut HashMap<String, crate::spec::DomainMetadata>,
    commit_domains: Vec<crate::spec::DomainMetadata>,
) {
    for dm in commit_domains {
        if dm.removed {
            domain_map.remove(&dm.domain);
        } else {
            domain_map.insert(dm.domain.clone(), dm);
        }
    }
}

// A replay can still return the original Add stats after a metadata-only column
// drop. Do not republish old physical fields in any subsequent checksum.
fn file_stats_match_schema(
    metadata: &Metadata,
    files: &[crate::spec::Add],
    max_indexed_cols: u64,
) -> bool {
    fn matches_fields<'a>(
        value: &Value,
        schema: &'a crate::spec::StructType,
        path: &mut Vec<&'a str>,
        indexed: &mut HashSet<Vec<&'a str>>,
    ) -> bool {
        let Some(fields) = value.as_object() else {
            return value.is_null();
        };
        fields.iter().all(|(name, child)| {
            let Some(field) = schema.field(name) else {
                return false;
            };
            path.push(&field.name);
            let valid = match &field.data_type {
                crate::spec::DataType::Struct(inner) => matches_fields(child, inner, path, indexed),
                _ => {
                    if !indexed.contains(path.as_slice()) {
                        indexed.insert(path.clone());
                    }
                    !child.is_object()
                }
            };
            path.pop();
            valid
        })
    }
    let props = crate::spec::TableProperties::from(metadata.configuration().iter());
    let Ok(schema) = metadata.parse_schema() else {
        return false;
    };
    let schema = schema.make_physical(props.column_mapping_mode.unwrap_or_default());
    // Clustering and historical statistics may include more leaves than the
    // current data-skipping configuration selects. Count each physical path once.
    let mut indexed = HashSet::new();
    let mut path = Vec::new();
    files
        .iter()
        .filter_map(|add| add.stats.as_deref())
        .all(|raw| {
            serde_json::from_str::<Value>(raw).is_ok_and(|stats| {
                ["minValues", "maxValues", "nullCount"].iter().all(|key| {
                    stats
                        .get(*key)
                        .is_none_or(|value| matches_fields(value, &schema, &mut path, &mut indexed))
                        && indexed.len() as u64 <= max_indexed_cols
                })
            })
        })
}

impl PostCommit {
    fn include_all_files(&self, metadata: &Metadata, num_files: i64) -> bool {
        let Some(config) = self.all_files_in_crc else {
            return false;
        };
        if num_files > config.max_files
            || (num_files > 0
                && self.version > 0
                && self.table_data.as_ref().is_none_or(|snapshot| {
                    snapshot.metadata().schema_string() != metadata.schema_string()
                }))
        {
            return false;
        }
        let props = crate::spec::TableProperties::from(metadata.configuration().iter());
        if props.checkpoint_write_stats_as_json == Some(false)
            && props.checkpoint_write_stats_as_struct == Some(false)
        {
            return false;
        }
        if props.data_skipping_stats_columns.is_none()
            && let Some(limit) = props.data_skipping_num_indexed_cols().limit()
        {
            return limit <= config.max_indexed_cols;
        }
        // An explicit struct prefix can select many leaves. Reuse the writer's
        // selection for explicit lists and tables indexing all columns.
        let Ok(schema) = metadata.parse_schema() else {
            return false;
        };
        let data_schema = crate::spec::StructType::new_unchecked(
            schema
                .fields()
                .filter(|field| !metadata.partition_columns().contains(&field.name))
                .cloned(),
        );
        let indexed = crate::spec::statistics::selected_stats_physical_paths(
            &data_schema,
            &props,
            props.column_mapping_mode.unwrap_or_default(),
            &[],
        );
        indexed.len() as u64 <= config.max_indexed_cols
    }

    // Reconcile loaded Add actions by logical key, retaining stats, row IDs and DVs.
    fn incremental_all_files(
        &self,
        metadata: &Metadata,
        num_files: i64,
        previous: Option<&[crate::spec::Add]>,
        removes: &HashSet<LogicalFileKey>,
    ) -> Option<Vec<crate::spec::Add>> {
        let previous = previous?;
        if !self.include_all_files(metadata, num_files.max(i64::try_from(previous.len()).ok()?)) {
            return None;
        }
        let mut files = previous
            .iter()
            .filter(|add| {
                removes.is_empty()
                    || !removes.contains(&logical_file_key(&add.path, add.deletion_vector.as_ref()))
            })
            .cloned()
            .collect::<Vec<_>>();
        if previous.len() - files.len() != removes.len() {
            return None;
        }
        files.extend(self.data.actions.iter().filter_map(|action| match action {
            CommitAction::Add(add) => Some(add.clone()),
            _ => None,
        }));
        Some(files)
    }

    /// Build a version checksum incrementally from the previous version's CRC (or an already
    /// loaded pre-commit snapshot) and the current commit's actions, without requiring a full
    /// file list replay.
    ///
    /// Returns `None` when the CRC should be skipped (unsupported protocol features). Falls back
    /// to [`Self::build_full_checksum_fallback`] when the previous CRC is missing/corrupt and no
    /// full pre-commit snapshot is available, when a [`CommitAction::Remove`] action lacks a
    /// `size` field, when an [`CommitAction::Add`] replaces an already-active logical file
    /// without a matching [`CommitAction::Remove`], or when post-delta invariants fail.
    async fn build_incremental_checksum(
        &self,
        post_commit_snapshot: Option<&DeltaSnapshot>,
    ) -> Option<VersionChecksum> {
        let actions = &self.data.actions;

        // Resolve effective protocol and metadata from the commit actions directly.
        let Some((protocol, metadata)) =
            effective_protocol_and_metadata_for_commit(actions, self.table_data.as_deref())
        else {
            debug!(
                "Skipping incremental CRC for version {}: protocol or metadata not available",
                self.version
            );
            return None;
        };

        // Skip CRC if protocol has unsupported features.
        if PROTOCOL.has_unsupported_features(protocol) {
            debug!(
                "Skipping incremental CRC for version {}: unsupported protocol features",
                self.version
            );
            return None;
        }

        if self.version < 0 {
            return None;
        }

        // Operations that can re-add active logical files without a matching Remove would
        // double-count replaced files under simple incremental deltas.
        if matches!(
            self.data.operation,
            DeltaOperation::RowTrackingUnbackfill {}
        ) || (matches!(self.data.operation, DeltaOperation::Restore { .. })
            && protocol.supports_writer_feature(&TableFeature::RowTracking))
            || (matches!(self.data.operation, DeltaOperation::DropFeature { .. })
                && actions.iter().any(|a| matches!(a, CommitAction::Add(_))))
        {
            return self.build_full_checksum_fallback().await;
        }

        // DeletionVectorTombstones emits Remove actions for auxiliary DV files (not data files).
        let ignore_remove_files = matches!(
            self.data.operation,
            DeltaOperation::DeletionVectorTombstones {}
        );

        let mut delta_num_files: i64 = 0;
        let mut delta_size_bytes: i64 = 0;
        let mut has_dv_in_commit = false;
        let mut add_deltas: Vec<(i64, i64, i64)> = Vec::new();
        let mut remove_deltas: Vec<(i64, i64, i64)> = Vec::new();
        let mut add_keys: HashSet<LogicalFileKey> = HashSet::new();
        let mut remove_keys: HashSet<LogicalFileKey> = HashSet::new();

        for action in actions {
            match action {
                CommitAction::Add(add) => {
                    if add.size < 0 {
                        debug!(
                            "Skipping incremental CRC for version {}: negative Add.size ({})",
                            self.version, add.size
                        );
                        return None;
                    }
                    let key = logical_file_key(&add.path, add.deletion_vector.as_ref());
                    if !add_keys.insert(key) {
                        debug!(
                            "Incremental CRC: duplicate Add logical file key at version {}; \
                             falling back to full-snapshot CRC computation",
                            self.version
                        );
                        return self.build_full_checksum_fallback().await;
                    }
                    let (dv_count, dv_cardinality) = match &add.deletion_vector {
                        Some(dv) => {
                            if dv.cardinality < 0 {
                                debug!(
                                    "Incremental CRC: negative Add DV cardinality ({}) at version {}; \
                                     falling back to full-snapshot CRC computation",
                                    dv.cardinality, self.version
                                );
                                return self.build_full_checksum_fallback().await;
                            }
                            has_dv_in_commit = true;
                            (1i64, dv.cardinality)
                        }
                        None => (0i64, 0i64),
                    };
                    delta_num_files = delta_num_files.checked_add(1)?;
                    delta_size_bytes = delta_size_bytes.checked_add(add.size)?;
                    add_deltas.push((add.size, dv_count, dv_cardinality));
                }
                CommitAction::Remove(_) if ignore_remove_files => {}
                CommitAction::Remove(remove) => {
                    let key = logical_file_key(&remove.path, remove.deletion_vector.as_ref());
                    if !remove_keys.insert(key) {
                        debug!(
                            "Incremental CRC: duplicate Remove logical file key at version {}; \
                             falling back to full-snapshot CRC computation",
                            self.version
                        );
                        return self.build_full_checksum_fallback().await;
                    }
                    delta_num_files = delta_num_files.checked_sub(1)?;
                    let size = match remove.size {
                        Some(size) if size >= 0 => size,
                        Some(size) => {
                            debug!(
                                "Incremental CRC: Remove action has negative size ({size}) at version {}; \
                                 falling back to full-snapshot CRC computation",
                                self.version
                            );
                            return self.build_full_checksum_fallback().await;
                        }
                        None => {
                            // Remove.size is optional per the Delta protocol; without it we
                            // cannot compute an accurate incremental table_size_bytes.
                            debug!(
                                "Incremental CRC: Remove action missing size at version {}; \
                                 falling back to full-snapshot CRC computation",
                                self.version
                            );
                            return self.build_full_checksum_fallback().await;
                        }
                    };
                    let (dv_count, dv_cardinality) = match &remove.deletion_vector {
                        Some(dv) => {
                            if dv.cardinality < 0 {
                                debug!(
                                    "Incremental CRC: negative Remove DV cardinality ({}) at version {}; \
                                     falling back to full-snapshot CRC computation",
                                    dv.cardinality, self.version
                                );
                                return self.build_full_checksum_fallback().await;
                            }
                            has_dv_in_commit = true;
                            (1i64, dv.cardinality)
                        }
                        None => (0i64, 0i64),
                    };
                    delta_size_bytes = delta_size_bytes.checked_sub(size)?;
                    remove_deltas.push((size, dv_count, dv_cardinality));
                }
                _ => {}
            }
        }

        if !add_keys.is_empty()
            && !remove_keys.is_empty()
            && add_keys.iter().any(|key| remove_keys.contains(key))
        {
            debug!(
                "Incremental CRC: Add and Remove share a logical file key at version {}; \
                 falling back to full-snapshot CRC computation",
                self.version
            );
            return self.build_full_checksum_fallback().await;
        }

        let apply_file_size_deltas = |histogram: &mut FileSizeHistogram| -> Option<()> {
            for &(size, _, _) in &add_deltas {
                histogram.insert(size)?;
            }
            for &(size, _, _) in &remove_deltas {
                histogram.remove(size)?;
            }
            Some(())
        };

        let apply_dv_deltas = |num_deleted_records: &mut i64,
                               num_deletion_vectors: &mut i64,
                               dv_histogram: &mut DeletedRecordCountsHistogram|
         -> Option<()> {
            for &(_, dv_count, dv_cardinality) in &add_deltas {
                *num_deleted_records = num_deleted_records.checked_add(dv_cardinality)?;
                *num_deletion_vectors = num_deletion_vectors.checked_add(dv_count)?;
                dv_histogram.insert(dv_cardinality)?;
            }
            for &(_, dv_count, dv_cardinality) in &remove_deltas {
                *num_deleted_records = num_deleted_records.checked_sub(dv_cardinality)?;
                *num_deletion_vectors = num_deletion_vectors.checked_sub(dv_count)?;
                dv_histogram.remove(dv_cardinality)?;
            }
            Some(())
        };

        // Collect txn and domain metadata updates from the commit.
        let commit_txns: Vec<Transaction> = actions
            .iter()
            .filter_map(|a| match a {
                CommitAction::Txn(txn) => Some(txn.clone()),
                _ => None,
            })
            .collect();
        let commit_domains: Vec<crate::spec::DomainMetadata> = actions
            .iter()
            .filter_map(|a| match a {
                CommitAction::DomainMetadata(dm) => Some(dm.clone()),
                _ => None,
            })
            .collect();

        let dvs_readable = deletion_vectors_readable(protocol, metadata);
        let dvs_writable = deletion_vectors_writable(protocol, metadata);

        // For version 0 (table creation), we don't need a previous CRC.
        if self.version == 0 {
            if !remove_keys.is_empty()
                || delta_num_files < 0
                || delta_size_bytes < 0
                || (delta_num_files == 0 && delta_size_bytes != 0)
            {
                debug!(
                    "Incremental CRC: invalid v0 totals (num_files={delta_num_files}, \
                     table_size_bytes={delta_size_bytes}); falling back to full-snapshot CRC computation"
                );
                return self.build_full_checksum_fallback().await;
            }
            let mut file_size_histogram = FileSizeHistogram::empty_default();
            if apply_file_size_deltas(&mut file_size_histogram).is_none() {
                return self.build_full_checksum_fallback().await;
            }
            let (
                num_deleted_records_opt,
                num_deletion_vectors_opt,
                deleted_record_counts_histogram_opt,
            ) = if dvs_writable || (dvs_readable && has_dv_in_commit) {
                let mut num_deleted_records = 0i64;
                let mut num_deletion_vectors = 0i64;
                let mut dv_histogram = DeletedRecordCountsHistogram::empty();
                if apply_dv_deltas(
                    &mut num_deleted_records,
                    &mut num_deletion_vectors,
                    &mut dv_histogram,
                )
                .is_none()
                {
                    return self.build_full_checksum_fallback().await;
                }
                (
                    Some(num_deleted_records),
                    Some(num_deletion_vectors),
                    Some(dv_histogram),
                )
            } else {
                (None, None, None)
            };

            let mut set_transactions = commit_txns;
            set_transactions
                .sort_by(|a, b| a.app_id.cmp(&b.app_id).then(a.version.cmp(&b.version)));
            let mut domain_map = HashMap::new();
            apply_domain_metadata_actions(&mut domain_map, commit_domains);
            let domain_metadata = crate::spec::checksum::format_checksum_domain_metadata(
                protocol,
                domain_map.values(),
            );

            let checksum = VersionChecksum {
                txn_id: self.data.version_checksum_txn_id(),
                table_size_bytes: delta_size_bytes,
                num_files: delta_num_files,
                num_deleted_records_opt,
                num_deletion_vectors_opt,
                num_metadata: 1,
                num_protocol: 1,
                in_commit_timestamp_opt: self.data.version_checksum_in_commit_timestamp(),
                set_transactions: (!set_transactions.is_empty()).then_some(set_transactions),
                domain_metadata,
                metadata: metadata.clone(),
                protocol: protocol.clone(),
                file_size_histogram: Some(file_size_histogram),
                deleted_record_counts_histogram_opt,
                all_files: self.incremental_all_files(
                    metadata,
                    delta_num_files,
                    Some(&[]),
                    &remove_keys,
                ),
            };
            if !checksum.validate_invariants() {
                return self.build_full_checksum_fallback().await;
            }
            return Some(checksum);
        }

        let prev_version = self.version.checked_sub(1)?;
        let prev_snapshot = self
            .table_data
            .as_deref()
            .filter(|s| s.version() == prev_version);

        if let Some(snapshot) = prev_snapshot.filter(|s| s.has_loaded_files()) {
            if !add_keys.is_empty() || !remove_keys.is_empty() {
                let mut matched_removes = 0usize;
                for prev_add in snapshot.adds() {
                    let key = logical_file_key(&prev_add.path, prev_add.deletion_vector.as_ref());
                    if add_keys.contains(&key) {
                        debug!(
                            "Incremental CRC: Add replaces an already-active logical file at version {}; \
                             falling back to full-snapshot CRC computation",
                            self.version
                        );
                        return self.build_full_checksum_fallback().await;
                    }
                    if remove_keys.contains(&key) {
                        matched_removes += 1;
                    }
                }
                if matched_removes != remove_keys.len() {
                    debug!(
                        "Incremental CRC: Remove references a non-active logical file at version {}; \
                         falling back to full-snapshot CRC computation",
                        self.version
                    );
                    return self.build_full_checksum_fallback().await;
                }
            }
        } else if matches!(self.data.operation, DeltaOperation::Clone { .. })
            && !add_keys.is_empty()
        {
            debug!(
                "Incremental CRC: Clone replace without loaded pre-commit active files at version {}; \
                 falling back to full-snapshot CRC computation",
                self.version
            );
            return self.build_full_checksum_fallback().await;
        }

        // A DV update can leave file sizes and counts unchanged. Prefer the active
        // files already loaded for DML over a potentially stale checksum.
        let prev_checksum = if let Some(snapshot) = prev_snapshot.filter(|s| s.has_loaded_files()) {
            snapshot.build_version_checksum(None, None).ok()??
        } else if let Some(cached) = prev_snapshot.and_then(|s| s.version_checksum()) {
            cached.clone()
        } else {
            let store = self.log_store.object_store(None);
            let prev_crc_path = checksum_path(prev_version);
            let loaded_prev = match store.get(&prev_crc_path).await {
                Ok(result) => match result.bytes().await {
                    Ok(bytes) => match serde_json::from_slice::<VersionChecksum>(&bytes) {
                        Ok(checksum) => Some(checksum),
                        Err(err) => {
                            debug!(
                                "Incremental CRC: failed to deserialize prev CRC at version {prev_version}: {err}"
                            );
                            None
                        }
                    },
                    Err(err) => {
                        debug!(
                            "Incremental CRC: failed to read prev CRC bytes at version {prev_version}: {err}"
                        );
                        None
                    }
                },
                Err(err) => {
                    debug!(
                        "Incremental CRC: prev CRC not available at version {prev_version}: {err}"
                    );
                    None
                }
            };
            let Some(checksum) = loaded_prev else {
                return self.build_full_checksum_fallback().await;
            };
            checksum
        };

        // Validate prev_checksum baseline invariants before applying incremental deltas.
        let prev_has_unsupported_features =
            PROTOCOL.has_unsupported_features(&prev_checksum.protocol);
        let prev_mismatches_snapshot = prev_snapshot.is_some_and(|snapshot| {
            prev_checksum.protocol != *snapshot.protocol()
                || prev_checksum.metadata != *snapshot.metadata()
                || (snapshot.has_authoritative_header()
                    && prev_checksum
                        .domain_metadata
                        .as_ref()
                        .is_some_and(|domains| {
                            crate::spec::checksum::parse_checksum_domain_metadata(domains.clone())
                                .is_none_or(|parsed| parsed != *snapshot.domain_metadata())
                        }))
        });
        if !prev_checksum.validate_invariants()
            || prev_has_unsupported_features
            || prev_mismatches_snapshot
        {
            debug!(
                "Incremental CRC: prev CRC at version {prev_version} failed baseline validation; \
                 falling back to full-snapshot CRC computation"
            );
            return self.build_full_checksum_fallback().await;
        }

        // Compute and validate post-delta totals.
        let (Some(num_files), Some(table_size_bytes)) = (
            prev_checksum.num_files.checked_add(delta_num_files),
            prev_checksum.table_size_bytes.checked_add(delta_size_bytes),
        ) else {
            debug!(
                "Incremental CRC: totals overflow at version {}; \
                 falling back to full-snapshot CRC computation",
                self.version
            );
            return self.build_full_checksum_fallback().await;
        };
        if num_files < 0 || table_size_bytes < 0 || (num_files == 0 && table_size_bytes != 0) {
            debug!(
                "Incremental CRC: invalid post-delta totals at version {} \
                 (num_files={num_files}, table_size_bytes={table_size_bytes}); \
                 falling back to full-snapshot CRC computation",
                self.version
            );
            return self.build_full_checksum_fallback().await;
        }

        // Matching headers and totals cannot authenticate individual paths or stats.
        // For opt-in small tables without loaded Adds, reconstruct before publishing
        // a new file list instead of copying potentially stale entries from a CRC.
        if !prev_snapshot.is_some_and(DeltaSnapshot::has_loaded_files)
            && self.include_all_files(metadata, num_files.max(prev_checksum.num_files))
        {
            return self.build_full_checksum_fallback().await;
        }

        // Incrementally maintain fileSizeHistogram; rebuild from the log if a nonempty
        // previous checksum omitted it so legacy tables populate it on the next commit.
        let Some(mut file_size_histogram) = prev_checksum
            .file_size_histogram
            .clone()
            .or_else(|| (prev_checksum.num_files == 0).then(FileSizeHistogram::empty_default))
        else {
            debug!(
                "Incremental CRC: missing fileSizeHistogram baseline at version {}; \
                 falling back to full-snapshot CRC computation",
                self.version
            );
            return self.build_full_checksum_fallback().await;
        };
        if apply_file_size_deltas(&mut file_size_histogram).is_none() {
            debug!(
                "Incremental CRC: fileSizeHistogram update failed at version {}; \
                 falling back to full-snapshot CRC computation",
                self.version
            );
            return self.build_full_checksum_fallback().await;
        }

        // Incrementally maintain DV statistics and deletedRecordCountsHistogramOpt.
        let compute_dv_metrics = dvs_readable
            && (dvs_writable
                || prev_checksum.num_deletion_vectors_opt.is_some()
                || prev_checksum.num_deleted_records_opt.is_some()
                || prev_checksum.deleted_record_counts_histogram_opt.is_some()
                || has_dv_in_commit);
        let (
            num_deleted_records_opt,
            num_deletion_vectors_opt,
            deleted_record_counts_histogram_opt,
        ) = if compute_dv_metrics {
            let dv_baseline = match (
                prev_checksum.num_deleted_records_opt,
                prev_checksum.num_deletion_vectors_opt,
                prev_checksum.deleted_record_counts_histogram_opt.clone(),
            ) {
                (Some(dr), Some(dv), Some(hist)) => Some((dr, dv, hist)),
                _ if prev_checksum.num_files == 0 => {
                    Some((0, 0, DeletedRecordCountsHistogram::empty()))
                }
                _ if !deletion_vectors_readable(
                    &prev_checksum.protocol,
                    &prev_checksum.metadata,
                ) =>
                {
                    DeletedRecordCountsHistogram::all_zero_deletions(prev_checksum.num_files)
                        .map(|hist| (0, 0, hist))
                }
                _ => prev_snapshot
                    .filter(|s| s.has_loaded_files())
                    .and_then(|s| DeletionVectorChecksumStats::from_adds(s.adds().iter()))
                    .map(|stats| {
                        (
                            stats.num_deleted_records,
                            stats.num_deletion_vectors,
                            stats.deleted_record_counts_histogram,
                        )
                    }),
            };
            let Some((mut num_deleted_records, mut num_deletion_vectors, mut dv_histogram)) =
                dv_baseline
            else {
                debug!(
                    "Incremental CRC: missing DV baseline at version {}; \
                     falling back to full-snapshot CRC computation",
                    self.version
                );
                return self.build_full_checksum_fallback().await;
            };
            if apply_dv_deltas(
                &mut num_deleted_records,
                &mut num_deletion_vectors,
                &mut dv_histogram,
            )
            .is_none()
            {
                debug!(
                    "Incremental CRC: DV metrics update failed at version {}; \
                         falling back to full-snapshot CRC computation",
                    self.version
                );
                return self.build_full_checksum_fallback().await;
            }
            (
                Some(num_deleted_records),
                Some(num_deletion_vectors),
                Some(dv_histogram),
            )
        } else {
            (None, None, None)
        };

        // An omitted transaction list is unknown, not empty. A partial list lets
        // readers reapply transactions that were already committed by other apps.
        let set_transactions = prev_snapshot
            .filter(|s| s.has_authoritative_header())
            .map(|s| s.app_txns().clone())
            .or_else(|| {
                prev_checksum
                    .set_transactions
                    .map(|txns| txns.into_iter().map(|t| (t.app_id.clone(), t)).collect())
            })
            .map(|mut txns| {
                for txn in commit_txns {
                    txns.insert(txn.app_id.clone(), txn);
                }
                let mut sorted: Vec<_> = txns.into_values().collect();
                sorted.sort_by(|a, b| a.app_id.cmp(&b.app_id));
                sorted
            })
            .filter(|txns| !txns.is_empty());

        // Merge domain metadata only when the previous baseline is known. Per PROTOCOL.md,
        // `domainMetadata: None` in a CRC means it was omitted (not empty), so never synthesize
        // an empty baseline on a domainMetadata-enabled protocol.
        let domain_metadata = match prev_checksum
            .domain_metadata
            .map(crate::spec::checksum::parse_checksum_domain_metadata)
        {
            Some(Some(mut domain_map)) => {
                apply_domain_metadata_actions(&mut domain_map, commit_domains);
                crate::spec::checksum::format_checksum_domain_metadata(
                    protocol,
                    domain_map.values(),
                )
            }
            None if !prev_checksum.protocol.may_have_domain_metadata() => {
                let mut domain_map = HashMap::new();
                apply_domain_metadata_actions(&mut domain_map, commit_domains);
                crate::spec::checksum::format_checksum_domain_metadata(
                    protocol,
                    domain_map.values(),
                )
            }
            Some(None) | None => {
                if let Some(snapshot) = post_commit_snapshot.filter(|s| s.version() == self.version)
                {
                    crate::spec::checksum::format_checksum_domain_metadata(
                        protocol,
                        snapshot.domain_metadata().values(),
                    )
                } else if let Some(prev_snapshot) = prev_snapshot {
                    let mut domain_map = prev_snapshot.domain_metadata().clone();
                    apply_domain_metadata_actions(&mut domain_map, commit_domains);
                    crate::spec::checksum::format_checksum_domain_metadata(
                        protocol,
                        domain_map.values(),
                    )
                } else {
                    None
                }
            }
        };

        let checksum = VersionChecksum {
            txn_id: self.data.version_checksum_txn_id(),
            table_size_bytes,
            num_files,
            num_deleted_records_opt,
            num_deletion_vectors_opt,
            num_metadata: 1,
            num_protocol: 1,
            in_commit_timestamp_opt: self.data.version_checksum_in_commit_timestamp(),
            set_transactions,
            domain_metadata,
            metadata: metadata.clone(),
            protocol: protocol.clone(),
            file_size_histogram: Some(file_size_histogram),
            deleted_record_counts_histogram_opt,
            all_files: self.incremental_all_files(
                metadata,
                num_files,
                prev_snapshot
                    .filter(|s| s.has_loaded_files())
                    .map(DeltaSnapshot::adds),
                &remove_keys,
            ),
        };
        if !checksum.validate_invariants() {
            debug!(
                "Incremental CRC: post-delta invariants failed at version {}; \
                 falling back to full-snapshot CRC computation",
                self.version
            );
            return self.build_full_checksum_fallback().await;
        }
        Some(checksum)
    }

    /// Full-snapshot fallback for CRC computation.
    ///
    /// Called when the incremental chain is broken (prev CRC missing or corrupt, or a
    /// Remove action has no size). Replays the authoritative full snapshot for `self.version`
    /// (`DeltaSnapshot::update` performs a full authoritative replay from the latest checkpoint
    /// or version 0 whenever `require_files == true`).
    async fn build_full_checksum_fallback(&self) -> Option<VersionChecksum> {
        debug!(
            "CRC full-snapshot fallback: loading full snapshot for version {}",
            self.version
        );
        // Try to reuse the pre-commit snapshot.
        let snapshot = if let Some(prev) = self
            .table_data
            .as_ref()
            .filter(|s| s.load_config().require_files)
        {
            let mut snapshot = Arc::clone(prev);
            match Arc::make_mut(&mut snapshot)
                .update(self.log_store.as_ref(), Some(self.version as u64))
                .await
            {
                Ok(()) => snapshot,
                Err(e) => {
                    debug!(
                        "CRC full-snapshot fallback: failed to advance pre-commit snapshot to v{}: {e}; \
                         falling back to fresh replay",
                        self.version
                    );
                    match DeltaSnapshot::try_new(
                        self.log_store.as_ref(),
                        DeltaSnapshotConfig::default(),
                        Some(self.version),
                        None,
                    )
                    .await
                    {
                        Ok(s) => Arc::new(s),
                        Err(err) => {
                            debug!(
                                "CRC full-snapshot fallback: fresh replay also failed for version {}: {err}",
                                self.version
                            );
                            return None;
                        }
                    }
                }
            }
        } else {
            match DeltaSnapshot::try_new(
                self.log_store.as_ref(),
                DeltaSnapshotConfig::default(), // require_files: true
                Some(self.version),
                None,
            )
            .await
            {
                Ok(s) => Arc::new(s),
                Err(err) => {
                    debug!(
                        "CRC full-snapshot fallback: failed to load snapshot for version {}: {err}",
                        self.version
                    );
                    return None;
                }
            }
        };
        match snapshot.build_version_checksum(
            self.data.version_checksum_txn_id(),
            self.data.version_checksum_in_commit_timestamp(),
        ) {
            Ok(Some(mut checksum)) => {
                if self.include_all_files(snapshot.metadata(), checksum.num_files) {
                    checksum.all_files = Some(snapshot.adds().to_vec());
                    if !checksum.validate_invariants() {
                        checksum.all_files = None;
                    }
                }
                debug!(
                    "CRC full-snapshot fallback: succeeded for version {}",
                    self.version
                );
                Some(checksum)
            }
            Ok(None) => None,
            Err(err) => {
                debug!(
                    "CRC full-snapshot fallback: build_version_checksum failed for version {}: {err}",
                    self.version
                );
                None
            }
        }
    }

    async fn write_version_checksum_incremental(
        &self,
        operation_id: Uuid,
        post_commit_snapshot: Option<&DeltaSnapshot>,
    ) {
        let write_checksum_enabled = match CommitAction::last_metadata(&self.data.actions) {
            Some(metadata) => crate::spec::TableProperties::from(metadata.configuration().iter())
                .write_checksum_file_enabled(),
            None => self
                .table_data
                .as_deref()
                .map(|snapshot| snapshot.table_properties().write_checksum_file_enabled())
                .unwrap_or(true),
        };
        if !write_checksum_enabled {
            debug!(
                "Skipping version checksum for version {} because delta.writeChecksumFile.enabled=false",
                self.version
            );
            return;
        }

        let mut checksum = match self.build_incremental_checksum(post_commit_snapshot).await {
            Some(c) => c,
            None => {
                debug!(
                    "Skipping version checksum for version {} (incremental CRC unavailable)",
                    self.version
                );
                return;
            }
        };

        // Transaction expiry is time-dependent. Let readers apply retention from the log.
        if checksum.set_transactions.is_some()
            && (checksum
                .metadata
                .configuration()
                .contains_key("delta.setTransactionRetentionDuration")
                || self.table_data.as_ref().is_some_and(|s| {
                    s.table_properties()
                        .set_transaction_retention_duration
                        .is_some()
                }))
        {
            checksum.set_transactions = None;
        }

        if let (Some(config), Some(files)) = (self.all_files_in_crc, &checksum.all_files)
            && !file_stats_match_schema(&checksum.metadata, files, config.max_indexed_cols)
        {
            checksum.all_files = None;
        }
        // Delta-Spark validates allFiles against replayed snapshot state, where
        // dataChange is cleared even for files introduced by a data-changing commit.
        if let Some(files) = &mut checksum.all_files {
            for add in files {
                add.data_change = false;
            }
        }

        let crc_path = checksum_path(self.version);
        let checksum_bytes = match serde_json::to_vec(&checksum) {
            Ok(bytes) => bytes,
            Err(err) => {
                warn!(
                    "Failed to serialize version checksum for version {}: {}",
                    self.version, err
                );
                return;
            }
        };

        let put_result = self
            .log_store
            .object_store(Some(operation_id))
            .put_opts(
                &crc_path,
                Bytes::from(checksum_bytes).into(),
                PutOptions {
                    mode: PutMode::Create,
                    ..Default::default()
                },
            )
            .await;

        match put_result {
            Ok(_) => {
                debug!(
                    "Wrote version checksum for version {} to {}",
                    self.version, crc_path
                );
            }
            Err(ObjectStoreError::AlreadyExists { .. }) => {
                warn!(
                    "Version checksum already exists for version {} at {}",
                    self.version, crc_path
                );
            }
            Err(err) => {
                warn!(
                    "Failed to write version checksum for version {} to {}: {}",
                    self.version, crc_path, err
                );
            }
        }
    }
}

pub(crate) fn should_create_checkpoint(version: i64, checkpoint_interval: i64) -> bool {
    version != 0 && version % checkpoint_interval == 0
}

/// A commit that successfully completed
pub struct FinalizedCommit {
    /// The committed Delta log version.
    pub version: i64,

    /// The commit timestamp in epoch milliseconds, when recorded on the commit's `CommitInfo`.
    pub commit_timestamp: Option<i64>,

    /// The new table state after a commit, if available.
    ///
    /// `None` when the post-commit state could not be loaded (e.g. transient I/O
    /// error after the commit entry was durably written). The commit itself
    /// succeeded regardless.
    pub snapshot: Option<Arc<DeltaSnapshot>>,

    /// The finalized version-0 table state when this commit created version 0 with
    /// protocol, metadata, and an in-commit timestamp, built directly from the
    /// committed actions without re-reading version 0 from storage.
    pub created_commit: Option<DeltaCreatedVersion>,

    /// The catalog-visible metadata, protocol, and domain actions built from the
    /// winning rebased base snapshot and finalized committed actions.
    pub commit_actions: Option<sail_common_datafusion::catalog::delta::DeltaCommitActions>,

    /// The finalized metadata action written by this commit, if any.
    pub committed_metadata: Option<Metadata>,

    /// Metrics associated with the commit operation
    pub metrics: Metrics,
}

/// A Delta catalog-managed commit that has been written under `_delta_log/_staged_commits`
/// but still needs to be ratified by the catalog.
pub struct CatalogManagedStagedCommit {
    pub version: i64,
    pub file_name: String,
    pub file_size: i64,
    pub file_modification_timestamp: i64,
    pub in_commit_timestamp: i64,
    pub staged_path: object_store::path::Path,
    /// The exact serialized Delta log bytes written to `staged_path`, retained so
    /// post-ratification publishing does not need to re-read them from storage.
    pub log_bytes: Bytes,
    /// The finalized metadata action of the commit, if any.
    pub metadata: Option<Metadata>,
    /// The finalized protocol action of the commit, if any.
    pub protocol: Option<Protocol>,
    /// The domain metadata actions of the commit, which the catalog tracks as well.
    pub domain_metadata: Vec<crate::spec::DomainMetadata>,
    pub metrics: Metrics,
}

fn created_commit_from_actions(
    version: i64,
    actions: &[CommitAction],
) -> DeltaResult<Option<DeltaCreatedVersion>> {
    if version != 0 {
        return Ok(None);
    }
    let (protocol, metadata) = find_last_protocol_and_metadata(actions);
    let in_commit_timestamp = actions.iter().find_map(|action| match action {
        CommitAction::CommitInfo(info) => info.in_commit_timestamp,
        _ => None,
    });
    let (Some(protocol), Some(metadata), Some(in_commit_timestamp)) =
        (protocol, metadata, in_commit_timestamp)
    else {
        return Ok(None);
    };
    let row_id_high_water_mark = match actions.iter().rev().find_map(|action| match action {
        CommitAction::DomainMetadata(domain)
            if domain.domain == crate::spec::ROW_TRACKING_DOMAIN_NAME =>
        {
            Some(domain)
        }
        _ => None,
    }) {
        Some(domain) if !domain.removed => Some(crate::spec::parse_row_id_high_water_mark(domain)?),
        _ => None,
    };
    let clustering_columns = clustering::clustering_columns_from_actions(actions)?;
    Ok(Some(DeltaCreatedVersion {
        protocol: crate::lake_source::delta_protocol_info(protocol),
        metadata: crate::lake_source::delta_metadata_info(metadata),
        in_commit_timestamp,
        row_id_high_water_mark,
        clustering_columns,
    }))
}
impl std::future::IntoFuture for PostCommit {
    type Output = DeltaResult<FinalizedCommit>;
    type IntoFuture = BoxFuture<'static, Self::Output>;

    fn into_future(self) -> Self::IntoFuture {
        let this = self;

        Box::pin(async move {
            let post_commit_operation_id = Uuid::new_v4();

            let replay_hint = this.table_data.as_deref().map(DeltaSnapshot::replay_hint);
            let state: Option<Arc<DeltaSnapshot>> = match DeltaSnapshot::try_new(
                this.log_store.as_ref(),
                DeltaSnapshotConfig {
                    require_files: false,
                    ..Default::default()
                },
                Some(this.version),
                replay_hint.as_ref(),
            )
            .await
            {
                Ok(s) => Some(Arc::new(s)),
                Err(e) => {
                    warn!(
                        "Post-commit: failed to load state for version {} (post-commit activities skipped): {e}",
                        this.version
                    );
                    None
                }
            };

            let cleanup_logs_setting = this.cleanup_expired_logs.unwrap_or_else(|| {
                state
                    .as_ref()
                    .map(|s| s.table_properties().enable_expired_log_cleanup())
                    .unwrap_or(false) // conservative: skip cleanup if state unavailable
            });
            let will_create_checkpoint = this.create_checkpoint
                && state.as_ref().is_some_and(|s| {
                    should_create_checkpoint(
                        this.version,
                        s.table_properties().checkpoint_interval().get() as i64,
                    )
                });

            let compaction_info = state
                .as_ref()
                .and_then(|s| s.table_properties().log_compaction_interval())
                .filter(|&interval| should_create_compaction(this.version, interval));

            this.write_version_checksum_incremental(post_commit_operation_id, state.as_deref())
                .await;

            // --- Post-commit heavy work (checkpoint, cleanup, compaction) ---
            // These run inline so that callers observe completed artifacts (e.g.
            // checkpoint files) when the commit future resolves.

            // before hook — best-effort: the commit entry has already been durably written
            // to the log, so a hook failure here does not roll back the transaction.
            if let Some(handler) = &this.custom_execute_handler
                && let Err(e) = handler
                    .before_post_commit_hook(
                        &this.log_store,
                        will_create_checkpoint,
                        post_commit_operation_id,
                    )
                    .await
            {
                warn!(
                    "before_post_commit_hook failed for version {}: {e}",
                    this.version
                );
            }

            // Checkpoint — best-effort: checkpoint creation is a performance optimization
            // (the log can always be replayed from scratch). A failure is logged but does
            // not cause the commit to be reported as failed.
            let mut checkpoint_created = false;
            if will_create_checkpoint {
                info!("Creating checkpoint for version {}", this.version);
                match create_checkpoint_for(
                    this.version,
                    this.log_store.as_ref(),
                    post_commit_operation_id,
                )
                .await
                {
                    Ok(()) => checkpoint_created = true,
                    Err(e) => {
                        warn!(
                            "Failed to create checkpoint for version {}: {e}",
                            this.version
                        );
                    }
                }
            }

            // Log cleanup
            let mut num_log_files_cleaned_up: u64 = 0;
            if cleanup_logs_setting
                && checkpoint_created
                && let Some(s) = state.as_ref()
            {
                let retention_millis =
                    i64::try_from(s.table_properties().log_retention_duration().as_millis())
                        .unwrap_or(i64::MAX);
                let cutoff_timestamp = (Utc::now().timestamp_millis() - retention_millis)
                    .div_euclid(24 * 60 * 60 * 1000)
                    * (24 * 60 * 60 * 1000);
                match cleanup_expired_delta_log_files(
                    s.as_ref(),
                    this.log_store.as_ref(),
                    cutoff_timestamp,
                    Some(post_commit_operation_id),
                )
                .await
                {
                    Ok(n) => num_log_files_cleaned_up = n as u64,
                    Err(e) => {
                        warn!(
                            "Failed to clean up expired log files for version {}: {e}",
                            this.version
                        );
                    }
                }
            }

            // Log compaction
            if let Some(compaction_interval) = compaction_info {
                let start_version = this.version + 1 - compaction_interval as i64;
                let retention_millis = i64::try_from(
                    state
                        .as_ref()
                        .map(|s| {
                            s.table_properties()
                                .deleted_file_retention_duration()
                                .as_millis()
                        })
                        .unwrap_or_default(),
                )
                .unwrap_or(i64::MAX);
                let min_file_retention_ts = Utc::now().timestamp_millis() - retention_millis;
                if let Err(e) = create_log_compaction_for(
                    start_version,
                    this.version,
                    this.log_store.as_ref(),
                    min_file_retention_ts,
                )
                .await
                {
                    warn!(
                        "Failed to create log compaction for versions {} to {}: {e}",
                        start_version, this.version
                    );
                }
            }

            // after hook
            if let Some(handler) = &this.custom_execute_handler
                && let Err(e) = handler
                    .after_post_commit_hook(
                        &this.log_store,
                        checkpoint_created,
                        post_commit_operation_id,
                    )
                    .await
            {
                warn!(
                    "after_post_commit_hook failed for version {}: {e}",
                    this.version
                );
            }

            let created_commit = created_commit_from_actions(this.version, &this.data.actions)?;
            let commit_actions = this.table_data.as_deref().map(|base| {
                crate::ddl::delta_commit_actions_from_actions(base, &this.data.actions)
            });
            let commit_timestamp = this.data.actions.iter().find_map(|action| match action {
                CommitAction::CommitInfo(info) => info.in_commit_timestamp.or(info.timestamp),
                _ => None,
            });
            let committed_metadata =
                this.data
                    .actions
                    .iter()
                    .rev()
                    .find_map(|action| match action {
                        CommitAction::Metadata(metadata) => Some(metadata.clone()),
                        _ => None,
                    });
            Ok(FinalizedCommit {
                version: this.version,
                commit_timestamp,
                snapshot: state,
                created_commit,
                commit_actions,
                committed_metadata,
                metrics: Metrics {
                    num_retries: this.metrics.num_retries,
                    new_checkpoint_created: checkpoint_created,
                    num_log_files_cleaned_up,
                },
            })
        })
    }
}

#[cfg(test)]
#[expect(clippy::unwrap_used)]
mod tests {
    use std::collections::HashMap;
    use std::sync::{Arc, Mutex};

    use datafusion_common::DataFusionError;
    use futures::stream::{self, BoxStream};
    use futures::{StreamExt, TryStreamExt};
    use object_store::memory::InMemory;
    use object_store::path::Path;
    use object_store::prefix::PrefixStore;
    use object_store::{
        CopyOptions, GetOptions, GetResult, GetResultPayload, ListResult, MultipartUpload,
        ObjectMeta, ObjectStore, PutMultipartOptions, PutPayload, PutResult,
    };
    use sail_common_datafusion::error::{
        CommitStateUnknownError, CommonErrorCause, PythonErrorCause, PythonErrorCauseExtractor,
    };
    use url::Url;

    use super::*;
    use crate::delta_log::{StorageConfig, default_logstore, get_actions};
    use crate::schema::protocol_for_create;
    use crate::spec::{
        Action, Add, CommitAction, CommitInfo, DataType, DeletionVectorDescriptor, DeltaError,
        DomainMetadata, LastCheckpointHint, Metadata, Protocol, Remove, SaveMode, StorageType,
        StructField, StructType, TableFeature, VersionChecksum, WriteOverwriteScope, checksum_path,
        commit_path, update_materialized_row_tracking_column_names,
    };

    fn test_log_store(store: Arc<dyn ObjectStore>) -> LogStoreRef {
        default_logstore(
            store.clone(),
            store,
            &Url::parse("memory:///").unwrap(),
            &StorageConfig,
        )
    }

    #[derive(Debug)]
    enum CommitPutFault {
        Landed,
        Collision(Bytes),
        Denied,
        AmbiguousLanded,
        AmbiguousNotLanded,
    }

    #[derive(Clone, Copy, Debug)]
    enum CommitReadFault {
        Denied,
        NotFound,
        Body,
    }

    impl CommitReadFault {
        fn error(self, path: &Path) -> ObjectStoreError {
            let source = Box::new(std::io::Error::other("injected commit read failure"));
            match self {
                Self::Denied => ObjectStoreError::PermissionDenied {
                    path: path.to_string(),
                    source,
                },
                Self::NotFound => ObjectStoreError::NotFound {
                    path: path.to_string(),
                    source,
                },
                Self::Body => ObjectStoreError::Generic {
                    store: "commit-body",
                    source,
                },
            }
        }
    }

    #[derive(Debug)]
    struct CommitFaultStore {
        inner: Arc<dyn ObjectStore>,
        target: Path,
        fault: Mutex<Option<(CommitPutFault, Option<CommitReadFault>)>>,
        read_fault: Mutex<Option<CommitReadFault>>,
        puts: Mutex<Vec<(Path, Bytes)>>,
        gets: Mutex<Vec<Path>>,
        deletes: Arc<Mutex<Vec<Path>>>,
    }

    impl CommitFaultStore {
        fn new(inner: Arc<dyn ObjectStore>, version: i64) -> Self {
            Self {
                inner,
                target: commit_path(version),
                fault: Mutex::new(None),
                read_fault: Mutex::new(None),
                puts: Mutex::new(Vec::new()),
                gets: Mutex::new(Vec::new()),
                deletes: Arc::new(Mutex::new(Vec::new())),
            }
        }

        fn arm(&self, put: CommitPutFault, read: Option<CommitReadFault>) {
            *self.fault.lock().unwrap() = Some((put, read));
        }

        fn commit_attempts(&self) -> Vec<Path> {
            self.puts
                .lock()
                .unwrap()
                .iter()
                .filter(|(path, _)| {
                    crate::delta_log::parse_commit_version_from_location(path).is_some()
                })
                .map(|(path, _)| path.clone())
                .collect()
        }

        fn attempted_bytes(&self) -> Bytes {
            self.puts
                .lock()
                .unwrap()
                .iter()
                .find(|(path, _)| path == &self.target)
                .unwrap()
                .1
                .clone()
        }
    }

    impl std::fmt::Display for CommitFaultStore {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            write!(f, "CommitFaultStore")
        }
    }

    #[async_trait]
    impl ObjectStore for CommitFaultStore {
        async fn put_opts(
            &self,
            location: &Path,
            payload: PutPayload,
            opts: PutOptions,
        ) -> object_store::Result<PutResult> {
            self.puts
                .lock()
                .unwrap()
                .push((location.clone(), payload.clone().into()));
            let fault = if location == &self.target {
                assert_eq!(opts.mode, PutMode::Create);
                self.fault.lock().unwrap().take()
            } else {
                None
            };
            if let Some((fault, read_fault)) = fault {
                let landed = match fault {
                    CommitPutFault::Landed => payload.clone(),
                    CommitPutFault::Collision(bytes) => bytes.into(),
                    CommitPutFault::Denied => {
                        return Err(ObjectStoreError::PermissionDenied {
                            path: location.to_string(),
                            source: Box::new(std::io::Error::other("injected commit put failure")),
                        });
                    }
                    CommitPutFault::AmbiguousLanded => {
                        self.inner.put_opts(location, payload.clone(), opts).await?;
                        *self.read_fault.lock().unwrap() = read_fault;
                        return Err(ObjectStoreError::Generic {
                            store: "test",
                            source: Box::new(std::io::Error::other("lost put acknowledgement")),
                        });
                    }
                    CommitPutFault::AmbiguousNotLanded => {
                        *self.read_fault.lock().unwrap() = read_fault;
                        return Err(ObjectStoreError::Generic {
                            store: "test",
                            source: Box::new(std::io::Error::other("put timed out")),
                        });
                    }
                };
                self.inner.put_opts(location, landed, opts.clone()).await?;
                *self.read_fault.lock().unwrap() = read_fault;
                // Model the conditional retry after a landed PUT's response was lost.
            }
            self.inner.put_opts(location, payload, opts).await
        }

        async fn put_multipart_opts(
            &self,
            location: &Path,
            opts: PutMultipartOptions,
        ) -> object_store::Result<Box<dyn MultipartUpload>> {
            self.inner.put_multipart_opts(location, opts).await
        }

        async fn get_opts(
            &self,
            location: &Path,
            options: GetOptions,
        ) -> object_store::Result<GetResult> {
            self.gets.lock().unwrap().push(location.clone());
            let fault = (location == &self.target)
                .then(|| *self.read_fault.lock().unwrap())
                .flatten();
            match fault {
                Some(fault @ (CommitReadFault::Denied | CommitReadFault::NotFound)) => {
                    Err(fault.error(location))
                }
                Some(CommitReadFault::Body) => {
                    let result = self.inner.get_opts(location, options).await?;
                    let error = CommitReadFault::Body.error(location);
                    Ok(GetResult {
                        meta: result.meta.clone(),
                        range: result.range.clone(),
                        attributes: result.attributes.clone(),
                        extensions: result.extensions.clone(),
                        // Even a complete matching first chunk must not hide a stream error.
                        payload: GetResultPayload::Stream(
                            result
                                .into_stream()
                                .chain(stream::once(async { Err(error) }))
                                .boxed(),
                        ),
                    })
                }
                None => self.inner.get_opts(location, options).await,
            }
        }

        fn delete_stream(
            &self,
            locations: BoxStream<'static, object_store::Result<Path>>,
        ) -> BoxStream<'static, object_store::Result<Path>> {
            let deletes = self.deletes.clone();
            self.inner.delete_stream(
                locations
                    .map_ok(move |path| {
                        deletes.lock().unwrap().push(path.clone());
                        path
                    })
                    .boxed(),
            )
        }

        fn list(
            &self,
            prefix: Option<&Path>,
        ) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
            self.inner.list(prefix)
        }

        async fn list_with_delimiter(
            &self,
            prefix: Option<&Path>,
        ) -> object_store::Result<ListResult> {
            self.inner.list_with_delimiter(prefix).await
        }

        async fn copy_opts(
            &self,
            from: &Path,
            to: &Path,
            options: CopyOptions,
        ) -> object_store::Result<()> {
            self.inner.copy_opts(from, to, options).await
        }
    }

    struct NoPythonError;

    impl PythonErrorCauseExtractor for NoPythonError {
        fn extract(_: &(dyn std::error::Error + 'static)) -> Option<PythonErrorCause> {
            None
        }
    }

    #[expect(clippy::panic)]
    fn assert_unknown_commit(error: TransactionError, fault: CommitReadFault, version: i64) {
        let TransactionError::LogStoreError { msg, source } = &error else {
            panic!("expected ambiguous outcome, got {error:?}");
        };
        assert!(msg.contains("commit outcome unknown; commit may have succeeded"));
        assert!(msg.contains(&format!("version {version}")));
        assert!(msg.contains(commit_path(version).as_ref()));
        let marker = source.downcast_ref::<CommitStateUnknownError>().unwrap();
        let original = std::error::Error::source(marker)
            .unwrap()
            .downcast_ref::<ObjectStoreError>()
            .unwrap();
        match (fault, original) {
            (CommitReadFault::Denied, ObjectStoreError::PermissionDenied { path, .. })
            | (CommitReadFault::NotFound, ObjectStoreError::NotFound { path, .. }) => {
                assert_eq!(path, commit_path(version).as_ref());
            }
            (CommitReadFault::Body, ObjectStoreError::Generic { store, .. }) => {
                assert_eq!(*store, "commit-body");
            }
            _ => panic!("original error was not preserved: {original:?}"),
        }
        assert_eq!(
            std::error::Error::source(original).unwrap().to_string(),
            "injected commit read failure"
        );
        let expected = format!("commit state unknown: {msg}: {original}");
        let error = DataFusionError::from(DeltaError::from(error));
        assert!(matches!(&error, DataFusionError::External(_)));
        let cause = CommonErrorCause::new::<NoPythonError>(&error);
        assert!(
            matches!(&cause, CommonErrorCause::CommitStateUnknown(message) if message == &expected)
        );
        assert!(!cause.is_retryable());
    }

    #[tokio::test]
    async fn log_store_commit_compares_exact_bytes() {
        let attempted = Bytes::from_static(b"{\"commitInfo\":{}}\n");
        // A true collision must contain different bytes.
        for existing in [
            None,
            Some(attempted.clone()),
            Some(Bytes::from_static(b"{\"commitInfo\":{\"timestamp\":1}}\n")),
            Some(Bytes::from_static(b"{ \"commitInfo\": {} }\n")),
        ] {
            let root = Arc::new(InMemory::new());
            let prefixed = Arc::new(PrefixStore::new(root.clone(), "table"));
            let store = Arc::new(CommitFaultStore::new(prefixed.clone(), 7));
            let log_store = default_logstore(
                store.clone(),
                root.clone(),
                &Url::parse("memory:///table").unwrap(),
                &StorageConfig,
            );
            if let Some(bytes) = &existing {
                prefixed
                    .put(&commit_path(7), bytes.clone().into())
                    .await
                    .unwrap();
            }
            let result = log_store
                .write_commit_entry(
                    7,
                    CommitOrBytes::LogBytes(attempted.clone()),
                    Uuid::new_v4(),
                )
                .await;
            if existing.as_ref().is_some_and(|bytes| bytes != &attempted) {
                assert!(matches!(
                    result,
                    Err(TransactionError::VersionAlreadyExists(7))
                ));
                log_store
                    .write_commit_entry(
                        8,
                        CommitOrBytes::LogBytes(attempted.clone()),
                        Uuid::new_v4(),
                    )
                    .await
                    .unwrap();
            } else {
                result.unwrap();
            }
            assert_eq!(
                *store.gets.lock().unwrap(),
                if existing.is_some() {
                    vec![commit_path(7)]
                } else {
                    vec![]
                }
            );
            let persisted = root
                .get(&Path::from("table/_delta_log/00000000000000000007.json"))
                .await
                .unwrap()
                .bytes()
                .await
                .unwrap();
            assert_eq!(persisted, existing.unwrap_or_else(|| attempted.clone()));
            assert!(store.deletes.lock().unwrap().is_empty());
        }
    }

    #[tokio::test]
    async fn log_store_landed_commit_is_success() {
        let store = Arc::new(CommitFaultStore::new(Arc::new(InMemory::new()), 7));
        let log_store = test_log_store(store.clone());
        store.arm(CommitPutFault::Landed, None);
        let bytes = Bytes::from_static(b"{\"commitInfo\":{}}\n");
        log_store
            .write_commit_entry(7, CommitOrBytes::LogBytes(bytes.clone()), Uuid::new_v4())
            .await
            .unwrap();
        assert_eq!(
            store
                .inner
                .get(&commit_path(7))
                .await
                .unwrap()
                .bytes()
                .await
                .unwrap(),
            bytes
        );
        assert_eq!(store.commit_attempts(), vec![commit_path(7)]);
        assert_eq!(*store.gets.lock().unwrap(), vec![commit_path(7)]);
        assert!(store.deletes.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn log_store_commit_read_failures_are_unknown() {
        for fault in [
            CommitReadFault::Denied,
            CommitReadFault::NotFound,
            CommitReadFault::Body,
        ] {
            let store = Arc::new(CommitFaultStore::new(Arc::new(InMemory::new()), 7));
            store.arm(CommitPutFault::Landed, Some(fault));
            let error = test_log_store(store.clone())
                .write_commit_entry(
                    7,
                    CommitOrBytes::LogBytes(Bytes::from_static(b"{}\n")),
                    Uuid::new_v4(),
                )
                .await
                .unwrap_err();
            assert_unknown_commit(error, fault, 7);
            assert_eq!(store.commit_attempts(), vec![commit_path(7)]);
            assert_eq!(*store.gets.lock().unwrap(), vec![commit_path(7)]);
            assert!(store.deletes.lock().unwrap().is_empty());
        }
    }

    #[tokio::test]
    async fn log_store_other_put_errors_are_unchanged() {
        let store = Arc::new(CommitFaultStore::new(Arc::new(InMemory::new()), 7));
        store.arm(CommitPutFault::Denied, None);
        let error = test_log_store(store.clone())
            .write_commit_entry(7, CommitOrBytes::LogBytes(Bytes::new()), Uuid::new_v4())
            .await
            .unwrap_err();
        assert!(matches!(
            error,
            TransactionError::ObjectStore {
                source: ObjectStoreError::PermissionDenied { .. }
            }
        ));
        assert!(store.gets.lock().unwrap().is_empty());
        assert!(
            store
                .inner
                .list(None)
                .try_collect::<Vec<_>>()
                .await
                .unwrap()
                .is_empty()
        );
        assert!(store.deletes.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn log_store_ambiguous_put_fails_closed() {
        let bytes = Bytes::from_static(b"{\"commitInfo\":{}}\n");

        // Both a lost acknowledgement after a durable write and an uncertain timeout fail closed
        // with CommitStateUnknownError so callers cannot treat the commit as safely rolled back or
        // silently ignore the lost reply.
        for fault in [
            CommitPutFault::AmbiguousLanded,
            CommitPutFault::AmbiguousNotLanded,
        ] {
            let store = Arc::new(CommitFaultStore::new(Arc::new(InMemory::new()), 7));
            store.arm(fault, None);
            let error = test_log_store(store.clone())
                .write_commit_entry(7, CommitOrBytes::LogBytes(bytes.clone()), Uuid::new_v4())
                .await
                .unwrap_err();
            let is_unknown = matches!(
                &error,
                TransactionError::LogStoreError { source, .. }
                    if source.is::<CommitStateUnknownError>()
            );
            assert!(
                is_unknown,
                "expected LogStoreError wrapping CommitStateUnknownError, got {error:?}"
            );
            assert!(store.gets.lock().unwrap().is_empty());
            assert!(store.deletes.lock().unwrap().is_empty());
        }
    }

    #[tokio::test]
    async fn discovery_create_reports_a_concurrent_version_zero()
    -> Result<(), Box<dyn std::error::Error>> {
        use datafusion::arrow::datatypes::DataType;
        use datafusion::prelude::SessionContext;
        use sail_common_datafusion::lakesource::{
            DeltaCreateOptions, LakeSource, LakeSourceCreateTableColumn, LakeSourceCreateTableInfo,
        };

        use crate::DeltaLakeSource;

        let (winner, _, commit) = commit_fault_fixture(CommitCase::Create).await;
        commit.await?;
        let bytes = winner.get(&commit_path(0)).await?.bytes().await?;
        let store = Arc::new(CommitFaultStore::new(Arc::new(InMemory::new()), 0));
        store.arm(CommitPutFault::Collision(bytes.clone()), None);
        let session = SessionContext::new();
        let url = Url::parse("memory:///")?;
        session.register_object_store(&url, store.clone());
        let info = LakeSourceCreateTableInfo {
            path: url.to_string(),
            columns: vec![LakeSourceCreateTableColumn {
                name: "other".into(),
                data_type: DataType::Int64,
                nullable: true,
                metadata: Default::default(),
                comment: None,
                default: None,
                generated_always_as: None,
                identity: None,
            }],
            comment: None,
            partition_by: vec![],
            cluster_by: None,
            properties: vec![],
            replace: false,
            lakehouse_table: None,
            delta_create: Some(DeltaCreateOptions {
                discover_existing: true,
                ..Default::default()
            }),
        };
        let result = DeltaLakeSource
            .create_table_metadata(&session.task_ctx(), info)
            .await?;
        assert!(result.already_exists);
        assert_eq!(store.commit_attempts(), vec![commit_path(0)]);
        assert_eq!(store.get(&commit_path(0)).await?.bytes().await?, bytes);
        assert_eq!(test_log_store(store).get_latest_version(-1).await?, 0);
        Ok(())
    }

    #[tokio::test]
    async fn discovery_create_write_races_preserve_only_the_winners_files()
    -> Result<(), Box<dyn std::error::Error>> {
        use datafusion::arrow::array::{ArrayRef, Int64Array, StringArray};
        use datafusion::arrow::record_batch::RecordBatch;
        use datafusion::datasource::memory::MemorySourceConfig;
        use datafusion::physical_plan::ExecutionPlan;
        use datafusion::prelude::SessionContext;
        use sail_common_datafusion::datasource::PhysicalSinkMode;
        use sail_data_source::options::ResolveOptions;

        use crate::options::r#gen::DeltaWriteOptions;
        use crate::physical_plan::{
            DeltaCommitExec, DeltaWriterExec, DeltaWriterExecOptions, prepare_delta_write_context,
        };

        let (winner, _, commit) = commit_fault_fixture(CommitCase::Create).await;
        commit.await?;
        let bytes = winner.get(&commit_path(0)).await?.bytes().await?;
        let batch = RecordBatch::try_from_iter([
            ("id", Arc::new(Int64Array::from(vec![1])) as ArrayRef),
            (
                "part",
                Arc::new(StringArray::from(vec!["a/b%"])) as ArrayRef,
            ),
        ])?;
        let schema = batch.schema();
        let input = MemorySourceConfig::try_new_exec(
            &[vec![batch.clone()], vec![batch]],
            schema.clone(),
            None,
        )?;
        let url = Url::parse("memory:///")?;
        let partitions = vec!["part".to_string()];
        let session = SessionContext::new();
        let mut options = DeltaWriterExecOptions::try_from(DeltaWriteOptions::resolve(
            &session.state(),
            vec![],
        )?)?;
        options.discover_existing = true;

        for mode in [
            PhysicalSinkMode::IgnoreIfExists,
            PhysicalSinkMode::ErrorIfExists,
        ] {
            let context = prepare_delta_write_context(
                &url,
                None,
                &options,
                &HashMap::new(),
                &partitions,
                &mode,
                false,
                &schema,
                None,
                None,
                None,
            )?;
            let writer = DeltaWriterExec::new(
                input.clone(),
                url.clone(),
                options.clone(),
                HashMap::new(),
                partitions.clone(),
                mode.clone(),
                false,
                schema.clone(),
                context.clone(),
            )?;
            // Publish before either worker, between workers, at commit refresh, or on PUT.
            // A lost acknowledgement after our own PUT must retain both data files.
            for (before_partition, fault) in [
                (Some(0), None),
                (Some(1), None),
                (Some(2), None),
                (None, Some(CommitPutFault::Collision(bytes.clone()))),
                (None, Some(CommitPutFault::AmbiguousLanded)),
            ] {
                let (store, log_store, _) = commit_fault_fixture(CommitCase::Create).await;
                session.register_object_store(&url, store.clone());
                let mut expected = optimize_conflict_objects(store.as_ref()).await;
                let unknown = matches!(fault, Some(CommitPutFault::AmbiguousLanded));
                if let Some(fault) = fault {
                    store.arm(fault, None);
                }
                let mut actions = vec![];
                for partition in 0..=2 {
                    if before_partition == Some(partition) {
                        store
                            .inner
                            .put(&commit_path(0), bytes.clone().into())
                            .await?;
                    }
                    if partition < 2 {
                        actions.extend(
                            writer
                                .execute(partition, session.task_ctx())?
                                .try_collect::<Vec<_>>()
                                .await?,
                        );
                    }
                }
                let written = optimize_conflict_objects(store.as_ref()).await;
                let files = written
                    .keys()
                    .filter(|key| !expected.contains_key(*key) && key.ends_with(".parquet"))
                    .cloned()
                    .collect::<HashSet<_>>();
                assert_eq!(files.len(), before_partition.unwrap_or(2));
                let actions = MemorySourceConfig::try_new_exec(&[actions], writer.schema(), None)?;
                let commit = DeltaCommitExec::new(
                    actions,
                    url.clone(),
                    partitions.clone(),
                    false,
                    schema.clone(),
                    mode.clone(),
                    None,
                    context.commit_context.clone(),
                    None,
                );
                let result = commit
                    .execute_stream(session.task_ctx(), true)?
                    .try_collect::<Vec<_>>()
                    .await;
                if unknown {
                    let cause = CommonErrorCause::new::<NoPythonError>(&result.unwrap_err());
                    assert!(matches!(cause, CommonErrorCause::CommitStateUnknown(_)));
                    assert!(store.deletes.lock().unwrap().is_empty());
                    expected = written;
                    expected.insert(commit_path(0).to_string(), store.attempted_bytes());
                } else {
                    if matches!(mode, PhysicalSinkMode::IgnoreIfExists) {
                        assert_eq!(result?, vec![commit.output().empty_batch()?]);
                    } else {
                        let cause = CommonErrorCause::new::<NoPythonError>(&result.unwrap_err());
                        assert!(matches!(cause, CommonErrorCause::NonRetryable(inner)
                            if matches!(*inner, CommonErrorCause::Plan(_))));
                    }
                    expected.insert(commit_path(0).to_string(), bytes.clone());
                }
                assert_eq!(log_store.get_latest_version(-1).await?, 0);
                assert_eq!(optimize_conflict_objects(store.as_ref()).await, expected);
                let published = store.get(&commit_path(0)).await?.bytes().await?;
                let adds = get_actions(0, &published)?
                    .into_iter()
                    .filter_map(|action| match action {
                        Action::Add(add) => {
                            Some(Path::from_url_path(add.path).unwrap().to_string())
                        }
                        _ => None,
                    })
                    .collect::<HashSet<_>>();
                assert_eq!(
                    adds,
                    if unknown {
                        files
                    } else {
                        HashSet::from(["base.parquet".into()])
                    }
                );
            }
        }
        Ok(())
    }

    #[tokio::test]
    async fn snapshotless_replacement_commit_rejects_concurrently_created_log() {
        let protocol = Protocol::new(1, 2, None, None);
        let schema = StructType::try_new(vec![StructField::nullable(
            "id",
            crate::spec::DataType::Primitive(crate::spec::PrimitiveType::Long),
        )])
        .unwrap();
        let make_metadata = || {
            Metadata::try_new(
                None,
                None,
                schema.clone(),
                Vec::<String>::new(),
                0,
                HashMap::new(),
            )
            .unwrap()
        };
        let make_add = |path: &str| Add {
            path: path.to_string(),
            partition_values: HashMap::new(),
            size: 16,
            modification_time: 1,
            data_change: true,
            ..Default::default()
        };
        let make_operation = |metadata: &Metadata| DeltaOperation::Create {
            mode: SaveMode::ErrorIfExists,
            location: "memory:///table".to_string(),
            protocol: Box::new(protocol.clone()),
            metadata: Box::new(metadata.clone()),
        };

        // 1. Second missing-table RTAS arrives after version 0 is already committed.
        let store = Arc::new(InMemory::new());
        let log_store = test_log_store(store.clone());
        let first_metadata = make_metadata();
        CommitBuilder::default()
            .with_actions(vec![
                CommitAction::Protocol(protocol.clone()),
                CommitAction::Metadata(first_metadata.clone()),
                CommitAction::Add(make_add("first.parquet")),
            ])
            .with_reject_concurrent_creation(true)
            .build(None, log_store.clone(), make_operation(&first_metadata))
            .await
            .unwrap();

        let second_metadata = make_metadata();
        let err = CommitBuilder::default()
            .with_actions(vec![
                CommitAction::Protocol(protocol.clone()),
                CommitAction::Metadata(second_metadata.clone()),
                CommitAction::Add(make_add("second.parquet")),
            ])
            .with_reject_concurrent_creation(true)
            .build(None, log_store.clone(), make_operation(&second_metadata))
            .await
            .err()
            .unwrap();
        assert!(
            matches!(
                err,
                DeltaError::Transaction(TransactionError::CommitConflict(
                    CommitConflictError::MetadataChanged
                ))
            ),
            "expected MetadataChanged conflict, got {err:?}"
        );
        assert_eq!(log_store.get_latest_version(0).await.unwrap(), 0);
        let snapshot = DeltaSnapshot::try_new(log_store.as_ref(), Default::default(), None, None)
            .await
            .unwrap();
        let files: Vec<String> = snapshot.adds().iter().map(|add| add.path.clone()).collect();
        assert_eq!(files, vec!["first.parquet".to_string()]);

        // 2. Second missing-table RTAS races directly on version 0 conditional PUT.
        let winning_bytes = store
            .get(&commit_path(0))
            .await
            .unwrap()
            .bytes()
            .await
            .unwrap();
        let race_store = Arc::new(CommitFaultStore::new(Arc::new(InMemory::new()), 0));
        race_store.arm(CommitPutFault::Collision(winning_bytes), None);
        let race_log_store = test_log_store(race_store.clone());
        let race_metadata = make_metadata();
        let race_err = CommitBuilder::default()
            .with_actions(vec![
                CommitAction::Protocol(protocol.clone()),
                CommitAction::Metadata(race_metadata.clone()),
                CommitAction::Add(make_add("second.parquet")),
            ])
            .with_reject_concurrent_creation(true)
            .build(None, race_log_store.clone(), make_operation(&race_metadata))
            .await
            .err()
            .unwrap();
        assert!(
            matches!(
                race_err,
                DeltaError::Transaction(TransactionError::CommitConflict(
                    CommitConflictError::MetadataChanged
                ))
            ),
            "expected MetadataChanged conflict on version-0 race, got {race_err:?}"
        );
        assert_eq!(race_log_store.get_latest_version(0).await.unwrap(), 0);
        let race_snapshot =
            DeltaSnapshot::try_new(race_log_store.as_ref(), Default::default(), None, None)
                .await
                .unwrap();
        let race_files: Vec<String> = race_snapshot
            .adds()
            .iter()
            .map(|add| add.path.clone())
            .collect();
        assert_eq!(race_files, vec!["first.parquet".to_string()]);
    }

    #[derive(Clone, Copy, Debug)]
    enum CommitCase {
        Create,
        Append,
        Overwrite,
        Remove,
    }

    impl CommitCase {
        fn version(self) -> i64 {
            if matches!(self, Self::Create) { 0 } else { 1 }
        }

        fn expected_paths(self) -> Vec<&'static str> {
            match self {
                Self::Create => vec!["base.parquet"],
                Self::Append => vec!["base.parquet", "new.parquet"],
                Self::Overwrite => vec!["new.parquet"],
                Self::Remove => vec![],
            }
        }
    }

    fn commit_test_add(path: &str) -> Add {
        Add {
            path: path.to_string(),
            size: 5,
            data_change: true,
            stats: Some(r#"{"numRecords":1}"#.to_string()),
            ..Default::default()
        }
    }

    async fn commit_fault_fixture(
        case: CommitCase,
    ) -> (Arc<CommitFaultStore>, LogStoreRef, PreCommit) {
        let inner = Arc::new(InMemory::new());
        // These sentinels verify that failure handling never deletes a data object.
        for path in ["base.parquet", "new.parquet", "winner.parquet"] {
            inner
                .put(&Path::from(path), Bytes::from_static(b"data!").into())
                .await
                .unwrap();
        }
        let store = Arc::new(CommitFaultStore::new(inner, case.version()));
        let log_store = test_log_store(store.clone());
        let protocol = Protocol::new(1, 2, None, None);
        let metadata = test_metadata([("delta.checkpointInterval", "1")]);
        let create = CommitBuilder::from(CommitProperties::default())
            .with_actions(vec![
                CommitAction::Protocol(protocol.clone()),
                CommitAction::Metadata(metadata.clone()),
                CommitAction::Add(commit_test_add("base.parquet")),
            ])
            .build(
                None,
                log_store.clone(),
                DeltaOperation::Create {
                    mode: SaveMode::ErrorIfExists,
                    location: "memory:///".to_string(),
                    protocol: Box::new(protocol),
                    metadata: Box::new(metadata),
                },
            );
        if matches!(case, CommitCase::Create) {
            return (store, log_store, create);
        }
        let snapshot = create.await.unwrap().snapshot;
        let remove = CommitAction::Remove(Remove {
            path: "base.parquet".to_string(),
            deletion_timestamp: Some(Utc::now().timestamp_millis()),
            data_change: true,
            extended_file_metadata: Some(true),
            partition_values: Some(HashMap::new()),
            size: Some(5),
            ..Default::default()
        });
        let (actions, operation) = match case {
            CommitCase::Append => (
                vec![CommitAction::Add(commit_test_add("new.parquet"))],
                DeltaOperation::Write {
                    mode: SaveMode::Append,
                    partition_by: None,
                    predicate: None,
                    overwrite_scope: None,
                },
            ),
            CommitCase::Overwrite => (
                vec![remove, CommitAction::Add(commit_test_add("new.parquet"))],
                DeltaOperation::Write {
                    mode: SaveMode::Overwrite,
                    partition_by: None,
                    predicate: None,
                    overwrite_scope: Some(WriteOverwriteScope::FullTable),
                },
            ),
            CommitCase::Remove => (vec![remove], DeltaOperation::Delete { predicate: None }),
            CommitCase::Create => unreachable!(),
        };
        let commit = CommitBuilder::from(CommitProperties::default())
            .with_actions(actions)
            .build(snapshot, log_store.clone(), operation);
        (store, log_store, commit)
    }

    async fn assert_commit_artifacts_untouched(store: &CommitFaultStore, version: i64) {
        let mut versions = store
            .inner
            .list(None)
            .try_collect::<Vec<_>>()
            .await
            .unwrap()
            .iter()
            .filter_map(|entry| {
                crate::delta_log::parse_commit_version_from_location(&entry.location)
            })
            .collect::<Vec<_>>();
        versions.sort_unstable();
        assert_eq!(versions, (0..=version).collect::<Vec<_>>());
        assert!(store.deletes.lock().unwrap().is_empty());
        for path in ["base.parquet", "new.parquet", "winner.parquet"] {
            assert_eq!(
                store
                    .inner
                    .get(&Path::from(path))
                    .await
                    .unwrap()
                    .bytes()
                    .await
                    .unwrap(),
                "data!"
            );
        }
    }

    async fn assert_landed_commit(case: CommitCase) {
        let (store, log_store, commit) = commit_fault_fixture(case).await;
        let expected_file_actions = commit
            .data
            .actions
            .iter()
            .filter(|action| matches!(action, CommitAction::Add(_) | CommitAction::Remove(_)))
            .cloned()
            .map(Action::from)
            .collect::<Vec<_>>();
        store.arm(CommitPutFault::Landed, None);
        let result = commit.await.unwrap();
        let version = case.version();
        assert_eq!(result.snapshot.unwrap().version(), version);
        assert_eq!(result.metrics.num_retries, 0);
        assert_eq!(
            store.commit_attempts(),
            (0..=version).map(commit_path).collect::<Vec<_>>()
        );
        assert_eq!(
            log_store.read_commit_entry(version).await.unwrap().unwrap(),
            store.attempted_bytes()
        );
        let actions = read_commit_actions(&log_store, version).await;
        let files = actions
            .into_iter()
            .filter(|action| matches!(action, Action::Add(_) | Action::Remove(_)))
            .collect::<Vec<_>>();
        assert_eq!(files, expected_file_actions);
        let checksum = read_version_checksum(&log_store, version).await;
        assert_eq!(checksum.num_files, case.expected_paths().len() as i64);
        assert_eq!(checksum.table_size_bytes, checksum.num_files * 5);
        assert_eq!(result.metrics.new_checkpoint_created, version == 1);
        if version == 1 {
            let bytes = store
                .inner
                .get(&Path::from("_delta_log/_last_checkpoint"))
                .await
                .unwrap()
                .bytes()
                .await
                .unwrap();
            let hint: LastCheckpointHint = serde_json::from_slice(&bytes).unwrap();
            assert_eq!(hint.version, version);
            store
                .inner
                .head(&Path::from(
                    "_delta_log/00000000000000000001.checkpoint.parquet",
                ))
                .await
                .unwrap();
        }
        let reopened = DeltaSnapshot::try_new(log_store.as_ref(), Default::default(), None, None)
            .await
            .unwrap();
        assert_eq!(reopened.version(), version);
        let mut paths = reopened
            .adds()
            .iter()
            .map(|add| add.path.as_str())
            .collect::<Vec<_>>();
        paths.sort_unstable();
        assert_eq!(paths, case.expected_paths());
        assert_commit_artifacts_untouched(&store, version).await;
    }

    #[tokio::test]
    async fn concurrent_app_transactions_conflict_on_create_and_append() {
        for case in [CommitCase::Create, CommitCase::Append] {
            let (_, log_store, mut first) = commit_fault_fixture(case).await;
            first.data.actions.push(CommitAction::Txn(Transaction {
                app_id: "app".into(),
                version: 0,
                last_updated: None,
            }));
            let second = CommitBuilder::from(CommitProperties::default())
                .with_actions(first.data.actions.clone())
                .build(
                    first.table_data.clone(),
                    log_store.clone(),
                    first.data.operation.clone(),
                );
            first.await.unwrap();
            assert!(matches!(
                second.await,
                Err(DeltaError::Transaction(TransactionError::CommitConflict(
                    CommitConflictError::ConcurrentTransaction
                )))
            ));
            assert_eq!(
                log_store.get_latest_version(-1).await.unwrap(),
                case.version()
            );
        }
    }

    #[tokio::test]
    async fn landed_create_finishes_at_original_version() {
        assert_landed_commit(CommitCase::Create).await;
    }

    #[tokio::test]
    async fn landed_blind_append_finishes_at_original_version() {
        assert_landed_commit(CommitCase::Append).await;
    }

    #[tokio::test]
    async fn landed_nonblind_overwrite_finishes_at_original_version() {
        assert_landed_commit(CommitCase::Overwrite).await;
    }

    #[tokio::test]
    async fn landed_remove_finishes_at_original_version() {
        assert_landed_commit(CommitCase::Remove).await;
    }

    #[tokio::test]
    #[expect(clippy::panic)]
    async fn landed_commit_read_failures_stop_without_retries() {
        for case in [
            CommitCase::Create,
            CommitCase::Append,
            CommitCase::Overwrite,
            CommitCase::Remove,
        ] {
            for fault in [
                CommitReadFault::Denied,
                CommitReadFault::NotFound,
                CommitReadFault::Body,
            ] {
                let (store, _, commit) = commit_fault_fixture(case).await;
                store.arm(CommitPutFault::Landed, Some(fault));
                let error = commit.await.err().unwrap();
                let DeltaError::Transaction(error) = error else {
                    panic!("unexpected error: {error:?}");
                };
                let version = case.version();
                assert_unknown_commit(error, fault, version);
                assert_eq!(
                    store.commit_attempts(),
                    (0..=version).map(commit_path).collect::<Vec<_>>()
                );
                assert_eq!(
                    store
                        .inner
                        .get(&commit_path(version))
                        .await
                        .unwrap()
                        .bytes()
                        .await
                        .unwrap(),
                    store.attempted_bytes()
                );
                assert!(matches!(
                    store.inner.head(&checksum_path(version)).await,
                    Err(ObjectStoreError::NotFound { .. })
                ));
                assert_commit_artifacts_untouched(&store, version).await;
            }
        }
    }

    #[tokio::test]
    async fn different_commit_bytes_preserve_retry_policy() {
        for case in [
            CommitCase::Create,
            CommitCase::Append,
            CommitCase::Overwrite,
            CommitCase::Remove,
        ] {
            let (store, log_store, commit) = commit_fault_fixture(case).await;
            let mut winner = commit
                .data
                .actions
                .iter()
                .filter(|action| {
                    matches!(
                        action,
                        CommitAction::Protocol(_) | CommitAction::Metadata(_)
                    )
                })
                .cloned()
                .collect::<Vec<_>>();
            winner.push(CommitAction::Add(commit_test_add("winner.parquet")));
            let winner = CommitData::new(
                winner,
                DeltaOperation::Write {
                    mode: SaveMode::Append,
                    partition_by: None,
                    predicate: None,
                    overwrite_scope: None,
                },
                HashMap::new(),
                OperationMetrics::default(),
                vec![],
                Some("competing writer".to_string()),
                false,
            );
            let winner_bytes = actions_to_log_bytes(&winner.actions).unwrap();
            store.arm(CommitPutFault::Collision(winner_bytes.clone()), None);
            let result = commit.await;
            let version = case.version();
            assert_eq!(
                log_store.read_commit_entry(version).await.unwrap().unwrap(),
                winner_bytes
            );
            assert_ne!(store.attempted_bytes(), winner_bytes);
            let expected_version = if matches!(case, CommitCase::Create | CommitCase::Append) {
                let result = result.unwrap();
                assert_eq!(result.metrics.num_retries, 1);
                assert_eq!(result.snapshot.unwrap().version(), version + 1);
                version + 1
            } else {
                assert!(matches!(
                    result,
                    Err(DeltaError::Transaction(TransactionError::CommitConflict(
                        CommitConflictError::ConcurrentAppend
                    )))
                ));
                version
            };
            assert_eq!(
                store.commit_attempts(),
                (0..=expected_version).map(commit_path).collect::<Vec<_>>()
            );
            assert_commit_artifacts_untouched(&store, expected_version).await;
        }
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

    async fn optimize_conflict_add(
        store: &dyn ObjectStore,
        path: &str,
        partition: &str,
        ids: Vec<i64>,
    ) -> Add {
        use datafusion::arrow::array::Int64Array;
        use datafusion::arrow::datatypes::{DataType as ArrowType, Field, Schema};
        use datafusion::arrow::record_batch::RecordBatch;
        use parquet::arrow::ArrowWriter;

        let schema = Arc::new(Schema::new(vec![Field::new("id", ArrowType::Int64, false)]));
        let count = ids.len();
        let batch =
            RecordBatch::try_new(schema.clone(), vec![Arc::new(Int64Array::from(ids))]).unwrap();
        let mut writer = ArrowWriter::try_new(Vec::new(), schema, None).unwrap();
        writer.write(&batch).unwrap();
        let bytes = writer.into_inner().unwrap();
        let size = bytes.len() as i64;
        store.put(&Path::from(path), bytes.into()).await.unwrap();
        Add {
            path: path.to_string(),
            partition_values: HashMap::from([("part".to_string(), Some(partition.to_string()))]),
            size,
            data_change: true,
            stats: Some(serde_json::json!({"numRecords": count}).to_string()),
            ..Default::default()
        }
    }

    fn optimize_conflict_remove(add: &Add, data_change: bool) -> CommitAction {
        CommitAction::Remove(Remove {
            path: add.path.clone(),
            deletion_timestamp: Some(Utc::now().timestamp_millis()),
            data_change,
            extended_file_metadata: Some(true),
            partition_values: Some(add.partition_values.clone()),
            size: Some(add.size),
            deletion_vector: add.deletion_vector.clone(),
            ..Default::default()
        })
    }

    async fn optimize_conflict_objects(
        store: &dyn ObjectStore,
    ) -> std::collections::BTreeMap<String, Bytes> {
        let mut objects = std::collections::BTreeMap::new();
        for entry in store.list(None).try_collect::<Vec<_>>().await.unwrap() {
            let bytes = store
                .get(&entry.location)
                .await
                .unwrap()
                .bytes()
                .await
                .unwrap();
            objects.insert(entry.location.to_string(), bytes);
        }
        objects
    }

    async fn optimize_conflict_rows(
        store: &dyn ObjectStore,
        snapshot: &DeltaSnapshot,
    ) -> Vec<(i64, String)> {
        use datafusion::arrow::array::Int64Array;
        use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;

        let mut rows = vec![];
        for add in snapshot.adds() {
            assert!(add.deletion_vector.is_none());
            let bytes = store
                .get(&Path::from(add.path.as_str()))
                .await
                .unwrap()
                .bytes()
                .await
                .unwrap();
            let reader = ParquetRecordBatchReaderBuilder::try_new(bytes)
                .unwrap()
                .build()
                .unwrap();
            for batch in reader {
                let batch = batch.unwrap();
                let ids = batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .unwrap();
                let partition = add.partition_values["part"].as_ref().unwrap();
                rows.extend(ids.values().iter().map(|id| (*id, partition.clone())));
            }
        }
        rows.sort();
        rows
    }

    // SPDX-SnippetBegin
    // SPDX-License-Identifier: Apache-2.0
    // SPDX-SnippetComment: Credit: https://github.com/delta-io/delta/blob/v4.4.1/spark/src/test/scala/org/apache/spark/sql/delta/optimize/OptimizeConflictSuite.scala#L43-L97
    #[tokio::test]
    async fn optimize_prepared_commit_checks_intervening_business_writes() {
        for case in [
            "delete",
            "overwrite",
            "append-same",
            "append-disjoint",
            "delete-disjoint",
        ] {
            let store = Arc::new(InMemory::new());
            let log_store = test_log_store(store.clone());
            let first =
                optimize_conflict_add(store.as_ref(), "part=a/first.parquet", "a", vec![1]).await;
            let second =
                optimize_conflict_add(store.as_ref(), "part=a/second.parquet", "a", vec![2]).await;
            let other =
                optimize_conflict_add(store.as_ref(), "part=b/other.parquet", "b", vec![10]).await;
            let mut compacted =
                optimize_conflict_add(store.as_ref(), "part=a/compacted.parquet", "a", vec![1, 2])
                    .await;
            compacted.data_change = false;
            let (partition, id) = if case == "append-disjoint" {
                ("b", 11)
            } else {
                ("a", 99)
            };
            let business = optimize_conflict_add(
                store.as_ref(),
                &format!("part={partition}/business.parquet"),
                partition,
                vec![id],
            )
            .await;
            let metadata = Metadata::try_new(
                None,
                None,
                StructType::try_new([
                    StructField::not_null("id", DataType::LONG),
                    StructField::not_null("part", DataType::STRING),
                ])
                .unwrap(),
                vec!["part".to_string()],
                0,
                HashMap::new(),
            )
            .unwrap();
            let protocol = Protocol::new(1, 2, None, None);
            let initial = CommitBuilder::default()
                .with_actions(vec![
                    CommitAction::Protocol(protocol.clone()),
                    CommitAction::Metadata(metadata.clone()),
                    CommitAction::Add(first.clone()),
                    CommitAction::Add(second.clone()),
                    CommitAction::Add(other.clone()),
                ])
                .build(
                    None,
                    log_store.clone(),
                    DeltaOperation::Create {
                        mode: SaveMode::ErrorIfExists,
                        location: "memory:///".to_string(),
                        protocol: Box::new(protocol),
                        metadata: Box::new(metadata),
                    },
                )
                .await
                .unwrap()
                .snapshot
                .unwrap();
            let optimize_actions = vec![
                optimize_conflict_remove(&first, false),
                optimize_conflict_remove(&second, false),
                CommitAction::Add(compacted.clone()),
            ];
            let before_prepare = optimize_conflict_objects(store.as_ref()).await;
            let prepared = CommitBuilder::default()
                .with_actions(optimize_actions.clone())
                .build(
                    Some(initial.clone()),
                    log_store.clone(),
                    DeltaOperation::Optimize {
                        predicate: Some("part = 'a'".to_string()),
                        z_order_by: vec![],
                        cluster_by: vec![],
                    },
                )
                .into_prepared_commit_future()
                .await
                .unwrap();
            assert_eq!(
                optimize_conflict_objects(store.as_ref()).await,
                before_prepare,
                "{case}"
            );
            assert_eq!(log_store.get_latest_version(0).await.unwrap(), 0);

            let (business_actions, operation) = match case {
                "delete" | "delete-disjoint" => (
                    vec![optimize_conflict_remove(
                        if case == "delete" { &first } else { &other },
                        true,
                    )],
                    DeltaOperation::Delete {
                        predicate: Some(format!("id = {}", if case == "delete" { 1 } else { 10 })),
                    },
                ),
                "overwrite" => (
                    vec![
                        optimize_conflict_remove(&first, true),
                        CommitAction::Add(business.clone()),
                    ],
                    DeltaOperation::Write {
                        mode: SaveMode::Overwrite,
                        partition_by: None,
                        predicate: Some("id = 1".to_string()),
                        overwrite_scope: Some(WriteOverwriteScope::Partial),
                    },
                ),
                _ => (
                    vec![CommitAction::Add(business.clone())],
                    DeltaOperation::Write {
                        mode: SaveMode::Append,
                        partition_by: None,
                        predicate: None,
                        overwrite_scope: None,
                    },
                ),
            };
            let winner = CommitBuilder::default()
                .with_actions(business_actions.clone())
                .build(Some(initial.clone()), log_store.clone(), operation)
                .await
                .unwrap();
            assert_eq!(winner.snapshot.as_ref().unwrap().version(), 1);
            let winner_objects = optimize_conflict_objects(store.as_ref()).await;
            let winner_actions = read_commit_actions(&log_store, 1).await;
            let file_actions = |actions: Vec<Action>| {
                actions
                    .into_iter()
                    .filter(|action| matches!(action, Action::Add(_) | Action::Remove(_)))
                    .collect::<Vec<_>>()
            };
            assert_eq!(
                file_actions(winner_actions.clone()),
                business_actions
                    .into_iter()
                    .map(Action::from)
                    .collect::<Vec<_>>()
            );
            let compatible = case.starts_with("append-") || case == "delete-disjoint";
            let result = prepared.await;
            if compatible {
                let finalized = result.unwrap().await.unwrap();
                assert_eq!(finalized.snapshot.unwrap().version(), 2);
                assert_eq!(
                    file_actions(read_commit_actions(&log_store, 2).await),
                    optimize_actions
                        .into_iter()
                        .map(Action::from)
                        .collect::<Vec<_>>()
                );
            } else {
                assert!(
                    matches!(
                        result,
                        Err(DeltaError::Transaction(TransactionError::CommitConflict(
                            CommitConflictError::ConcurrentDeleteRead
                        )))
                    ),
                    "{case}"
                );
                assert_eq!(
                    optimize_conflict_objects(store.as_ref()).await,
                    winner_objects,
                    "{case}"
                );
            }
            assert_eq!(read_commit_actions(&log_store, 1).await, winner_actions);
            let version = if compatible { 2 } else { 1 };
            assert_eq!(log_store.get_latest_version(0).await.unwrap(), version);
            let reopened =
                DeltaSnapshot::try_new(log_store.as_ref(), Default::default(), Some(version), None)
                    .await
                    .unwrap();
            let mut expected_adds = match case {
                "delete" => vec![second.clone(), other.clone()],
                "overwrite" => vec![second.clone(), other.clone(), business.clone()],
                "delete-disjoint" => vec![compacted.clone()],
                _ => vec![compacted.clone(), other.clone(), business.clone()],
            };
            expected_adds.sort_by(|a, b| a.path.cmp(&b.path));
            let mut actual_adds = reopened.adds().to_vec();
            actual_adds.sort_by(|a, b| a.path.cmp(&b.path));
            assert_eq!(actual_adds, expected_adds, "{case}");
            let expected_rows = match case {
                "delete" => vec![(2, "a"), (10, "b")],
                "overwrite" => vec![(2, "a"), (10, "b"), (99, "a")],
                "append-same" => vec![(1, "a"), (2, "a"), (10, "b"), (99, "a")],
                "append-disjoint" => vec![(1, "a"), (2, "a"), (10, "b"), (11, "b")],
                "delete-disjoint" => vec![(1, "a"), (2, "a")],
                _ => unreachable!(),
            }
            .into_iter()
            .map(|(id, part)| (id, part.to_string()))
            .collect::<Vec<_>>();
            assert_eq!(
                optimize_conflict_rows(store.as_ref(), &reopened).await,
                expected_rows,
                "{case}"
            );
            assert_eq!(
                optimize_conflict_rows(store.as_ref(), &initial).await,
                vec![
                    (1, "a".to_string()),
                    (2, "a".to_string()),
                    (10, "b".to_string())
                ]
            );
            let final_objects = optimize_conflict_objects(store.as_ref()).await;
            for (path, bytes) in before_prepare {
                assert_eq!(final_objects.get(&path), Some(&bytes), "{case}: {path}");
            }
            let mut versions = store
                .list(None)
                .try_collect::<Vec<_>>()
                .await
                .unwrap()
                .iter()
                .filter_map(|entry| {
                    crate::delta_log::parse_commit_version_from_location(&entry.location)
                })
                .collect::<Vec<_>>();
            versions.sort_unstable();
            assert_eq!(versions, (0..=version).collect::<Vec<_>>());
        }
    }
    // SPDX-SnippetEnd

    fn deletion_vector_add(stats: Option<&str>, cardinality: i64) -> Add {
        Add {
            path: "part-00000.parquet".to_string(),
            partition_values: HashMap::new(),
            size: 1,
            modification_time: 0,
            data_change: true,
            stats: stats.map(str::to_string),
            deletion_vector: Some(DeletionVectorDescriptor {
                storage_type: StorageType::Inline,
                path_or_inline_dv: "encoded-dv".to_string(),
                offset: None,
                size_in_bytes: 1,
                cardinality,
            }),
            ..Default::default()
        }
    }

    fn deletion_vector_commit_actions(
        metadata: Metadata,
        file_actions: impl IntoIterator<Item = CommitAction>,
    ) -> Vec<CommitAction> {
        let mut actions = vec![
            CommitAction::Protocol(Protocol::new(
                3,
                7,
                Some(vec![TableFeature::DeletionVectors]),
                Some(vec![TableFeature::DeletionVectors]),
            )),
            CommitAction::Metadata(metadata),
        ];
        actions.extend(file_actions);
        actions
    }

    fn deletion_vector_remove(add: &Add, data_change: bool) -> Remove {
        Remove {
            path: add.path.clone(),
            data_change,
            deletion_vector: add.deletion_vector.clone(),
            ..Default::default()
        }
    }

    #[test]
    fn update_metrics_use_logical_touched_rows() {
        let operation = DeltaOperation::Update { predicate: None };
        for (physical_touched, updated, copied, expected_touched) in [
            (Some(3), Some(1), Some(1), Some(2)),
            (None, Some(2), Some(1), Some(3)),
        ] {
            let mut metrics = OperationMetrics {
                num_touched_rows: physical_touched,
                num_updated_rows: updated,
                num_copied_rows: copied,
                ..Default::default()
            };
            metrics.finalize_for(&operation);
            assert_eq!(metrics.num_touched_rows, expected_touched);
        }
    }

    fn assert_effective_commit_validation(
        case: &str,
        read_snapshot: Option<&Arc<DeltaSnapshot>>,
        actions: &[CommitAction],
        expected_error: Option<&str>,
    ) {
        let result =
            effective_protocol_and_metadata_for_commit(actions, read_snapshot.map(Arc::as_ref))
                .ok_or_else(|| {
                    DeltaError::generic(
                        "Cannot validate commit without effective protocol and metadata",
                    )
                })
                .and_then(|(protocol, metadata)| {
                    validate_pre_mutation(
                        read_snapshot,
                        actions,
                        protocol,
                        metadata,
                        &append_operation(),
                    )?;
                    validate_final_actions(
                        read_snapshot,
                        actions,
                        protocol,
                        metadata,
                        &append_operation(),
                    )
                });
        if let Some(expected) = expected_error {
            assert!(
                result.is_err(),
                "{case} expected an error containing {expected}"
            );
            let error = result.err().unwrap();
            assert!(
                error.to_string().contains(expected),
                "{case} expected error containing {expected}, got: {error}"
            );
        } else {
            assert!(result.is_ok(), "{case} unexpectedly failed: {result:?}");
        }
    }

    async fn read_commit_actions(log_store: &LogStoreRef, version: i64) -> Vec<Action> {
        let bytes = log_store.read_commit_entry(version).await.unwrap().unwrap();
        get_actions(version, &bytes).unwrap()
    }

    async fn read_version_checksum(log_store: &LogStoreRef, version: i64) -> VersionChecksum {
        let bytes = log_store
            .object_store(None)
            .get(&checksum_path(version))
            .await
            .unwrap()
            .bytes()
            .await
            .unwrap();
        serde_json::from_slice(&bytes).unwrap()
    }

    fn commit_info(actions: &[Action]) -> DeltaResult<&CommitInfo> {
        match actions.first() {
            Some(Action::CommitInfo(info)) => Ok(info),
            _ => Err(DeltaError::generic("expected commitInfo action at index 0")),
        }
    }

    fn commit_info_action(actions: &[CommitAction]) -> DeltaResult<&CommitInfo> {
        match actions.first() {
            Some(CommitAction::CommitInfo(info)) => Ok(info),
            _ => Err(DeltaError::generic("expected commitInfo action at index 0")),
        }
    }

    #[tokio::test]
    async fn commit_writes_commit_info_first_monotonic_ict_and_checksum() -> DeltaResult<()> {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let log_store = test_log_store(store);
        let protocol = protocol_for_create(
            false,
            false,
            true,
            false,
            false,
            false,
            false,
            &HashMap::new(),
        )?;
        let metadata = test_metadata([("delta.enableInCommitTimestamps", "true")]);

        let created = CommitBuilder::default()
            .with_actions(vec![
                CommitAction::Protocol(protocol.clone()),
                CommitAction::Metadata(metadata.clone()),
            ])
            .build(
                None,
                log_store.clone(),
                DeltaOperation::Create {
                    mode: SaveMode::ErrorIfExists,
                    location: "memory:///".to_string(),
                    protocol: Box::new(protocol),
                    metadata: Box::new(metadata),
                },
            )
            .await?;
        let first_actions = read_commit_actions(&log_store, 0).await;
        let first_commit_info = commit_info(&first_actions)?;
        let first_ict = first_commit_info.in_commit_timestamp.ok_or_else(|| {
            DeltaError::generic("ICT-enabled create commit should write inCommitTimestamp")
        })?;
        assert!(matches!(first_actions.first(), Some(Action::CommitInfo(_))));
        assert_eq!(
            read_version_checksum(&log_store, 0)
                .await
                .in_commit_timestamp_opt,
            Some(first_ict)
        );

        let appended = CommitBuilder::default()
            .with_actions(vec![])
            .build(
                created.snapshot.clone(),
                log_store.clone(),
                DeltaOperation::Write {
                    mode: SaveMode::Append,
                    partition_by: None,
                    predicate: None,
                    overwrite_scope: None,
                },
            )
            .await?;
        let appended_version = appended
            .snapshot
            .as_ref()
            .ok_or_else(|| DeltaError::generic("append commit should return a snapshot"))?
            .version();
        let second_actions = read_commit_actions(&log_store, appended_version).await;
        let second_commit_info = commit_info(&second_actions)?;
        let second_ict = second_commit_info.in_commit_timestamp.ok_or_else(|| {
            DeltaError::generic("ICT-enabled append commit should write inCommitTimestamp")
        })?;

        assert!(matches!(
            second_actions.first(),
            Some(Action::CommitInfo(_))
        ));
        assert!(second_ict > first_ict);
        assert_eq!(
            read_version_checksum(&log_store, appended_version)
                .await
                .in_commit_timestamp_opt,
            Some(second_ict)
        );
        Ok(())
    }

    #[tokio::test]
    async fn finalize_attempt_actions_backfills_enablement_metadata() -> DeltaResult<()> {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let log_store = test_log_store(store);
        let protocol = protocol_for_create(
            false,
            false,
            false,
            false,
            false,
            false,
            false,
            &HashMap::new(),
        )?;
        let metadata = test_metadata([]);
        let created = CommitBuilder::default()
            .with_actions(vec![
                CommitAction::Protocol(protocol.clone()),
                CommitAction::Metadata(metadata.clone()),
            ])
            .build(
                None,
                log_store.clone(),
                DeltaOperation::Create {
                    mode: SaveMode::ErrorIfExists,
                    location: "memory:///".to_string(),
                    protocol: Box::new(protocol),
                    metadata: Box::new(metadata),
                },
            )
            .await?;
        let previous_timestamp = created
            .snapshot
            .as_ref()
            .unwrap()
            .version_timestamp(0)
            .ok_or_else(|| {
                DeltaError::generic("non-ICT tables still track pre-enable commit timestamps")
            })?;

        let upgrade_protocol = protocol_for_create(
            false,
            false,
            true,
            false,
            false,
            false,
            false,
            &HashMap::new(),
        )?;
        let upgrade_metadata = test_metadata([("delta.enableInCommitTimestamps", "true")]);
        let upgrade_operation = DeltaOperation::Write {
            mode: SaveMode::Append,
            partition_by: None,
            predicate: None,
            overwrite_scope: None,
        };
        let base_actions = CommitData::new(
            vec![
                CommitAction::Protocol(upgrade_protocol),
                CommitAction::Metadata(upgrade_metadata),
            ],
            upgrade_operation.clone(),
            HashMap::new(),
            OperationMetrics::default(),
            vec![],
            None,
            false,
        )
        .actions;

        let finalized_actions = finalize_attempt_actions(
            &base_actions,
            &upgrade_operation,
            created.snapshot.as_ref(),
            created.snapshot.as_ref().map(|s| s.version()),
            1,
            Some(previous_timestamp),
            previous_timestamp.saturating_sub(10),
        )?;
        let commit_info = commit_info_action(&finalized_actions)?;
        let upgrade_timestamp = commit_info
            .in_commit_timestamp
            .ok_or_else(|| DeltaError::generic("upgrade commit should assign inCommitTimestamp"))?;
        assert_eq!(upgrade_timestamp, previous_timestamp + 1);

        let metadata = finalized_actions
            .iter()
            .find_map(|action| match action {
                CommitAction::Metadata(metadata) => Some(metadata),
                _ => None,
            })
            .ok_or_else(|| DeltaError::generic("upgrade commit should keep metadata action"))?;
        assert_eq!(
            metadata
                .configuration()
                .get("delta.inCommitTimestampEnablementVersion"),
            Some(&"1".to_string())
        );
        assert_eq!(
            metadata
                .configuration()
                .get("delta.inCommitTimestampEnablementTimestamp"),
            Some(&upgrade_timestamp.to_string())
        );
        Ok(())
    }

    #[tokio::test]
    async fn create_commit_validates_reader_features() -> DeltaResult<()> {
        let cases = [
            (
                "vacuum protocol check",
                TableFeature::VacuumProtocolCheck,
                None,
            ),
            (
                "unknown reader feature",
                TableFeature::Unknown("mystery".to_string()),
                Some(TableFeature::Unknown("mystery".to_string())),
            ),
        ];

        for (case, feature, expected_unsupported_feature) in cases {
            let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
            let log_store = test_log_store(store);
            let protocol = Protocol::new(3, 7, Some(vec![feature.clone()]), Some(vec![feature]));
            let metadata = test_metadata([]);
            let result = CommitBuilder::default()
                .with_actions(vec![
                    CommitAction::Protocol(protocol.clone()),
                    CommitAction::Metadata(metadata.clone()),
                ])
                .build(
                    None,
                    log_store,
                    DeltaOperation::Create {
                        mode: SaveMode::ErrorIfExists,
                        location: "memory:///".to_string(),
                        protocol: Box::new(protocol),
                        metadata: Box::new(metadata),
                    },
                )
                .await;

            if let Some(expected) = expected_unsupported_feature {
                assert!(
                    result.is_err(),
                    "{case} unexpectedly accepted unsupported feature {}",
                    expected.as_str()
                );
                let error = result.err().unwrap();
                let contains_expected_feature = matches!(
                    &error,
                    DeltaError::Transaction(TransactionError::UnsupportedTableFeatures(features))
                        if features.contains(&expected)
                );
                assert!(
                    contains_expected_feature,
                    "{case} expected unsupported feature {expected:?}, got: {error}"
                );
            } else {
                assert!(
                    result.is_ok(),
                    "{case} unexpectedly failed: {:?}",
                    result.as_ref().err()
                );
                let result = result.ok().unwrap();
                assert!(result.snapshot.is_some(), "{case} returned no snapshot");
            }
        }

        Ok(())
    }

    #[tokio::test]
    async fn commit_rejects_timestamp_ntz_schema_without_protocol_feature() -> DeltaResult<()> {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let log_store = test_log_store(store);
        let protocol = protocol_for_create(
            false,
            false,
            false,
            false,
            false,
            false,
            false,
            &HashMap::new(),
        )?;
        let metadata = test_metadata([]);
        let created = CommitBuilder::default()
            .with_actions(vec![
                CommitAction::Protocol(protocol.clone()),
                CommitAction::Metadata(metadata.clone()),
            ])
            .build(
                None,
                log_store.clone(),
                DeltaOperation::Create {
                    mode: SaveMode::ErrorIfExists,
                    location: "memory:///".to_string(),
                    protocol: Box::new(protocol),
                    metadata: Box::new(metadata),
                },
            )
            .await?;

        let updated_schema =
            StructType::try_new([StructField::not_null("ts", DataType::TIMESTAMP_NTZ)])?;
        let snap = created.snapshot.as_ref().unwrap();
        let updated_metadata = snap.metadata().clone().with_schema(&updated_schema)?;

        let result = CommitBuilder::default()
            .with_actions(vec![CommitAction::Metadata(updated_metadata)])
            .build(
                created.snapshot.clone(),
                log_store,
                DeltaOperation::Write {
                    mode: SaveMode::Append,
                    partition_by: None,
                    predicate: None,
                    overwrite_scope: None,
                },
            )
            .await;
        assert!(
            result.is_err(),
            "commit should reject timestamp_ntz without protocol support"
        );
        let err = match result {
            Err(err) => err,
            Ok(_) => return Ok(()),
        };

        assert!(matches!(
            err,
            DeltaError::Transaction(TransactionError::TableFeaturesRequired(
                TableFeature::TimestampWithoutTimezone
            ))
        ));
        Ok(())
    }

    #[tokio::test]
    async fn commit_rejects_domain_metadata_actions_without_protocol_feature() -> DeltaResult<()> {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let log_store = test_log_store(store);
        let protocol = protocol_for_create(
            false,
            false,
            false,
            false,
            false,
            false,
            false,
            &HashMap::new(),
        )?;
        let metadata = test_metadata([]);
        let created = CommitBuilder::default()
            .with_actions(vec![
                CommitAction::Protocol(protocol.clone()),
                CommitAction::Metadata(metadata.clone()),
            ])
            .build(
                None,
                log_store.clone(),
                DeltaOperation::Create {
                    mode: SaveMode::ErrorIfExists,
                    location: "memory:///".to_string(),
                    protocol: Box::new(protocol),
                    metadata: Box::new(metadata),
                },
            )
            .await?;

        let result = CommitBuilder::default()
            .with_actions(vec![CommitAction::DomainMetadata(DomainMetadata {
                domain: "delta.rowTracking".to_string(),
                configuration: r#"{"rowIdHighWaterMark":1}"#.to_string(),
                removed: false,
            })])
            .build(
                created.snapshot.clone(),
                log_store,
                DeltaOperation::Write {
                    mode: SaveMode::Append,
                    partition_by: None,
                    predicate: None,
                    overwrite_scope: None,
                },
            )
            .await;
        assert!(
            result.is_err(),
            "commit should reject domain metadata without protocol support"
        );
        let err = match result {
            Err(err) => err,
            Ok(_) => return Ok(()),
        };

        assert!(matches!(
            err,
            DeltaError::Transaction(TransactionError::TableFeaturesRequired(
                TableFeature::DomainMetadata
            ))
        ));
        Ok(())
    }

    #[test]
    fn validate_effective_commit_target_validates_deletion_vector_stats() {
        let cases = [
            ("missing stats", None, 1, Some("requires stats.numRecords")),
            (
                "malformed stats",
                Some("{"),
                1,
                Some("invalid stats.numRecords"),
            ),
            (
                "missing numRecords",
                Some(r#"{"tightBounds":true}"#),
                1,
                Some("requires stats.numRecords"),
            ),
            (
                "null numRecords",
                Some(r#"{"numRecords":null}"#),
                1,
                Some("requires stats.numRecords"),
            ),
            (
                "negative numRecords",
                Some(r#"{"numRecords":-1}"#),
                1,
                Some("negative stats.numRecords"),
            ),
            (
                "negative deletion vector cardinality",
                Some(r#"{"numRecords":1}"#),
                -1,
                Some("negative deletion vector cardinality"),
            ),
            (
                "deletion vector cardinality exceeds numRecords",
                Some(r#"{"numRecords":4}"#),
                5,
                Some("greater than stats.numRecords"),
            ),
            ("zero records", Some(r#"{"numRecords":0}"#), 0, None),
            ("equal cardinality", Some(r#"{"numRecords":5}"#), 5, None),
            (
                "cardinality below numRecords",
                Some(r#"{"numRecords":6}"#),
                5,
                None,
            ),
        ];

        for (case, stats, cardinality, expected_error) in cases {
            let actions = deletion_vector_commit_actions(
                test_metadata([("delta.enableDeletionVectors", "true")]),
                [CommitAction::Add(deletion_vector_add(stats, cardinality))],
            );
            assert_effective_commit_validation(case, None, &actions, expected_error);
        }
    }

    #[tokio::test]
    async fn validate_effective_commit_target_validates_deletion_vector_lifecycle()
    -> DeltaResult<()> {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let log_store = test_log_store(store);
        let protocol = Protocol::new(
            3,
            7,
            Some(vec![TableFeature::DeletionVectors]),
            Some(vec![TableFeature::DeletionVectors]),
        );
        let enabled_metadata = test_metadata([("delta.enableDeletionVectors", "true")]);
        let existing_add = deletion_vector_add(Some(r#"{"numRecords":1}"#), 1);
        let created = CommitBuilder::default()
            .with_actions(vec![
                CommitAction::Protocol(protocol.clone()),
                CommitAction::Metadata(enabled_metadata.clone()),
                CommitAction::Add(existing_add.clone()),
            ])
            .build(
                None,
                log_store.clone(),
                DeltaOperation::Create {
                    mode: SaveMode::ErrorIfExists,
                    location: "memory:///".to_string(),
                    protocol: Box::new(protocol),
                    metadata: Box::new(enabled_metadata),
                },
            )
            .await?;
        let disabled_metadata = test_metadata([("delta.enableDeletionVectors", "false")]);
        let _disabled = CommitBuilder::default()
            .with_actions(vec![CommitAction::Metadata(disabled_metadata)])
            .build(
                created.snapshot,
                log_store.clone(),
                DeltaOperation::SetTableProperties {
                    properties: HashMap::from([(
                        "delta.enableDeletionVectors".to_string(),
                        "false".to_string(),
                    )]),
                },
            )
            .await?;
        let existing_snapshot = Arc::new(
            DeltaSnapshot::try_new(log_store.as_ref(), Default::default(), Some(1), None).await?,
        );

        let cases = vec![
            (
                "new deletion vector with missing enablement property",
                None,
                deletion_vector_commit_actions(
                    test_metadata([]),
                    [CommitAction::Add(existing_add.clone())],
                ),
                Some("delta.enableDeletionVectors is not true"),
            ),
            (
                "fabricated in-place update",
                None,
                deletion_vector_commit_actions(
                    test_metadata([("delta.enableDeletionVectors", "false")]),
                    [
                        CommitAction::Remove(deletion_vector_remove(&existing_add, false)),
                        CommitAction::Add(existing_add.clone()),
                    ],
                ),
                Some("delta.enableDeletionVectors is not true"),
            ),
            (
                "remove only while disabled",
                None,
                deletion_vector_commit_actions(
                    test_metadata([("delta.enableDeletionVectors", "false")]),
                    [CommitAction::Remove(deletion_vector_remove(
                        &existing_add,
                        true,
                    ))],
                ),
                None,
            ),
            (
                "existing deletion vector metadata update",
                Some(&existing_snapshot),
                vec![
                    CommitAction::Remove(deletion_vector_remove(&existing_add, false)),
                    CommitAction::Add(existing_add),
                ],
                None,
            ),
        ];

        for (case, read_snapshot, actions, expected_error) in cases {
            assert_effective_commit_validation(case, read_snapshot, &actions, expected_error);
        }

        Ok(())
    }

    fn row_tracking_add(path: &str, num_records: i64) -> Add {
        Add {
            stats: Some(format!(r#"{{"numRecords":{num_records}}}"#)),
            ..commit_test_add(path)
        }
    }

    fn row_tracking_adds(actions: &[Action]) -> Vec<(&str, Option<i64>, Option<i64>)> {
        actions
            .iter()
            .filter_map(|action| match action {
                Action::Add(add) => Some((
                    add.path.as_str(),
                    add.base_row_id,
                    add.default_row_commit_version,
                )),
                _ => None,
            })
            .collect()
    }

    fn row_tracking_high_water_mark(actions: &[Action]) -> Option<String> {
        actions.iter().find_map(|action| match action {
            Action::DomainMetadata(domain) if domain.domain == "delta.rowTracking" => {
                assert!(!domain.removed);
                Some(domain.configuration.clone())
            }
            _ => None,
        })
    }

    async fn create_row_tracking_table(
        log_store: &LogStoreRef,
        configuration: &[(&str, &str)],
        adds: Vec<Add>,
    ) -> DeltaResult<FinalizedCommit> {
        let mut config = configuration
            .iter()
            .map(|(key, value)| (key.to_string(), value.to_string()))
            .collect::<HashMap<_, _>>();
        let metadata = crate::schema::metadata_for_create_with_struct_type(
            StructType::try_new([StructField::not_null("id", DataType::LONG)])?,
            vec![],
            0,
            config.clone(),
        )?;
        let protocol = crate::schema::protocol_for_metadata(&metadata)?;
        update_materialized_row_tracking_column_names(&protocol, None, &mut config);
        let metadata = metadata.with_configuration(config);
        let mut actions = vec![
            CommitAction::Protocol(protocol.clone()),
            CommitAction::Metadata(metadata.clone()),
        ];
        actions.extend(adds.into_iter().map(CommitAction::Add));
        CommitBuilder::default()
            .with_actions(actions)
            .build(
                None,
                log_store.clone(),
                DeltaOperation::Create {
                    mode: SaveMode::ErrorIfExists,
                    location: "memory:///".to_string(),
                    protocol: Box::new(protocol),
                    metadata: Box::new(metadata),
                },
            )
            .await
    }

    fn append_operation() -> DeltaOperation {
        DeltaOperation::Write {
            mode: SaveMode::Append,
            partition_by: None,
            predicate: None,
            overwrite_scope: None,
        }
    }

    #[tokio::test]
    async fn row_tracking_update_rebases_file_defaults_after_a_concurrent_append() -> DeltaResult<()>
    {
        let store = test_log_store(Arc::new(InMemory::new()));
        let initial = create_row_tracking_table(
            &store,
            &[
                ("delta.enableRowTracking", "true"),
                ("delta.isolationLevel", "WriteSerializable"),
            ],
            vec![row_tracking_add("original", 3)],
        )
        .await?
        .snapshot
        .unwrap();
        let update = CommitBuilder::default()
            .with_actions(vec![
                CommitAction::Remove(initial.adds()[0].clone().into_remove(0)),
                CommitAction::Add(row_tracking_add("rewritten", 3)),
            ])
            .build(
                Some(initial.clone()),
                store.clone(),
                DeltaOperation::Update {
                    predicate: Some("id = 1".into()),
                },
            )
            .into_prepared_commit_future()
            .await?;
        CommitBuilder::default()
            .with_actions(vec![CommitAction::Add(row_tracking_add("appended", 2))])
            .build(Some(initial), store.clone(), append_operation())
            .await?;

        let committed = update.await?.await?;
        assert_eq!(committed.snapshot.unwrap().version(), 2);
        let actions = read_commit_actions(&store, 2).await;
        assert_eq!(
            row_tracking_adds(&actions),
            vec![("rewritten", Some(5), Some(2))]
        );
        assert_eq!(
            row_tracking_high_water_mark(&actions).as_deref(),
            Some(r#"{"rowIdHighWaterMark":7}"#)
        );
        assert_eq!(
            commit_info(&actions)?.tags.as_ref().unwrap()["delta.rowTracking.preserved"],
            "true"
        );
        Ok(())
    }

    #[tokio::test]
    async fn row_tracking_requires_the_number_of_records() -> DeltaResult<()> {
        let log_store = test_log_store(Arc::new(InMemory::new()));
        let add = Add {
            stats: None,
            ..row_tracking_add("a", 1)
        };
        let result = create_row_tracking_table(
            &log_store,
            &[("delta.enableRowTracking", "true")],
            vec![add],
        )
        .await;
        let Err(error) = result else {
            return Err(DeltaError::generic("expected an error"));
        };
        assert!(error.to_string().contains("stats.numRecords"), "{error}");
        Ok(())
    }

    #[tokio::test]
    async fn row_tracking_is_enabled_by_an_overwrite_of_the_whole_table() -> DeltaResult<()> {
        // An overwrite that replaces the table definition removes every file of the table,
        // so no file is left without row IDs.
        let log_store = test_log_store(Arc::new(InMemory::new()));
        let created =
            create_row_tracking_table(&log_store, &[], vec![row_tracking_add("a", 3)]).await?;
        let metadata_only_snapshot = created.snapshot.as_ref().unwrap();
        let snapshot = Arc::new(
            DeltaSnapshot::try_new(log_store.as_ref(), Default::default(), None, None).await?,
        );
        let metadata = test_metadata(vec![
            ("delta.enableRowTracking", "true"),
            (
                "delta.rowTracking.materializedRowIdColumnName",
                "_row-id-col-x",
            ),
            (
                "delta.rowTracking.materializedRowCommitVersionColumnName",
                "_row-commit-version-col-x",
            ),
        ]);
        let protocol = snapshot
            .protocol()
            .merge_upgrade_requirements(&crate::schema::protocol_for_metadata(&metadata)?);
        let overwrite = DeltaOperation::Write {
            mode: SaveMode::Overwrite,
            partition_by: None,
            predicate: None,
            overwrite_scope: Some(WriteOverwriteScope::FullTable),
        };
        // A metadata-only snapshot (require_files = false) cannot prove active untracked files
        // were removed and must be rejected.
        let missing_files_err = CommitBuilder::default()
            .with_actions(vec![
                CommitAction::Protocol(protocol.clone()),
                CommitAction::Metadata(metadata.clone()),
                CommitAction::Remove(row_tracking_add("a", 3).into_remove(0)),
                CommitAction::Add(row_tracking_add("b", 2)),
            ])
            .build(
                Some(metadata_only_snapshot.clone()),
                log_store.clone(),
                overwrite.clone(),
            )
            .await
            .err()
            .ok_or_else(|| DeltaError::generic("expected require_files rejection"))?;
        assert!(
            missing_files_err
                .to_string()
                .contains("requires loaded active files"),
            "{missing_files_err}"
        );
        // Omitting the Remove for an active untracked file must also be rejected even for an
        // unconditional overwrite operation.
        let unremoved_err = CommitBuilder::default()
            .with_actions(vec![
                CommitAction::Protocol(protocol.clone()),
                CommitAction::Metadata(metadata.clone()),
                CommitAction::Add(row_tracking_add("b", 2)),
            ])
            .build(Some(snapshot.clone()), log_store.clone(), overwrite.clone())
            .await
            .err()
            .ok_or_else(|| DeltaError::generic("expected remaining untracked file rejection"))?;
        assert!(
            unremoved_err
                .to_string()
                .contains("active files without row tracking remain"),
            "{unremoved_err}"
        );

        CommitBuilder::default()
            .with_actions(vec![
                CommitAction::Protocol(protocol),
                CommitAction::Metadata(metadata),
                CommitAction::Remove(row_tracking_add("a", 3).into_remove(0)),
                CommitAction::Add(row_tracking_add("b", 2)),
            ])
            .build(Some(snapshot), log_store.clone(), overwrite)
            .await?;
        let actions = read_commit_actions(&log_store, 1).await;
        assert_eq!(row_tracking_adds(&actions), vec![("b", Some(0), Some(1))]);
        assert_eq!(
            row_tracking_high_water_mark(&actions).as_deref(),
            Some(r#"{"rowIdHighWaterMark":1}"#)
        );
        Ok(())
    }

    #[tokio::test]
    async fn row_tracking_replace_with_data_assigns_row_ids_in_same_commit() -> DeltaResult<()> {
        // A single-commit `Create { Overwrite }` enabling row tracking with data removes the old
        // untracked files without baseRowId and assigns new row IDs starting from 0.
        let log_store = test_log_store(Arc::new(InMemory::new()));
        create_row_tracking_table(
            &log_store,
            &[("delta.isolationLevel", "WriteSerializable")],
            vec![row_tracking_add("a", 3)],
        )
        .await?;
        let snapshot = Arc::new(
            DeltaSnapshot::try_new(log_store.as_ref(), Default::default(), None, None).await?,
        );
        let metadata = test_metadata(vec![
            ("delta.enableRowTracking", "true"),
            (
                "delta.rowTracking.materializedRowIdColumnName",
                "_row-id-col-x",
            ),
            (
                "delta.rowTracking.materializedRowCommitVersionColumnName",
                "_row-commit-version-col-x",
            ),
        ]);
        let protocol = snapshot
            .protocol()
            .merge_upgrade_requirements(&crate::schema::protocol_for_metadata(&metadata)?);
        CommitBuilder::default()
            .with_actions(vec![
                CommitAction::Protocol(protocol.clone()),
                CommitAction::Metadata(metadata.clone()),
                CommitAction::Remove(row_tracking_add("a", 3).into_remove(0)),
                CommitAction::Add(row_tracking_add("b", 2)),
            ])
            .build(
                Some(snapshot),
                log_store.clone(),
                DeltaOperation::Create {
                    mode: SaveMode::Overwrite,
                    location: "memory:///".to_string(),
                    protocol: Box::new(protocol),
                    metadata: Box::new(metadata),
                },
            )
            .await?;
        let actions = read_commit_actions(&log_store, 1).await;
        assert_eq!(row_tracking_adds(&actions), vec![("b", Some(0), Some(1))]);
        let removes: Vec<_> = actions
            .iter()
            .filter_map(|action| match action {
                Action::Remove(remove) => Some((remove.path.as_str(), remove.base_row_id)),
                _ => None,
            })
            .collect();
        assert_eq!(removes, vec![("a", None)]);
        assert_eq!(
            row_tracking_high_water_mark(&actions).as_deref(),
            Some(r#"{"rowIdHighWaterMark":1}"#)
        );
        Ok(())
    }

    #[tokio::test]
    async fn row_tracking_enabled_by_an_overwrite_conflicts_with_concurrently_added_files()
    -> DeltaResult<()> {
        // The overwrite removes the files that it read, so a file that a concurrent commit
        // appended would stay in a table with row tracking enabled, without row IDs.
        let log_store = test_log_store(Arc::new(InMemory::new()));
        create_row_tracking_table(
            &log_store,
            &[("delta.isolationLevel", "WriteSerializable")],
            vec![row_tracking_add("a", 3)],
        )
        .await?;
        let read_snapshot = Some(Arc::new(
            DeltaSnapshot::try_new(log_store.as_ref(), Default::default(), None, None).await?,
        ));
        CommitBuilder::default()
            .with_actions(vec![CommitAction::Add(row_tracking_add("b", 1))])
            .build(read_snapshot.clone(), log_store.clone(), append_operation())
            .await?;

        let metadata = test_metadata(vec![
            ("delta.enableRowTracking", "true"),
            (
                "delta.rowTracking.materializedRowIdColumnName",
                "_row-id-col-x",
            ),
            (
                "delta.rowTracking.materializedRowCommitVersionColumnName",
                "_row-commit-version-col-x",
            ),
        ]);
        let snapshot = read_snapshot.as_ref().unwrap();
        let protocol = snapshot
            .protocol()
            .merge_upgrade_requirements(&crate::schema::protocol_for_metadata(&metadata)?);
        let overwrite = DeltaOperation::Write {
            mode: SaveMode::Overwrite,
            partition_by: None,
            predicate: None,
            overwrite_scope: Some(WriteOverwriteScope::FullTable),
        };
        let overwrite_actions = |metadata: Option<Metadata>| {
            metadata
                .into_iter()
                .flat_map(|metadata| {
                    [
                        CommitAction::Protocol(protocol.clone()),
                        CommitAction::Metadata(metadata),
                    ]
                })
                .chain([
                    CommitAction::Remove(row_tracking_add("a", 3).into_remove(0)),
                    CommitAction::Add(row_tracking_add("c", 2)),
                ])
                .collect::<Vec<_>>()
        };
        let is_concurrent_append = |result: &DeltaResult<()>| {
            matches!(
                result,
                Err(DeltaError::Transaction(TransactionError::CommitConflict(
                    CommitConflictError::ConcurrentAppend
                )))
            )
        };

        // The catalog rebase checks the commits that the catalog ratified after the read
        // snapshot.
        let overwrite_with_metadata = overwrite_actions(Some(metadata.clone()));
        let result = check_catalog_managed_commit_conflicts(
            &log_store,
            snapshot,
            snapshot.version(),
            None,
            1,
            &overwrite_with_metadata,
            &overwrite,
            &CommitReadScope::infer(&overwrite_with_metadata, &overwrite, false),
        )
        .await;
        assert!(is_concurrent_append(&result), "{result:?}");

        // An overwrite that does not enable row tracking keeps its isolation.
        let overwrite_without_metadata = overwrite_actions(None);
        check_catalog_managed_commit_conflicts(
            &log_store,
            snapshot,
            snapshot.version(),
            None,
            1,
            &overwrite_without_metadata,
            &overwrite,
            &CommitReadScope::infer(&overwrite_without_metadata, &overwrite, false),
        )
        .await?;

        // A commit to the file system that enables row tracking conflicts with the
        // concurrently added file, so it cannot keep the file without row IDs.
        let result = CommitBuilder::default()
            .with_actions(overwrite_actions(Some(metadata)))
            .build(read_snapshot, log_store.clone(), overwrite)
            .await
            .map(|_| ());
        assert!(is_concurrent_append(&result), "{result:?}");
        Ok(())
    }

    #[tokio::test]
    async fn duplicate_domain_metadata_actions_in_one_commit_are_rejected() -> DeltaResult<()> {
        let log_store = test_log_store(Arc::new(InMemory::new()));
        let protocol = Protocol::new(1, 7, None, Some(vec![TableFeature::DomainMetadata]));
        let metadata = test_metadata([]);
        let created = CommitBuilder::default()
            .with_actions(vec![
                CommitAction::Protocol(protocol.clone()),
                CommitAction::Metadata(metadata.clone()),
            ])
            .build(
                None,
                log_store.clone(),
                DeltaOperation::Create {
                    mode: SaveMode::ErrorIfExists,
                    location: log_store.root_uri(),
                    protocol: Box::new(protocol),
                    metadata: Box::new(metadata),
                },
            )
            .await?;
        let snapshot = created.snapshot.as_ref().unwrap();
        let duplicate = CommitAction::DomainMetadata(crate::spec::DomainMetadata {
            domain: "custom.domain".to_string(),
            configuration: r#"{"k":"v"}"#.to_string(),
            removed: false,
        });
        let Err(error) = CommitBuilder::default()
            .with_actions(vec![duplicate.clone(), duplicate])
            .build(
                Some(snapshot.clone()),
                log_store.clone(),
                append_operation(),
            )
            .await
        else {
            return Err(DeltaError::generic(
                "expected duplicate domainMetadata error",
            ));
        };
        assert!(
            error.to_string().contains("duplicate domainMetadata"),
            "{error:?}"
        );
        Ok(())
    }

    #[tokio::test]
    async fn suspended_to_enabled_replace_table_rejects_concurrent_append() -> DeltaResult<()> {
        let log_store = test_log_store(Arc::new(InMemory::new()));
        let rt_protocol = Protocol::new(
            1,
            7,
            None,
            Some(vec![
                TableFeature::RowTracking,
                TableFeature::DomainMetadata,
            ]),
        );
        let suspended_metadata = Metadata::try_new(
            None,
            None,
            StructType::try_new([StructField::nullable("id", DataType::LONG)])?,
            vec![],
            0,
            HashMap::from([("delta.rowTrackingSuspended".to_string(), "true".to_string())]),
        )?;
        CommitBuilder::default()
            .with_actions(vec![
                CommitAction::Protocol(rt_protocol.clone()),
                CommitAction::Metadata(suspended_metadata.clone()),
            ])
            .build(
                None,
                log_store.clone(),
                DeltaOperation::Create {
                    mode: SaveMode::ErrorIfExists,
                    location: log_store.root_uri(),
                    protocol: Box::new(rt_protocol.clone()),
                    metadata: Box::new(suspended_metadata.clone()),
                },
            )
            .await?;
        let v0_snapshot = Arc::new(
            DeltaSnapshot::try_new(log_store.as_ref(), Default::default(), None, None).await?,
        );

        // Concurrent append at v1 while row tracking is suspended writes a file without baseRowId.
        let v1_bytes = actions_to_log_bytes(&[CommitAction::Add(row_tracking_add(
            "suspended_concurrent.parquet",
            3,
        ))])?;
        log_store
            .write_commit_entry(1, CommitOrBytes::LogBytes(v1_bytes), Uuid::new_v4())
            .await?;

        // REPLACE TABLE from v0 enabling row tracking emits only Metadata (no Protocol because
        // rowTracking is already in v0's protocol) and must fail with ConcurrentAppend on
        // catalog-managed conflict checking and must not retry past the concurrent append.
        let mut enabled_config =
            HashMap::from([("delta.enableRowTracking".to_string(), "true".to_string())]);
        update_materialized_row_tracking_column_names(&rt_protocol, None, &mut enabled_config);
        let enabled_metadata = suspended_metadata.with_configuration(enabled_config);
        let replace_actions = vec![CommitAction::Metadata(enabled_metadata.clone())];
        let replace_op = DeltaOperation::Create {
            mode: SaveMode::Overwrite,
            location: "memory:///".to_string(),
            protocol: Box::new(rt_protocol),
            metadata: Box::new(enabled_metadata),
        };
        let err = check_catalog_managed_commit_conflicts(
            &log_store,
            &v0_snapshot,
            v0_snapshot.version(),
            None,
            1,
            &replace_actions,
            &replace_op,
            &CommitReadScope::infer(&replace_actions, &replace_op, false),
        )
        .await
        .err()
        .ok_or_else(|| DeltaError::generic("expected ConcurrentAppend error"))?;
        assert!(
            matches!(
                err,
                DeltaError::Transaction(TransactionError::CommitConflict(
                    CommitConflictError::ConcurrentAppend
                ))
            ),
            "{err:?}"
        );

        // On filesystem commits, REPLACE TABLE enabling row tracking conflicts with v1's
        // concurrent append, so it cannot keep the concurrently added file without row IDs.
        let fs_err = CommitBuilder::default()
            .with_actions(replace_actions)
            .build(Some(v0_snapshot), log_store, replace_op)
            .await
            .err()
            .ok_or_else(|| DeltaError::generic("expected ConcurrentAppend error"))?;
        assert!(
            matches!(
                fs_err,
                DeltaError::Transaction(TransactionError::CommitConflict(
                    CommitConflictError::ConcurrentAppend
                ))
            ),
            "{fs_err:?}"
        );
        Ok(())
    }

    #[tokio::test]
    async fn incremental_checksum_omits_domain_metadata_when_prev_crc_omits_it_and_no_snapshot_available()
    -> DeltaResult<()> {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let log_store = test_log_store(store.clone());
        let protocol = Protocol::new(
            1,
            7,
            None,
            Some(vec![
                TableFeature::RowTracking,
                TableFeature::Clustering,
                TableFeature::DomainMetadata,
            ]),
        );
        let metadata = test_metadata([("delta.enableRowTracking", "true")]);

        // Write v0.crc omitting optional `domainMetadata`.
        let v0_crc = VersionChecksum {
            txn_id: None,
            table_size_bytes: 0,
            num_files: 0,
            num_deleted_records_opt: None,
            num_deletion_vectors_opt: None,
            num_metadata: 1,
            num_protocol: 1,
            in_commit_timestamp_opt: None,
            set_transactions: None,
            domain_metadata: None,
            metadata: metadata.clone(),
            protocol: protocol.clone(),
            file_size_histogram: None,
            deleted_record_counts_histogram_opt: None,
            all_files: None,
        };
        store
            .put(&checksum_path(0), serde_json::to_vec(&v0_crc)?.into())
            .await?;

        let post_commit = PostCommit {
            all_files_in_crc: None,
            version: 1,
            data: CommitData {
                actions: vec![
                    CommitAction::Protocol(protocol),
                    CommitAction::Metadata(metadata),
                    CommitAction::DomainMetadata(DomainMetadata {
                        domain: "delta.rowTracking".to_string(),
                        configuration: r#"{"rowIdHighWaterMark":4}"#.to_string(),
                        removed: false,
                    }),
                ],
                operation: append_operation(),
            },
            create_checkpoint: false,
            cleanup_expired_logs: Some(false),
            log_store,
            table_data: None,
            custom_execute_handler: None,
            metrics: CommitMetrics { num_retries: 0 },
        };

        let checksum = post_commit
            .build_incremental_checksum(None)
            .await
            .ok_or_else(|| DeltaError::generic("expected incremental checksum"))?;
        assert_eq!(
            checksum.domain_metadata, None,
            "must omit domainMetadata rather than synthesizing a partial list when baseline is unknown"
        );
        Ok(())
    }

    #[derive(Debug)]
    struct CountingStore {
        inner: Arc<dyn ObjectStore>,
        gets: Arc<std::sync::Mutex<Vec<String>>>,
    }

    impl CountingStore {
        fn new(inner: Arc<dyn ObjectStore>) -> Self {
            Self {
                inner,
                gets: Arc::new(std::sync::Mutex::new(Vec::new())),
            }
        }

        fn clear_gets(&self) {
            self.gets.lock().unwrap().clear();
        }

        fn get_count(&self, suffix: &str) -> usize {
            self.gets
                .lock()
                .unwrap()
                .iter()
                .filter(|path| path.ends_with(suffix))
                .count()
        }
    }

    impl std::fmt::Display for CountingStore {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            write!(f, "CountingStore({})", self.inner)
        }
    }

    #[async_trait]
    impl ObjectStore for CountingStore {
        async fn put_opts(
            &self,
            location: &object_store::path::Path,
            payload: object_store::PutPayload,
            opts: PutOptions,
        ) -> object_store::Result<object_store::PutResult> {
            self.inner.put_opts(location, payload, opts).await
        }

        async fn put_multipart_opts(
            &self,
            location: &object_store::path::Path,
            opts: object_store::PutMultipartOptions,
        ) -> object_store::Result<Box<dyn object_store::MultipartUpload>> {
            self.inner.put_multipart_opts(location, opts).await
        }

        async fn get_opts(
            &self,
            location: &object_store::path::Path,
            options: object_store::GetOptions,
        ) -> object_store::Result<object_store::GetResult> {
            self.gets.lock().unwrap().push(location.to_string());
            self.inner.get_opts(location, options).await
        }

        fn delete_stream(
            &self,
            locations: futures::stream::BoxStream<
                'static,
                object_store::Result<object_store::path::Path>,
            >,
        ) -> futures::stream::BoxStream<'static, object_store::Result<object_store::path::Path>>
        {
            self.inner.delete_stream(locations)
        }

        fn list(
            &self,
            prefix: Option<&object_store::path::Path>,
        ) -> futures::stream::BoxStream<'static, object_store::Result<object_store::ObjectMeta>>
        {
            self.inner.list(prefix)
        }

        async fn list_with_delimiter(
            &self,
            prefix: Option<&object_store::path::Path>,
        ) -> object_store::Result<object_store::ListResult> {
            self.inner.list_with_delimiter(prefix).await
        }

        async fn copy_opts(
            &self,
            from: &object_store::path::Path,
            to: &object_store::path::Path,
            options: object_store::CopyOptions,
        ) -> object_store::Result<()> {
            self.inner.copy_opts(from, to, options).await
        }
    }

    #[tokio::test]
    async fn incremental_checksum_maintains_histograms_and_dv_metrics_without_full_replay()
    -> DeltaResult<()> {
        let inner: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let counting = Arc::new(CountingStore::new(inner));
        let store: Arc<dyn ObjectStore> = counting.clone();
        let log_store = test_log_store(store.clone());

        let protocol = Protocol::new(
            3,
            7,
            Some(vec![TableFeature::DeletionVectors]),
            Some(vec![TableFeature::DeletionVectors]),
        );
        let enabled_metadata = test_metadata([("delta.enableDeletionVectors", "true")]);

        // v0: CREATE TABLE with DVs enabled (0 files)
        let v0 = CommitBuilder::default()
            .with_actions(vec![
                CommitAction::Protocol(protocol.clone()),
                CommitAction::Metadata(enabled_metadata.clone()),
            ])
            .build(
                None,
                log_store.clone(),
                DeltaOperation::Create {
                    mode: SaveMode::ErrorIfExists,
                    location: "memory:///".to_string(),
                    protocol: Box::new(protocol.clone()),
                    metadata: Box::new(enabled_metadata.clone()),
                },
            )
            .await?;
        let crc0 = read_version_checksum(&log_store, 0).await;
        assert_eq!(crc0.num_files, 0);
        assert_eq!(crc0.table_size_bytes, 0);
        assert_eq!(crc0.num_deleted_records_opt, Some(0));
        assert_eq!(crc0.num_deletion_vectors_opt, Some(0));
        assert_eq!(
            crc0.deleted_record_counts_histogram_opt,
            Some(DeletedRecordCountsHistogram::empty())
        );
        assert_eq!(
            crc0.file_size_histogram,
            Some(FileSizeHistogram::empty_default())
        );

        // v1: INSERT two files in distinct size bins (1_000 bytes -> bin 0, 10_000 bytes -> bin 1)
        let f1 = Add {
            path: "f1.parquet".to_string(),
            size: 1_000,
            stats: Some(r#"{"numRecords":100}"#.to_string()),
            ..commit_test_add("f1.parquet")
        };
        let f2 = Add {
            path: "f2.parquet".to_string(),
            size: 10_000,
            stats: Some(r#"{"numRecords":50}"#.to_string()),
            ..commit_test_add("f2.parquet")
        };
        counting.clear_gets();
        let v1 = CommitBuilder::default()
            .with_actions(vec![
                CommitAction::Add(f1.clone()),
                CommitAction::Add(f2.clone()),
            ])
            .build(v0.snapshot, log_store.clone(), append_operation())
            .await?;
        assert_eq!(
            counting.get_count("00000000000000000000.json"),
            0,
            "v1 incremental CRC must not replay v0.json"
        );
        let crc1 = read_version_checksum(&log_store, 1).await;
        assert_eq!(crc1.num_files, 2);
        assert_eq!(crc1.table_size_bytes, 11_000);
        assert_eq!(crc1.num_deleted_records_opt, Some(0));
        assert_eq!(crc1.num_deletion_vectors_opt, Some(0));
        assert_eq!(
            crc1.deleted_record_counts_histogram_opt
                .as_ref()
                .map(|h| h.deleted_record_counts.clone()),
            Some(vec![2, 0, 0, 0, 0, 0, 0, 0, 0, 0])
        );
        let hist1 = crc1.file_size_histogram.as_ref().unwrap();
        assert_eq!(hist1.file_counts[0], 1);
        assert_eq!(hist1.total_bytes[0], 1_000);
        assert_eq!(hist1.file_counts[1], 1);
        assert_eq!(hist1.total_bytes[1], 10_000);

        // v2: DELETE with DV on f1 (cardinality = 12 -> bin 2 [10, 99])
        let f1_dv = Add {
            deletion_vector: Some(crate::spec::DeletionVectorDescriptor {
                storage_type: crate::spec::StorageType::Inline,
                path_or_inline_dv: "dv1".to_string(),
                offset: None,
                size_in_bytes: 10,
                cardinality: 12,
            }),
            ..f1.clone()
        };
        counting.clear_gets();
        let v2 = CommitBuilder::default()
            .with_actions(vec![
                CommitAction::Remove(f1.clone().into_remove(10)),
                CommitAction::Add(f1_dv.clone()),
            ])
            .build(
                v1.snapshot,
                log_store.clone(),
                DeltaOperation::Delete { predicate: None },
            )
            .await?;
        assert_eq!(counting.get_count("00000000000000000000.json"), 0);
        assert_eq!(counting.get_count("00000000000000000001.json"), 0);
        let crc2 = read_version_checksum(&log_store, 2).await;
        assert_eq!(crc2.num_files, 2);
        assert_eq!(crc2.table_size_bytes, 11_000);
        assert_eq!(crc2.num_deleted_records_opt, Some(12));
        assert_eq!(crc2.num_deletion_vectors_opt, Some(1));
        assert_eq!(
            crc2.deleted_record_counts_histogram_opt
                .as_ref()
                .map(|h| h.deleted_record_counts.clone()),
            Some(vec![1, 0, 1, 0, 0, 0, 0, 0, 0, 0])
        );

        // v3: REORG PURGE rewrites f1_dv into a 900-byte file without DV
        let f1_purged = Add {
            path: "f1_purged.parquet".to_string(),
            size: 900,
            stats: Some(r#"{"numRecords":88}"#.to_string()),
            ..commit_test_add("f1_purged.parquet")
        };
        counting.clear_gets();
        let v3 = CommitBuilder::default()
            .with_actions(vec![
                CommitAction::Remove(f1_dv.into_remove(20)),
                CommitAction::Add(f1_purged),
            ])
            .build(
                v2.snapshot,
                log_store.clone(),
                DeltaOperation::Reorg { predicate: None },
            )
            .await?;
        assert_eq!(counting.get_count("00000000000000000000.json"), 0);
        let crc3 = read_version_checksum(&log_store, 3).await;
        assert_eq!(crc3.num_files, 2);
        assert_eq!(crc3.table_size_bytes, 10_900);
        assert_eq!(crc3.num_deleted_records_opt, Some(0));
        assert_eq!(crc3.num_deletion_vectors_opt, Some(0));
        assert_eq!(
            crc3.deleted_record_counts_histogram_opt
                .as_ref()
                .map(|h| h.deleted_record_counts.clone()),
            Some(vec![2, 0, 0, 0, 0, 0, 0, 0, 0, 0])
        );
        let hist3 = crc3.file_size_histogram.as_ref().unwrap();
        assert_eq!(hist3.file_counts[0], 1);
        assert_eq!(hist3.total_bytes[0], 900);
        assert_eq!(hist3.file_counts[1], 1);
        assert_eq!(hist3.total_bytes[1], 10_000);

        // v4: DeletionVectorTombstones emits auxiliary Remove without size — must stay incremental
        counting.clear_gets();
        let v4 = CommitBuilder::default()
            .with_actions(vec![CommitAction::Remove(Remove {
                path: "deletion_vector_abc.bin".to_string(),
                data_change: false,
                deletion_timestamp: Some(30),
                ..Default::default()
            })])
            .build(
                v3.snapshot,
                log_store.clone(),
                DeltaOperation::DeletionVectorTombstones {},
            )
            .await?;
        assert_eq!(counting.get_count("00000000000000000000.json"), 0);
        let crc4 = read_version_checksum(&log_store, 4).await;
        assert_eq!(crc4.num_files, 2);
        assert_eq!(crc4.table_size_bytes, 10_900);
        assert_eq!(crc4.file_size_histogram, crc3.file_size_histogram);
        assert_eq!(
            crc4.deleted_record_counts_histogram_opt,
            crc3.deleted_record_counts_histogram_opt
        );

        // v5: Corrupt v4.crc -> incremental commit must detect invalid baseline and fall back to full replay
        let mut corrupt_crc = crc4;
        corrupt_crc
            .file_size_histogram
            .as_mut()
            .unwrap()
            .file_counts[0] = 99;
        store
            .put(&checksum_path(4), serde_json::to_vec(&corrupt_crc)?.into())
            .await?;
        let f3 = Add {
            path: "f3.parquet".to_string(),
            size: 20_000,
            ..commit_test_add("f3.parquet")
        };
        let _v5 = CommitBuilder::default()
            .with_actions(vec![CommitAction::Add(f3)])
            .build(v4.snapshot, log_store.clone(), append_operation())
            .await?;
        let crc5 = read_version_checksum(&log_store, 5).await;
        assert!(crc5.validate_invariants());
        assert_eq!(crc5.num_files, 3);
        assert_eq!(crc5.table_size_bytes, 30_900);
        assert_eq!(crc5.file_size_histogram.as_ref().unwrap().file_counts[0], 1);
        assert_eq!(crc5.file_size_histogram.as_ref().unwrap().file_counts[1], 1);
        assert_eq!(crc5.file_size_histogram.as_ref().unwrap().file_counts[2], 1);
        assert_eq!(
            crc5.deleted_record_counts_histogram_opt
                .as_ref()
                .map(|h| h.deleted_record_counts.clone()),
            Some(vec![3, 0, 0, 0, 0, 0, 0, 0, 0, 0])
        );
        Ok(())
    }

    #[tokio::test]
    async fn enabling_dvs_later_populates_dv_metrics_incrementally_without_replay()
    -> DeltaResult<()> {
        let inner: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let counting = Arc::new(CountingStore::new(inner));
        let store: Arc<dyn ObjectStore> = counting.clone();
        let log_store = test_log_store(store);

        let plain_protocol = Protocol::new(1, 2, None, None);
        let plain_metadata = test_metadata([]);
        let f1 = Add {
            path: "f1.parquet".to_string(),
            size: 512,
            ..commit_test_add("f1.parquet")
        };
        let v0 = CommitBuilder::default()
            .with_actions(vec![
                CommitAction::Protocol(plain_protocol.clone()),
                CommitAction::Metadata(plain_metadata.clone()),
                CommitAction::Add(f1),
            ])
            .build(
                None,
                log_store.clone(),
                DeltaOperation::Create {
                    mode: SaveMode::ErrorIfExists,
                    location: "memory:///".to_string(),
                    protocol: Box::new(plain_protocol),
                    metadata: Box::new(plain_metadata),
                },
            )
            .await?;
        let crc0 = read_version_checksum(&log_store, 0).await;
        assert_eq!(crc0.num_deleted_records_opt, None);
        assert_eq!(crc0.num_deletion_vectors_opt, None);
        assert_eq!(crc0.deleted_record_counts_histogram_opt, None);

        // Enable deletionVectors via protocol + metadata upgrade
        let dv_protocol = Protocol::new(
            3,
            7,
            Some(vec![TableFeature::DeletionVectors]),
            Some(vec![TableFeature::DeletionVectors]),
        );
        let dv_metadata = test_metadata([("delta.enableDeletionVectors", "true")]);
        counting.clear_gets();
        let _v1 = CommitBuilder::default()
            .with_actions(vec![
                CommitAction::Protocol(dv_protocol),
                CommitAction::Metadata(dv_metadata),
            ])
            .build(
                v0.snapshot,
                log_store.clone(),
                DeltaOperation::SetTableProperties {
                    properties: HashMap::from([(
                        "delta.enableDeletionVectors".to_string(),
                        "true".to_string(),
                    )]),
                },
            )
            .await?;
        assert_eq!(
            counting.get_count("00000000000000000000.json"),
            0,
            "enabling DVs on a non-DV table should derive zero-DV baseline incrementally"
        );
        let crc1 = read_version_checksum(&log_store, 1).await;
        assert_eq!(crc1.num_deleted_records_opt, Some(0));
        assert_eq!(crc1.num_deletion_vectors_opt, Some(0));
        assert_eq!(
            crc1.deleted_record_counts_histogram_opt
                .as_ref()
                .map(|h| h.deleted_record_counts.clone()),
            Some(vec![1, 0, 0, 0, 0, 0, 0, 0, 0, 0])
        );
        Ok(())
    }

    #[tokio::test]
    async fn clone_replace_readded_active_file_does_not_double_count_checksum() -> DeltaResult<()> {
        let inner: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let counting = Arc::new(CountingStore::new(inner));
        let store: Arc<dyn ObjectStore> = counting.clone();
        let log_store = test_log_store(store);

        let protocol = Protocol::new(1, 2, None, None);
        let metadata = test_metadata([]);
        let f1 = Add {
            path: "memory:///src/f1.parquet".to_string(),
            size: 700,
            modification_time: 100,
            stats: Some(r#"{"numRecords":2}"#.to_string()),
            ..commit_test_add("memory:///src/f1.parquet")
        };

        let clone_op = |source_version| DeltaOperation::Clone {
            source: "memory:///src".to_string(),
            source_version,
            is_shallow: true,
        };

        // v0: initial SHALLOW CLONE
        let _v0 = CommitBuilder::default()
            .with_actions(vec![
                CommitAction::Protocol(protocol),
                CommitAction::Metadata(metadata),
                CommitAction::Add(f1.clone()),
            ])
            .build(None, log_store.clone(), clone_op(0))
            .await?;
        let crc0 = read_version_checksum(&log_store, 0).await;
        assert_eq!(crc0.num_files, 1);
        assert_eq!(crc0.table_size_bytes, 700);
        assert_eq!(crc0.file_size_histogram.as_ref().unwrap().file_counts[0], 1);
        assert_eq!(
            crc0.file_size_histogram.as_ref().unwrap().total_bytes[0],
            700
        );

        // v1: CREATE OR REPLACE ... SHALLOW CLONE with loaded pre-commit snapshot (require_files=true)
        // emitting a replacement Add with updated stats and no matching Remove.
        let snap0_full = Arc::new(
            DeltaSnapshot::try_new(
                log_store.as_ref(),
                DeltaSnapshotConfig::default(),
                Some(0),
                None,
            )
            .await?,
        );
        let f1_recomputed = Add {
            modification_time: 200,
            stats: Some(r#"{"numRecords":2,"minValues":{"id":1}}"#.to_string()),
            ..f1.clone()
        };
        let v1 = CommitBuilder::default()
            .with_actions(vec![CommitAction::Add(f1_recomputed.clone())])
            .build(Some(snap0_full), log_store.clone(), clone_op(1))
            .await?;
        let crc1 = read_version_checksum(&log_store, 1).await;
        assert!(crc1.validate_invariants());
        assert_eq!(crc1.num_files, 1);
        assert_eq!(crc1.table_size_bytes, 700);
        assert_eq!(crc1.file_size_histogram.as_ref().unwrap().file_counts[0], 1);
        assert_eq!(
            crc1.file_size_histogram.as_ref().unwrap().total_bytes[0],
            700
        );

        // v2: Clone replace without loaded pre-commit active files (header-only snapshot) still falls back safely.
        let f1_recomputed_again = Add {
            modification_time: 300,
            stats: Some(r#"{"numRecords":2,"maxValues":{"id":2}}"#.to_string()),
            ..f1_recomputed.clone()
        };
        let _v2 = CommitBuilder::default()
            .with_actions(vec![CommitAction::Add(f1_recomputed_again.clone())])
            .build(v1.snapshot, log_store.clone(), clone_op(2))
            .await?;
        let crc2 = read_version_checksum(&log_store, 2).await;
        assert!(crc2.validate_invariants());
        assert_eq!(crc2.num_files, 1);
        assert_eq!(crc2.table_size_bytes, 700);
        assert_eq!(crc2.file_size_histogram.as_ref().unwrap().file_counts[0], 1);
        assert_eq!(
            crc2.file_size_histogram.as_ref().unwrap().total_bytes[0],
            700
        );

        // v3: Disjoint Clone replace with loaded pre-commit snapshot stays incremental (no v0 replay).
        let snap2_full = Arc::new(
            DeltaSnapshot::try_new(
                log_store.as_ref(),
                DeltaSnapshotConfig::default(),
                Some(2),
                None,
            )
            .await?,
        );
        let f2 = Add {
            path: "memory:///src/f2.parquet".to_string(),
            size: 10_000,
            ..commit_test_add("memory:///src/f2.parquet")
        };
        counting.clear_gets();
        let _v3 = CommitBuilder::default()
            .with_actions(vec![
                CommitAction::Remove(f1_recomputed_again.into_remove(400)),
                CommitAction::Add(f2),
            ])
            .build(Some(snap2_full), log_store.clone(), clone_op(3))
            .await?;
        assert_eq!(
            counting.get_count("00000000000000000000.json"),
            0,
            "disjoint Clone replace with loaded pre-commit files should stay incremental"
        );
        let crc3 = read_version_checksum(&log_store, 3).await;
        assert!(crc3.validate_invariants());
        assert_eq!(crc3.num_files, 1);
        assert_eq!(crc3.table_size_bytes, 10_000);
        assert_eq!(crc3.file_size_histogram.as_ref().unwrap().file_counts[0], 0);
        assert_eq!(crc3.file_size_histogram.as_ref().unwrap().file_counts[1], 1);
        assert_eq!(
            crc3.file_size_histogram.as_ref().unwrap().total_bytes[1],
            10_000
        );
        Ok(())
    }

    #[tokio::test]
    async fn clone_replace_readded_dv_file_preserves_dv_checksum_stats() -> DeltaResult<()> {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let log_store = test_log_store(store);

        let protocol = Protocol::new(
            3,
            7,
            Some(vec![TableFeature::DeletionVectors]),
            Some(vec![TableFeature::DeletionVectors]),
        );
        let metadata = test_metadata([("delta.enableDeletionVectors", "true")]);

        let f1 = Add {
            path: "memory:///src/f1.parquet".to_string(),
            size: 711,
            stats: Some(r#"{"numRecords":3}"#.to_string()),
            ..commit_test_add("memory:///src/f1.parquet")
        };
        let f2_dv = Add {
            path: "memory:///src/f2.parquet".to_string(),
            size: 10_000,
            stats: Some(r#"{"numRecords":50}"#.to_string()),
            deletion_vector: Some(crate::spec::DeletionVectorDescriptor {
                storage_type: crate::spec::StorageType::Inline,
                path_or_inline_dv: "dv_clone".to_string(),
                offset: None,
                size_in_bytes: 10,
                cardinality: 15,
            }),
            ..commit_test_add("memory:///src/f2.parquet")
        };

        let clone_op = |source_version| DeltaOperation::Clone {
            source: "memory:///src".to_string(),
            source_version,
            is_shallow: true,
        };

        // v0: initial DV-enabled SHALLOW CLONE (one plain file + one file with DV cardinality=15)
        let _v0 = CommitBuilder::default()
            .with_actions(vec![
                CommitAction::Protocol(protocol),
                CommitAction::Metadata(metadata),
                CommitAction::Add(f1.clone()),
                CommitAction::Add(f2_dv.clone()),
            ])
            .build(None, log_store.clone(), clone_op(0))
            .await?;

        // v1: Replace clone re-emits both active files with updated stats and no Remove
        let snap0_full = Arc::new(
            DeltaSnapshot::try_new(
                log_store.as_ref(),
                DeltaSnapshotConfig::default(),
                Some(0),
                None,
            )
            .await?,
        );
        let f1_updated = Add {
            stats: Some(r#"{"numRecords":3,"minValues":{"id":1}}"#.to_string()),
            ..f1
        };
        let f2_dv_updated = Add {
            stats: Some(r#"{"numRecords":50,"minValues":{"id":10}}"#.to_string()),
            ..f2_dv
        };
        let v1 = CommitBuilder::default()
            .with_actions(vec![
                CommitAction::Add(f1_updated),
                CommitAction::Add(f2_dv_updated),
            ])
            .build(Some(snap0_full), log_store.clone(), clone_op(1))
            .await?;
        let crc1 = read_version_checksum(&log_store, 1).await;
        assert!(crc1.validate_invariants());
        assert_eq!(crc1.num_files, 2);
        assert_eq!(crc1.table_size_bytes, 10_711);
        assert_eq!(crc1.num_deletion_vectors_opt, Some(1));
        assert_eq!(crc1.num_deleted_records_opt, Some(15));
        assert_eq!(
            crc1.deleted_record_counts_histogram_opt
                .as_ref()
                .map(|h| h.deleted_record_counts.clone()),
            Some(vec![1, 0, 1, 0, 0, 0, 0, 0, 0, 0])
        );
        let hist1 = crc1.file_size_histogram.as_ref().unwrap();
        assert_eq!(hist1.file_counts[0], 1);
        assert_eq!(hist1.total_bytes[0], 711);
        assert_eq!(hist1.file_counts[1], 1);
        assert_eq!(hist1.total_bytes[1], 10_000);

        // v2: Subsequent append builds cleanly on v1.crc
        let f3 = Add {
            path: "f3.parquet".to_string(),
            size: 500,
            ..commit_test_add("f3.parquet")
        };
        let _v2 = CommitBuilder::default()
            .with_actions(vec![CommitAction::Add(f3)])
            .build(v1.snapshot, log_store.clone(), append_operation())
            .await?;
        let crc2 = read_version_checksum(&log_store, 2).await;
        assert!(crc2.validate_invariants());
        assert_eq!(crc2.num_files, 3);
        assert_eq!(crc2.table_size_bytes, 11_211);
        assert_eq!(crc2.num_deletion_vectors_opt, Some(1));
        assert_eq!(crc2.num_deleted_records_opt, Some(15));
        assert_eq!(
            crc2.deleted_record_counts_histogram_opt
                .as_ref()
                .map(|h| h.deleted_record_counts.clone()),
            Some(vec![2, 0, 1, 0, 0, 0, 0, 0, 0, 0])
        );
        Ok(())
    }

    #[tokio::test]
    async fn replacement_add_without_remove_on_generic_operation_falls_back_cleanly()
    -> DeltaResult<()> {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let log_store = test_log_store(store);

        let protocol = Protocol::new(1, 2, None, None);
        let metadata = test_metadata([]);
        let f1 = Add {
            path: "f1.parquet".to_string(),
            size: 1_024,
            stats: Some(r#"{"numRecords":10}"#.to_string()),
            ..commit_test_add("f1.parquet")
        };

        let _v0 = CommitBuilder::default()
            .with_actions(vec![
                CommitAction::Protocol(protocol.clone()),
                CommitAction::Metadata(metadata.clone()),
                CommitAction::Add(f1.clone()),
            ])
            .build(
                None,
                log_store.clone(),
                DeltaOperation::Create {
                    mode: SaveMode::ErrorIfExists,
                    location: "memory:///".to_string(),
                    protocol: Box::new(protocol),
                    metadata: Box::new(metadata),
                },
            )
            .await?;

        // Re-adding an already-active logical file without Remove on a generic Write commit
        // must be detected against the loaded pre-commit snapshot and reconciled accurately.
        let snap0_full = Arc::new(
            DeltaSnapshot::try_new(
                log_store.as_ref(),
                DeltaSnapshotConfig::default(),
                Some(0),
                None,
            )
            .await?,
        );
        let f1_replaced = Add {
            stats: Some(r#"{"numRecords":10,"minValues":{"id":1}}"#.to_string()),
            ..f1
        };
        let _v1 = CommitBuilder::default()
            .with_actions(vec![CommitAction::Add(f1_replaced)])
            .build(Some(snap0_full), log_store.clone(), append_operation())
            .await?;
        let crc1 = read_version_checksum(&log_store, 1).await;
        assert!(crc1.validate_invariants());
        assert_eq!(crc1.num_files, 1);
        assert_eq!(crc1.table_size_bytes, 1_024);
        assert_eq!(crc1.file_size_histogram.as_ref().unwrap().file_counts[0], 1);
        assert_eq!(
            crc1.file_size_histogram.as_ref().unwrap().total_bytes[0],
            1_024
        );
        Ok(())
    }

    #[tokio::test]
    async fn missing_histogram_baseline_rebuilds_and_self_heals_for_next_append() -> DeltaResult<()>
    {
        let inner: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let counting = Arc::new(CountingStore::new(inner));
        let store: Arc<dyn ObjectStore> = counting.clone();
        let log_store = test_log_store(store.clone());

        let protocol = Protocol::new(1, 2, None, None);
        let metadata = test_metadata([]);
        let f1 = Add {
            path: "f1.parquet".to_string(),
            size: 1_000,
            stats: Some(r#"{"numRecords":100}"#.to_string()),
            ..commit_test_add("f1.parquet")
        };

        let v0 = CommitBuilder::default()
            .with_actions(vec![
                CommitAction::Protocol(protocol.clone()),
                CommitAction::Metadata(metadata.clone()),
                CommitAction::Add(f1),
            ])
            .build(
                None,
                log_store.clone(),
                DeltaOperation::Create {
                    mode: SaveMode::ErrorIfExists,
                    location: "memory:///".to_string(),
                    protocol: Box::new(protocol),
                    metadata: Box::new(metadata),
                },
            )
            .await?;

        // Strip fileSizeHistogram from v0.crc to simulate a legacy nonempty CRC.
        let mut legacy_crc0 = read_version_checksum(&log_store, 0).await;
        legacy_crc0.file_size_histogram = None;
        store
            .put(&checksum_path(0), serde_json::to_vec(&legacy_crc0)?.into())
            .await?;

        // v1: plain append must rebuild fileSizeHistogram from the log.
        let f2 = Add {
            path: "f2.parquet".to_string(),
            size: 10_000,
            ..commit_test_add("f2.parquet")
        };
        let v1 = CommitBuilder::default()
            .with_actions(vec![CommitAction::Add(f2)])
            .build(v0.snapshot, log_store.clone(), append_operation())
            .await?;
        let crc1 = read_version_checksum(&log_store, 1).await;
        assert!(crc1.validate_invariants());
        let hist1 = crc1.file_size_histogram.as_ref().ok_or_else(|| {
            DeltaError::generic("v1 CRC should rebuild missing fileSizeHistogram")
        })?;
        assert_eq!(hist1.file_counts[0], 1);
        assert_eq!(hist1.total_bytes[0], 1_000);
        assert_eq!(hist1.file_counts[1], 1);
        assert_eq!(hist1.total_bytes[1], 10_000);

        // v2: next append uses the self-healed v1.crc incrementally without log replay.
        let f3 = Add {
            path: "f3.parquet".to_string(),
            size: 20_000,
            ..commit_test_add("f3.parquet")
        };
        counting.clear_gets();
        let _v2 = CommitBuilder::default()
            .with_actions(vec![CommitAction::Add(f3)])
            .build(v1.snapshot, log_store.clone(), append_operation())
            .await?;
        assert_eq!(
            counting.get_count("00000000000000000000.json"),
            0,
            "v2 append should stay incremental after v1 self-healed fileSizeHistogram"
        );
        assert_eq!(counting.get_count("00000000000000000001.json"), 0);
        let crc2 = read_version_checksum(&log_store, 2).await;
        assert!(crc2.validate_invariants());
        let hist2 = crc2.file_size_histogram.as_ref().unwrap();
        assert_eq!(hist2.file_counts[0], 1);
        assert_eq!(hist2.file_counts[1], 1);
        assert_eq!(hist2.file_counts[2], 1);
        assert_eq!(hist2.total_bytes[2], 20_000);
        Ok(())
    }

    #[tokio::test]
    async fn missing_dv_baseline_rebuilds_and_self_heals_for_next_append() -> DeltaResult<()> {
        let inner: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let counting = Arc::new(CountingStore::new(inner));
        let store: Arc<dyn ObjectStore> = counting.clone();
        let log_store = test_log_store(store.clone());

        let protocol = Protocol::new(
            3,
            7,
            Some(vec![TableFeature::DeletionVectors]),
            Some(vec![TableFeature::DeletionVectors]),
        );
        let enabled_metadata = test_metadata([("delta.enableDeletionVectors", "true")]);
        let f1 = Add {
            path: "f1.parquet".to_string(),
            size: 1_000,
            stats: Some(r#"{"numRecords":100}"#.to_string()),
            ..commit_test_add("f1.parquet")
        };

        let v0 = CommitBuilder::default()
            .with_actions(vec![
                CommitAction::Protocol(protocol.clone()),
                CommitAction::Metadata(enabled_metadata.clone()),
                CommitAction::Add(f1.clone()),
            ])
            .build(
                None,
                log_store.clone(),
                DeltaOperation::Create {
                    mode: SaveMode::ErrorIfExists,
                    location: "memory:///".to_string(),
                    protocol: Box::new(protocol.clone()),
                    metadata: Box::new(enabled_metadata),
                },
            )
            .await?;

        let f1_dv = Add {
            deletion_vector: Some(crate::spec::DeletionVectorDescriptor {
                storage_type: crate::spec::StorageType::Inline,
                path_or_inline_dv: "dv1".to_string(),
                offset: None,
                size_in_bytes: 10,
                cardinality: 12,
            }),
            ..f1.clone()
        };
        let v1 = CommitBuilder::default()
            .with_actions(vec![
                CommitAction::Remove(f1.into_remove(10)),
                CommitAction::Add(f1_dv),
            ])
            .build(
                v0.snapshot,
                log_store.clone(),
                DeltaOperation::Delete { predicate: None },
            )
            .await?;

        // Strip all DV fields from v1.crc while keeping fileSizeHistogram intact.
        let mut legacy_crc1 = read_version_checksum(&log_store, 1).await;
        legacy_crc1.num_deleted_records_opt = None;
        legacy_crc1.num_deletion_vectors_opt = None;
        legacy_crc1.deleted_record_counts_histogram_opt = None;
        store
            .put(&checksum_path(1), serde_json::to_vec(&legacy_crc1)?.into())
            .await?;

        // v2: plain append (no DV in commit) must rebuild all DV metrics from the log.
        let f2 = Add {
            path: "f2.parquet".to_string(),
            size: 10_000,
            ..commit_test_add("f2.parquet")
        };
        let v2 = CommitBuilder::default()
            .with_actions(vec![CommitAction::Add(f2)])
            .build(v1.snapshot, log_store.clone(), append_operation())
            .await?;
        let crc2 = read_version_checksum(&log_store, 2).await;
        assert!(crc2.validate_invariants());
        assert_eq!(crc2.num_deleted_records_opt, Some(12));
        assert_eq!(crc2.num_deletion_vectors_opt, Some(1));
        assert_eq!(
            crc2.deleted_record_counts_histogram_opt
                .as_ref()
                .map(|h| h.deleted_record_counts.clone()),
            Some(vec![1, 0, 1, 0, 0, 0, 0, 0, 0, 0])
        );

        // v3: next plain append stays incremental without log replay.
        let f3 = Add {
            path: "f3.parquet".to_string(),
            size: 20_000,
            ..commit_test_add("f3.parquet")
        };
        counting.clear_gets();
        let v3 = CommitBuilder::default()
            .with_actions(vec![CommitAction::Add(f3)])
            .build(v2.snapshot, log_store.clone(), append_operation())
            .await?;
        assert_eq!(
            counting.get_count("00000000000000000000.json"),
            0,
            "v3 append should stay incremental after v2 self-healed DV metrics"
        );
        assert_eq!(counting.get_count("00000000000000000001.json"), 0);
        assert_eq!(counting.get_count("00000000000000000002.json"), 0);
        let crc3 = read_version_checksum(&log_store, 3).await;
        assert!(crc3.validate_invariants());
        assert_eq!(crc3.num_deleted_records_opt, Some(12));
        assert_eq!(crc3.num_deletion_vectors_opt, Some(1));
        assert_eq!(
            crc3.deleted_record_counts_histogram_opt
                .as_ref()
                .map(|h| h.deleted_record_counts.clone()),
            Some(vec![2, 0, 1, 0, 0, 0, 0, 0, 0, 0])
        );

        // Disable DV creation while active DV still exists, and strip only the DV histogram
        // from v3.crc. A plain append must rebuild all three DV fields instead of dropping them.
        let disabled_metadata = test_metadata([("delta.enableDeletionVectors", "false")]);
        let mut partial_crc3 = crc3;
        partial_crc3.deleted_record_counts_histogram_opt = None;
        store
            .put(&checksum_path(3), serde_json::to_vec(&partial_crc3)?.into())
            .await?;
        let f4 = Add {
            path: "f4.parquet".to_string(),
            size: 30_000,
            ..commit_test_add("f4.parquet")
        };
        let _v4 = CommitBuilder::default()
            .with_actions(vec![
                CommitAction::Protocol(protocol),
                CommitAction::Metadata(disabled_metadata),
                CommitAction::Add(f4),
            ])
            .build(v3.snapshot, log_store.clone(), append_operation())
            .await?;
        let crc4 = read_version_checksum(&log_store, 4).await;
        assert!(crc4.validate_invariants());
        assert_eq!(crc4.num_deleted_records_opt, Some(12));
        assert_eq!(crc4.num_deletion_vectors_opt, Some(1));
        assert_eq!(
            crc4.deleted_record_counts_histogram_opt
                .as_ref()
                .map(|h| h.deleted_record_counts.clone()),
            Some(vec![3, 0, 1, 0, 0, 0, 0, 0, 0, 0])
        );
        Ok(())
    }
}
