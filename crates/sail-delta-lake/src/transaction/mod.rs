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
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use serde_json::Value;
use uuid::Uuid;

use crate::checkpoint::{
    create_checkpoint_for, create_log_compaction_for, should_create_compaction,
};
use crate::delta_log::cleanup::cleanup_expired_delta_log_files;
use crate::delta_log::{CommitOrBytes, LogStoreRef, ObjectStoreRef, resolve_version_timestamp};
use crate::options::session_user_metadata;
use crate::snapshot::{CatalogManagedCommitSet, DeltaSnapshotConfig, catalog_managed_commit_path};
use crate::spec::{
    Action, CommitAction, DeltaError, DeltaOperation, DeltaResult, Metadata, Protocol, SaveMode,
    TableFeature, Transaction, VersionChecksum, checksum_path, commit_path, logical_file_key,
    staged_commit_path, temp_commit_path,
};
pub use crate::spec::{CommitConflictError, TransactionError};
use crate::table::DeltaSnapshot;
use crate::transaction::conflict_checker::{TransactionInfo, WinningCommitSummary};

pub(crate) mod clustering;
mod conflict_checker;
mod protocol;
pub(crate) mod row_tracking;

use conflict_checker::ConflictChecker;
pub use protocol::INSTANCE as PROTOCOL;

pub(crate) const DEFAULT_RETRIES: usize = 15;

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
            // TODO: Restore should report numRestoredFiles / numRemovedFiles /
            // restoredFilesSize / removedFilesSize / numOfFilesAfterRestore /
            // tableSizeAfterRestore. Requires the restore exec to aggregate these
            // counts from the snapshot diff it produces.
            DeltaOperation::Clone { .. }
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
            | DeltaOperation::Optimize { .. }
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
) -> DeltaResult<Option<i64>> {
    let Some(snapshot) = snapshot else {
        return Ok(None);
    };
    resolve_version_timestamp(
        log_store.as_ref(),
        snapshot.version(),
        snapshot.version_timestamp(snapshot.version()),
        snapshot.protocol(),
        snapshot.metadata(),
        snapshot.load_config().catalog_managed_commits.as_ref(),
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

/// Returns the actions of an attempt to commit the actions at the version, on top of the
/// read snapshot, which is the latest snapshot of the table.
async fn finalize_attempt(
    log_store: &LogStoreRef,
    actions: &[CommitAction],
    read_snapshot: Option<&Arc<DeltaSnapshot>>,
    version: i64,
    operation: &DeltaOperation,
) -> DeltaResult<Vec<CommitAction>> {
    let previous_commit_timestamp =
        previous_effective_commit_timestamp(log_store, read_snapshot).await?;
    let mut finalized_actions = finalize_attempt_actions(
        actions,
        read_snapshot,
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
    clustering::finalize_clustering(
        &mut finalized_actions,
        read_snapshot,
        protocol.as_ref(),
        metadata.as_ref(),
        operation,
    )?;
    validate_effective_commit_target(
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
    read_snapshot: Option<&Arc<DeltaSnapshot>>,
    version: i64,
    previous_commit_timestamp: Option<i64>,
    now_ms: i64,
) -> DeltaResult<Vec<CommitAction>> {
    let mut finalized_actions = base_actions.to_vec();
    let old_in_commit_timestamps_enabled = read_snapshot
        .map(|snapshot| snapshot.in_commit_timestamps_enabled())
        .unwrap_or(false);
    let new_in_commit_timestamps_enabled = effective_protocol_and_metadata_for_commit(
        &finalized_actions,
        read_snapshot.map(Arc::as_ref),
    )
    .map(|(protocol, metadata)| {
        let table_properties = crate::spec::TableProperties::from(metadata.configuration().iter());
        protocol.is_in_commit_timestamps_enabled(&table_properties)
    })
    .unwrap_or(false);
    let mut in_commit_timestamp = None;

    {
        let commit_info = finalized_commit_info(&mut finalized_actions)?;
        commit_info.timestamp = Some(now_ms);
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

    if read_snapshot.is_some()
        && !old_in_commit_timestamps_enabled
        && new_in_commit_timestamps_enabled
        && let Some(in_commit_timestamp) = in_commit_timestamp
        && let Some(metadata) = finalized_actions
            .iter_mut()
            .find_map(|action| match action {
                CommitAction::Metadata(metadata) => Some(metadata),
                _ => None,
            })
    {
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

fn protocol_has_writer_feature(protocol: &crate::spec::Protocol, feature: &TableFeature) -> bool {
    protocol.min_writer_version() >= 7 && protocol.has_writer_feature(feature)
}

fn protocol_has_reader_writer_feature(
    protocol: &crate::spec::Protocol,
    feature: &TableFeature,
) -> bool {
    protocol.min_reader_version() >= 3
        && protocol.min_writer_version() >= 7
        && protocol.has_reader_feature(feature)
        && protocol.has_writer_feature(feature)
}

fn validate_deletion_vector_add_stats(actions: &[CommitAction]) -> DeltaResult<()> {
    for (add, deletion_vector) in actions.iter().filter_map(|action| match action {
        CommitAction::Add(add) => add
            .deletion_vector
            .as_ref()
            .map(|deletion_vector| (add, deletion_vector)),
        _ => None,
    }) {
        let stats = add
            .get_stats()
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
        if stats.num_records < 0 {
            return Err(DeltaError::generic(format!(
                "Add action `{}` with a deletion vector has negative stats.numRecords: {}",
                add.path, stats.num_records
            )));
        }
        if deletion_vector.cardinality < 0 {
            return Err(DeltaError::generic(format!(
                "Add action `{}` has negative deletion vector cardinality: {}",
                add.path, deletion_vector.cardinality
            )));
        }
        if deletion_vector.cardinality > stats.num_records {
            return Err(DeltaError::generic(format!(
                "Add action `{}` has deletion vector cardinality {} greater than stats.numRecords {}",
                add.path, deletion_vector.cardinality, stats.num_records
            )));
        }
    }
    Ok(())
}

fn validate_effective_commit_target(
    read_snapshot: Option<&Arc<DeltaSnapshot>>,
    actions: &[CommitAction],
    protocol: &Protocol,
    metadata: &Metadata,
    operation: &DeltaOperation,
) -> DeltaResult<()> {
    PROTOCOL.can_write_to_protocol(protocol)?;
    let schema = metadata.parse_schema()?;
    PROTOCOL.check_can_write_timestamp_ntz_to_protocol(protocol, &schema)?;
    PROTOCOL.check_can_write_variant_to_protocol(protocol, &schema)?;
    PROTOCOL.check_can_write_variant_shredding_to_protocol(
        protocol,
        table_property_enabled(metadata.configuration(), "delta.enableVariantShredding"),
    )?;

    let mut seen_domains = HashSet::new();
    let mut has_cdc = false;
    let mut has_cdc_data_change = false;
    let mut has_deletion_vector = false;
    let mut has_add_deletion_vector = false;
    for action in actions {
        match action {
            CommitAction::DomainMetadata(domain) => {
                if !protocol_has_writer_feature(protocol, &TableFeature::DomainMetadata) {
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
        && !protocol_has_writer_feature(protocol, &TableFeature::ChangeDataFeed)
    {
        return Err(TransactionError::TableFeaturesRequired(TableFeature::ChangeDataFeed).into());
    }

    if has_deletion_vector
        && !protocol_has_reader_writer_feature(protocol, &TableFeature::DeletionVectors)
    {
        return Err(TransactionError::TableFeaturesRequired(TableFeature::DeletionVectors).into());
    }
    if !table_property_enabled(metadata.configuration(), "delta.enableDeletionVectors")
        && has_add_deletion_vector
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
            && !protocol_has_writer_feature(protocol, &TableFeature::ChangeDataFeed)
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
        && !protocol_has_reader_writer_feature(protocol, &TableFeature::DeletionVectors)
    {
        return Err(TransactionError::TableFeaturesRequired(TableFeature::DeletionVectors).into());
    }

    row_tracking::validate_row_tracking(read_snapshot, protocol, metadata, &schema, operation)?;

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
    create_checkpoint: bool,
    /// Override the EnableExpiredLogCleanUp setting, if None config setting is used
    cleanup_expired_logs: Option<bool>,
}

#[derive(Clone, Debug)]
/// End user facing interface to be used by operations on the table.
/// Enable controlling commit behaviour and modifying metadata that is written during a commit.
pub struct CommitProperties {
    pub(crate) app_metadata: HashMap<String, Value>,
    pub(crate) operation_metrics: OperationMetrics,
    pub(crate) app_transaction: Vec<Transaction>,
    pub(crate) user_metadata: Option<String>,
    pub(crate) reads_target_table: bool,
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
            max_retries: DEFAULT_RETRIES,
            create_checkpoint: true,
            cleanup_expired_logs: None,
        }
    }
}

impl CommitProperties {
    /// Captures current session metadata for this commit and its retries.
    pub(crate) fn from_session_config(config: &SessionConfig) -> datafusion_common::Result<Self> {
        Ok(Self::default().with_user_metadata(session_user_metadata(config)?))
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

    /// Record whether the committing statement read its own target table at the current snapshot.
    pub(crate) fn with_reads_target_table(mut self, reads_target_table: bool) -> Self {
        self.reads_target_table = reads_target_table;
        self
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

//     /// Specify maximum number of times to retry the transaction before failing to commit
//     pub fn with_max_retries(mut self, max_retries: usize) -> Self {
//         self.max_retries = max_retries;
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
                create_checkpoint: value.create_checkpoint,
                cleanup_expired_logs: value.cleanup_expired_logs,
            }),
            app_transaction: value.app_transaction,
            user_metadata: value.user_metadata,
            reads_target_table: value.reads_target_table,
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
    max_retries: usize,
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
            max_retries: DEFAULT_RETRIES,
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

    // /// Metadata for the operation performed like metrics, user, and notebook
    // pub fn with_app_metadata(mut self, app_metadata: HashMap<String, Value>) -> Self {
    //     self.app_metadata = app_metadata;
    //     self
    // }

    // /// Maximum number of times to retry the transaction before failing to commit
    // pub fn with_max_retries(mut self, max_retries: usize) -> Self {
    //     self.max_retries = max_retries;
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
        PreCommit {
            log_store,
            table_data,
            max_retries: self.max_retries,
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
    ) -> BoxFuture<'static, DeltaResult<CatalogManagedStagedCommit>> {
        Box::pin(async move {
            self.into_prepared_commit_future()
                .await?
                .into_staged_commit_future_with_catalog_latest_version(latest_catalog_version)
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
            let current_is_blind_append = local_actions
                .iter()
                .find_map(|action| match action {
                    CommitAction::CommitInfo(info) => info.is_blind_append,
                    _ => None,
                })
                .unwrap_or(false);
            // OPTIMIZE can reuse completed rewrites after checking intervening commits.
            let effective_max_retries = if creation_intent
                || current_is_blind_append
                || matches!(this.data.operation, DeltaOperation::Optimize { .. })
            {
                this.max_retries
            } else {
                0
            };
            let total_retries = effective_max_retries + 1;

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
                        && matches!(this.data.operation, DeltaOperation::Clone { .. })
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
                                    txn.parse_schema()
                                        .ok()
                                        .zip(snapshot.metadata().parse_schema().ok())
                                        .is_some_and(|(left, right)| left == right)
                                        && txn.partition_columns()
                                            == snapshot.metadata().partition_columns()
                                        && row_tracking::same_configuration_for_create(
                                            txn.configuration(),
                                            snapshot.metadata().configuration(),
                                        )
                                });
                            if !metadata_compatible {
                                return Err(TransactionError::CommitConflict(
                                    CommitConflictError::MetadataChanged,
                                )
                                .into());
                            }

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
                            // Need to check for conflicts with each version between the read_snapshot and the latest
                            let transaction_info = TransactionInfo::try_new(
                                snapshot,
                                &local_actions,
                                this.data.operation.read_whole_table(),
                            )?;
                            for v in (snapshot.version() + 1)..=latest_version {
                                let summary = WinningCommitSummary::try_new(
                                    this.log_store.as_ref(),
                                    v - 1,
                                    v,
                                )
                                .await?;
                                row_tracking::check_files_added_concurrently(
                                    snapshot,
                                    &local_actions,
                                    &summary,
                                )
                                .map_err(TransactionError::CommitConflict)?;
                                clustering::check_concurrent_clustering_conflict(
                                    snapshot,
                                    &local_actions,
                                    &this.data.operation,
                                    &summary,
                                )
                                .map_err(TransactionError::CommitConflict)?;
                                let conflict_checker = ConflictChecker::new(
                                    &transaction_info,
                                    summary,
                                    Some(&this.data.operation),
                                );

                                match conflict_checker.check_conflicts() {
                                    Ok(_) => {}
                                    Err(err) => {
                                        return Err(TransactionError::CommitConflict(err).into());
                                    }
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
                let finalized_actions = finalize_attempt(
                    &this.log_store,
                    &local_actions,
                    read_snapshot.as_ref(),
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
                        error!("The transaction {version} already exists, will retry!");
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
    ) -> BoxFuture<'static, DeltaResult<CatalogManagedStagedCommit>> {
        self.into_staged_commit_future_inner(latest_catalog_version)
    }

    fn into_staged_commit_future_inner(
        self,
        latest_catalog_version: i64,
    ) -> BoxFuture<'static, DeltaResult<CatalogManagedStagedCommit>> {
        let this = self;

        Box::pin(async move {
            let local_actions: Vec<_> = this.data.actions.to_vec();

            let read_snapshot: Option<Arc<DeltaSnapshot>> = this.table_data.clone();
            let latest_version = if latest_catalog_version >= 0 {
                let Some(snapshot) = &read_snapshot else {
                    return Err(DeltaError::generic(format!(
                        "catalog-managed Delta commit requires a snapshot at the catalog latest version {latest_catalog_version}"
                    )));
                };
                if snapshot.version() != latest_catalog_version {
                    return Err(DeltaError::generic(format!(
                        "catalog-managed Delta commit was prepared from snapshot version {}, but the catalog latest ratified version is {latest_catalog_version}",
                        snapshot.version()
                    )));
                }
                Some(latest_catalog_version)
            } else {
                read_snapshot.as_ref().map(|snapshot| snapshot.version())
            };

            let version = latest_version.map(|v| v + 1).unwrap_or(0);
            let mut finalized_actions = finalize_attempt(
                &this.log_store,
                &local_actions,
                read_snapshot.as_ref(),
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
            let domain_metadata = finalized_actions
                .into_iter()
                .filter_map(|action| match action {
                    CommitAction::DomainMetadata(domain) => Some(domain),
                    _ => None,
                })
                .collect();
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
                domain_metadata,
                metrics: Metrics::default(),
            })
        })
    }
}

/// Checks the transaction against the commits that the catalog ratified after the read
/// snapshot of the transaction, up to `latest_version`. A commit that is not published yet
/// is read from its staged commit file in `commits`.
pub(crate) async fn check_catalog_managed_commit_conflicts(
    log_store: &LogStoreRef,
    read_snapshot: &DeltaSnapshot,
    commits: Option<&CatalogManagedCommitSet>,
    latest_version: i64,
    actions: &[CommitAction],
    operation: &DeltaOperation,
) -> DeltaResult<()> {
    let store = log_store.object_store(None);
    let transaction_info =
        TransactionInfo::try_new(read_snapshot, actions, operation.read_whole_table())?;
    for version in (read_snapshot.version() + 1)..=latest_version {
        let path = commits
            .and_then(|commits| commits.commits.iter().find(|x| x.version == version))
            .map(|commit| catalog_managed_commit_path(&commit.file_name))
            .unwrap_or_else(|| commit_path(version));
        let bytes = store.get(&path).await?.bytes().await?;
        let summary = WinningCommitSummary::try_from_bytes(version, &bytes)?;
        row_tracking::check_files_added_concurrently(read_snapshot, actions, &summary)
            .map_err(TransactionError::CommitConflict)?;
        clustering::check_concurrent_clustering_conflict(
            read_snapshot,
            actions,
            operation,
            &summary,
        )
        .map_err(TransactionError::CommitConflict)?;
        ConflictChecker::new(&transaction_info, summary, Some(operation))
            .check_conflicts()
            .map_err(TransactionError::CommitConflict)?;
    }
    Ok(())
}

/// Represents items for the post commit hook
pub struct PostCommit {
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

fn parse_checksum_domain_metadata(
    domains: Vec<crate::spec::DomainMetadata>,
) -> Option<HashMap<String, crate::spec::DomainMetadata>> {
    let mut map = HashMap::with_capacity(domains.len());
    for domain in domains {
        if domain.removed || map.insert(domain.domain.clone(), domain).is_some() {
            return None;
        }
    }
    Some(map)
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

fn format_checksum_domain_metadata(
    protocol: &Protocol,
    domain_map: HashMap<String, crate::spec::DomainMetadata>,
) -> Option<Vec<crate::spec::DomainMetadata>> {
    let mut domain_metadata: Vec<_> = domain_map.into_values().filter(|d| !d.removed).collect();
    domain_metadata.sort_by(|a, b| a.domain.cmp(&b.domain));
    (protocol.may_have_domain_metadata() || !domain_metadata.is_empty()).then_some(domain_metadata)
}

impl PostCommit {
    /// Build a version checksum incrementally from the previous version's CRC and the
    /// current commit's actions, without requiring a full file list.
    ///
    /// Returns `None` when the CRC should be skipped (unsupported features or deletion
    /// vectors in the commit). Falls back to [`Self::build_full_checksum_fallback`] when
    /// the previous CRC is missing, corrupt, or when a [`CommitAction::Remove`] action
    /// has no `size` field (which would otherwise produce an inaccurate `table_size_bytes`).
    async fn build_incremental_checksum(
        &self,
        post_commit_snapshot: Option<&DeltaSnapshot>,
    ) -> Option<VersionChecksum> {
        let actions = &self.data.actions;

        // Resolve effective protocol and metadata from the commit actions directly.
        let base_protocol = self.table_data.as_ref().map(|s| s.protocol());
        let base_metadata = self.table_data.as_ref().map(|s| s.metadata());
        let protocol = actions
            .iter()
            .rev()
            .find_map(|a| match a {
                CommitAction::Protocol(p) => Some(p.clone()),
                _ => None,
            })
            .or_else(|| base_protocol.cloned());
        let metadata = actions
            .iter()
            .rev()
            .find_map(|a| match a {
                CommitAction::Metadata(m) => Some(m.clone()),
                _ => None,
            })
            .or_else(|| base_metadata.cloned());
        let (protocol, metadata) = match (protocol, metadata) {
            (Some(p), Some(m)) => (p, m),
            _ => {
                debug!(
                    "Skipping incremental CRC for version {}: protocol or metadata not available",
                    self.version
                );
                return None;
            }
        };

        // Skip CRC if protocol has unsupported features.
        if protocol
            .reader_features()
            .into_iter()
            .flatten()
            .chain(protocol.writer_features().into_iter().flatten())
            .any(|feature| matches!(feature, TableFeature::Unknown(_)))
        {
            debug!(
                "Skipping incremental CRC for version {}: unknown table features",
                self.version
            );
            return None;
        }
        let reader_unsupported = PROTOCOL
            .unsupported_reader_features(&protocol)
            .map(|f| !f.is_empty())
            .unwrap_or(true);
        let writer_unsupported = PROTOCOL
            .unsupported_writer_features(&protocol)
            .map(|f| !f.is_empty())
            .unwrap_or(true);
        if reader_unsupported || writer_unsupported {
            debug!(
                "Skipping incremental CRC for version {}: unsupported protocol features",
                self.version
            );
            return None;
        }

        // Check for deletion vectors in commit actions — skip CRC if present.
        let has_dv = actions.iter().any(|a| match a {
            CommitAction::Add(add) => add.deletion_vector.is_some(),
            CommitAction::Remove(remove) => remove.deletion_vector.is_some(),
            _ => false,
        });
        if has_dv {
            debug!(
                "Skipping incremental CRC for version {}: commit contains deletion vectors",
                self.version
            );
            return None;
        }

        // Compute delta from commit actions.
        let mut delta_num_files: i64 = 0;
        let mut delta_size_bytes: i64 = 0;
        for action in actions {
            match action {
                CommitAction::Add(add) => {
                    delta_num_files = delta_num_files.checked_add(1)?;
                    delta_size_bytes = delta_size_bytes.checked_add(add.size)?;
                }
                CommitAction::Remove(remove) => {
                    delta_num_files = delta_num_files.checked_sub(1)?;
                    match remove.size {
                        Some(size) => {
                            delta_size_bytes = delta_size_bytes.checked_sub(size)?;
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
                    }
                }
                _ => {}
            }
        }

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

        // For version 0 (table creation), we don't need a previous CRC.
        if self.version == 0 {
            let mut set_transactions = commit_txns;
            set_transactions
                .sort_by(|a, b| a.app_id.cmp(&b.app_id).then(a.version.cmp(&b.version)));
            let mut domain_map = HashMap::new();
            apply_domain_metadata_actions(&mut domain_map, commit_domains);
            let domain_metadata = format_checksum_domain_metadata(&protocol, domain_map);

            return Some(VersionChecksum {
                txn_id: self.data.version_checksum_txn_id(),
                table_size_bytes: delta_size_bytes,
                num_files: delta_num_files,
                num_metadata: 1,
                num_protocol: 1,
                in_commit_timestamp_opt: self.data.version_checksum_in_commit_timestamp(),
                set_transactions: (!set_transactions.is_empty()).then_some(set_transactions),
                domain_metadata,
                metadata: metadata.clone(),
                protocol: protocol.clone(),
                file_size_histogram: None,
                all_files: None,
            });
        }

        // Read the previous version's CRC.
        let prev_version = self.version - 1;
        let store = self.log_store.object_store(None);
        let prev_crc_path = checksum_path(prev_version);
        let prev_crc_bytes = match store.get(&prev_crc_path).await {
            Ok(result) => match result.bytes().await {
                Ok(bytes) => bytes,
                Err(err) => {
                    debug!(
                        "Incremental CRC: failed to read prev CRC bytes at version {prev_version}: {err}; \
                         falling back to full-snapshot CRC computation"
                    );
                    return self.build_full_checksum_fallback().await;
                }
            },
            Err(err) => {
                debug!(
                    "Incremental CRC: prev CRC not available at version {prev_version}: {err}; \
                     falling back to full-snapshot CRC computation"
                );
                return self.build_full_checksum_fallback().await;
            }
        };
        let prev_checksum: VersionChecksum = match serde_json::from_slice(&prev_crc_bytes) {
            Ok(c) => c,
            Err(err) => {
                debug!(
                    "Incremental CRC: failed to deserialize prev CRC at version {prev_version}: {err}; \
                     falling back to full-snapshot CRC computation"
                );
                return self.build_full_checksum_fallback().await;
            }
        };

        // Bail if previous CRC had deletion vectors (signalled by being skipped).
        // This is defensive — if the prev CRC exists, it was valid at that version.

        // Compute new totals.
        let num_files = prev_checksum.num_files.checked_add(delta_num_files)?;
        let table_size_bytes = prev_checksum
            .table_size_bytes
            .checked_add(delta_size_bytes)?;

        // Merge set_transactions: previous + commit updates (commit wins by app_id).
        let mut txn_map: HashMap<String, Transaction> = prev_checksum
            .set_transactions
            .unwrap_or_default()
            .into_iter()
            .map(|t| (t.app_id.clone(), t))
            .collect();
        for txn in commit_txns {
            txn_map.insert(txn.app_id.clone(), txn);
        }
        let mut set_transactions: Vec<Transaction> = txn_map.into_values().collect();
        set_transactions.sort_by(|a, b| a.app_id.cmp(&b.app_id).then(a.version.cmp(&b.version)));

        // Merge domain metadata only when the previous baseline is known. Per PROTOCOL.md,
        // `domainMetadata: None` in a CRC means it was omitted (not empty), so never synthesize
        // an empty baseline on a domainMetadata-enabled protocol.
        let domain_metadata = match prev_checksum
            .domain_metadata
            .map(parse_checksum_domain_metadata)
        {
            Some(Some(mut domain_map)) => {
                apply_domain_metadata_actions(&mut domain_map, commit_domains);
                format_checksum_domain_metadata(&protocol, domain_map)
            }
            None if !prev_checksum.protocol.may_have_domain_metadata() => {
                let mut domain_map = HashMap::new();
                apply_domain_metadata_actions(&mut domain_map, commit_domains);
                format_checksum_domain_metadata(&protocol, domain_map)
            }
            Some(None) | None => {
                if let Some(snapshot) = post_commit_snapshot.filter(|s| s.version() == self.version)
                {
                    format_checksum_domain_metadata(&protocol, snapshot.domain_metadata().clone())
                } else if let Some(prev_snapshot) = self
                    .table_data
                    .as_deref()
                    .filter(|s| s.version() == prev_version)
                {
                    let mut domain_map = prev_snapshot.domain_metadata().clone();
                    apply_domain_metadata_actions(&mut domain_map, commit_domains);
                    format_checksum_domain_metadata(&protocol, domain_map)
                } else {
                    None
                }
            }
        };

        Some(VersionChecksum {
            txn_id: self.data.version_checksum_txn_id(),
            table_size_bytes,
            num_files,
            num_metadata: 1,
            num_protocol: 1,
            in_commit_timestamp_opt: self.data.version_checksum_in_commit_timestamp(),
            set_transactions: (!set_transactions.is_empty()).then_some(set_transactions),
            domain_metadata,
            metadata: metadata.clone(),
            protocol: protocol.clone(),
            file_size_histogram: None,
            all_files: None,
        })
    }

    /// Full-snapshot fallback for CRC computation.
    ///
    /// Called when the incremental chain is broken (prev CRC missing or corrupt, or a
    /// Remove action has no size). When a pre-commit snapshot (`table_data`) is available
    /// it is updated by one version (reads only the new commit file).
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
            Ok(Some(checksum)) => {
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
        // Check table property via snapshot or commit actions.
        let write_checksum_enabled = if let Some(s) = self.table_data.as_ref() {
            s.table_properties().write_checksum_file_enabled()
        } else {
            // New table creation: check the metadata action in the commit for the property.
            self.data
                .actions
                .iter()
                .find_map(|a| match a {
                    CommitAction::Metadata(m) => {
                        let props = crate::spec::TableProperties::from(m.configuration().iter());
                        Some(props.write_checksum_file_enabled())
                    }
                    _ => None,
                })
                .unwrap_or(true) // Default: enabled for new tables.
        };
        if !write_checksum_enabled {
            debug!(
                "Skipping version checksum for version {} because delta.writeChecksumFile.enabled=false",
                self.version
            );
            return;
        }

        let checksum = match self.build_incremental_checksum(post_commit_snapshot).await {
            Some(c) => c,
            None => {
                debug!(
                    "Skipping version checksum for version {} (incremental CRC unavailable)",
                    self.version
                );
                return;
            }
        };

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
    /// The new table state after a commit, if available.
    ///
    /// `None` when the post-commit state could not be loaded (e.g. transient I/O
    /// error after the commit entry was durably written). The commit itself
    /// succeeded regardless.
    pub snapshot: Option<Arc<DeltaSnapshot>>,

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
    /// The domain metadata actions of the commit, which the catalog tracks as well.
    pub domain_metadata: Vec<crate::spec::DomainMetadata>,
    pub metrics: Metrics,
}
impl std::future::IntoFuture for PostCommit {
    type Output = DeltaResult<FinalizedCommit>;
    type IntoFuture = BoxFuture<'static, Self::Output>;

    fn into_future(self) -> Self::IntoFuture {
        let this = self;

        Box::pin(async move {
            let post_commit_operation_id = Uuid::new_v4();

            let state: Option<Arc<DeltaSnapshot>> = match DeltaSnapshot::try_new(
                this.log_store.as_ref(),
                DeltaSnapshotConfig {
                    require_files: false,
                    ..Default::default()
                },
                Some(this.version),
                None,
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

            Ok(FinalizedCommit {
                snapshot: state,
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
        StructField, StructType, TableFeature, VersionChecksum, checksum_path, commit_path,
    };

    fn test_log_store(store: Arc<dyn ObjectStore>) -> LogStoreRef {
        default_logstore(
            store.clone(),
            store,
            &Url::parse("memory:///").unwrap(),
            &StorageConfig,
        )
    }

    #[test]
    fn a_commit_has_a_line_terminator_after_every_action() {
        let actions = [
            CommitAction::Add(commit_test_add("a.parquet")),
            CommitAction::Add(commit_test_add("b.parquet")),
        ];
        let bytes = actions_to_log_bytes(&actions).unwrap();
        let lines = std::str::from_utf8(&bytes).unwrap().split_inclusive('\n');
        let lines = lines.collect::<Vec<_>>();
        assert_eq!(lines.len(), actions.len());
        assert!(lines.iter().all(|line| line.ends_with("}\n")), "{lines:?}");
    }

    #[derive(Debug)]
    enum CommitPutFault {
        Landed,
        Collision(Bytes),
        Denied,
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
                },
            ),
            CommitCase::Overwrite => (
                vec![remove, CommitAction::Add(commit_test_add("new.parquet"))],
                DeltaOperation::Write {
                    mode: SaveMode::Overwrite,
                    partition_by: None,
                    predicate: None,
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
                    Err(DeltaError::Transaction(
                        TransactionError::MaxCommitAttempts(0)
                    ))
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

    // [CREDIT]: https://github.com/delta-io/delta/blob/v4.4.1/spark/src/test/scala/org/apache/spark/sql/delta/optimize/OptimizeConflictSuite.scala#L43-L97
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
                    },
                ),
                _ => (
                    vec![CommitAction::Add(business.clone())],
                    DeltaOperation::Write {
                        mode: SaveMode::Append,
                        partition_by: None,
                        predicate: None,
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
            let compatible = case.starts_with("append-");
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
                "delete-disjoint" => vec![first.clone(), second.clone()],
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
                    validate_effective_commit_target(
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
        let base_actions = CommitData::new(
            vec![
                CommitAction::Protocol(upgrade_protocol),
                CommitAction::Metadata(upgrade_metadata),
            ],
            DeltaOperation::Write {
                mode: SaveMode::Append,
                partition_by: None,
                predicate: None,
            },
            HashMap::new(),
            OperationMetrics::default(),
            vec![],
            None,
            false,
        )
        .actions;

        let finalized_actions = finalize_attempt_actions(
            &base_actions,
            created.snapshot.as_ref(),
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
    async fn catalog_managed_tables_are_not_committed_to_the_file_system() -> DeltaResult<()> {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let log_store = test_log_store(store.clone());
        let protocol =
            crate::catalog_managed::protocol_with_catalog_managed(&Protocol::new(1, 2, None, None));
        let metadata = test_metadata([("delta.enableInCommitTimestamps", "true")]);
        let create = || {
            CommitBuilder::default()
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
                        protocol: Box::new(protocol.clone()),
                        metadata: Box::new(metadata.clone()),
                    },
                )
        };
        create().await?;
        // A concurrent creation of the same table finds version 0, and is not written as
        // version 1 of the table.
        let error = create().await.err().unwrap();
        assert!(
            error.to_string().contains("committed to the catalog"),
            "{error}"
        );
        assert!(store.head(&commit_path(1)).await.is_err());
        Ok(())
    }

    #[tokio::test]
    async fn a_file_system_commit_does_not_add_the_catalog_managed_protocol() -> DeltaResult<()> {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let log_store = test_log_store(store.clone());
        let protocol = Protocol::new(1, 2, None, None);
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
                    protocol: Box::new(protocol.clone()),
                    metadata: Box::new(metadata.clone()),
                },
            )
            .await?;
        let catalog_managed = crate::catalog_managed::protocol_with_catalog_managed(&protocol);
        let error = CommitBuilder::default()
            .with_actions(vec![CommitAction::Protocol(catalog_managed)])
            .build(
                created.snapshot.clone(),
                log_store.clone(),
                DeltaOperation::Write {
                    mode: SaveMode::Append,
                    partition_by: None,
                    predicate: None,
                },
            )
            .await
            .err()
            .unwrap();
        assert!(
            error.to_string().contains("committed to the catalog"),
            "{error}"
        );
        assert!(store.head(&commit_path(1)).await.is_err());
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
        let disabled = CommitBuilder::default()
            .with_actions(vec![CommitAction::Metadata(disabled_metadata)])
            .build(
                created.snapshot,
                log_store,
                DeltaOperation::SetTableProperties {
                    properties: HashMap::from([(
                        "delta.enableDeletionVectors".to_string(),
                        "false".to_string(),
                    )]),
                },
            )
            .await?;
        let existing_snapshot = disabled
            .snapshot
            .as_ref()
            .ok_or_else(|| DeltaError::generic("metadata update should return a snapshot"))?;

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
                Some(existing_snapshot),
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

    fn row_tracking_preserved(actions: &[Action]) -> DeltaResult<Option<Value>> {
        Ok(commit_info(actions)?
            .info
            .get("tags")
            .and_then(|tags| tags.get("delta.rowTracking.preserved"))
            .cloned())
    }

    async fn create_row_tracking_table(
        log_store: &LogStoreRef,
        configuration: &[(&str, &str)],
        adds: Vec<Add>,
    ) -> DeltaResult<FinalizedCommit> {
        let metadata = crate::schema::metadata_for_create_with_struct_type(
            StructType::try_new([StructField::not_null("id", DataType::LONG)])?,
            vec![],
            0,
            configuration
                .iter()
                .map(|(key, value)| (key.to_string(), value.to_string()))
                .collect(),
        )?;
        let protocol = crate::schema::protocol_for_metadata(&metadata)?;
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
        }
    }

    #[tokio::test]
    async fn row_tracking_commits_assign_row_ids_and_commit_versions() -> DeltaResult<()> {
        let log_store = test_log_store(Arc::new(InMemory::new()));
        let created = create_row_tracking_table(
            &log_store,
            &[("delta.enableRowTracking", "true")],
            vec![row_tracking_add("a", 3), row_tracking_add("b", 2)],
        )
        .await?;
        let actions = read_commit_actions(&log_store, 0).await;
        let protocol = actions.iter().find_map(|action| match action {
            Action::Protocol(protocol) => Some(protocol),
            _ => None,
        });
        assert!(protocol.is_some_and(|protocol| {
            protocol.has_writer_feature(&TableFeature::RowTracking)
                && protocol.has_writer_feature(&TableFeature::DomainMetadata)
        }));
        let configuration = actions.iter().find_map(|action| match action {
            Action::Metadata(metadata) => Some(metadata.configuration()),
            _ => None,
        });
        let materialized = |key: &str, prefix: &str| {
            configuration
                .and_then(|configuration| configuration.get(key))
                .is_some_and(|name| name.starts_with(prefix))
        };
        assert!(materialized(
            "delta.rowTracking.materializedRowIdColumnName",
            "_row-id-col-"
        ));
        assert!(materialized(
            "delta.rowTracking.materializedRowCommitVersionColumnName",
            "_row-commit-version-col-"
        ));
        assert_eq!(
            row_tracking_adds(&actions),
            vec![("a", Some(0), Some(0)), ("b", Some(3), Some(0))]
        );
        assert_eq!(
            row_tracking_high_water_mark(&actions).as_deref(),
            Some(r#"{"rowIdHighWaterMark":4}"#)
        );
        assert_eq!(row_tracking_preserved(&actions)?, Some("true".into()));

        let appended = CommitBuilder::default()
            .with_actions(vec![CommitAction::Add(row_tracking_add("c", 10))])
            .build(
                created.snapshot.clone(),
                log_store.clone(),
                append_operation(),
            )
            .await?;
        let actions = read_commit_actions(&log_store, 1).await;
        assert_eq!(row_tracking_adds(&actions), vec![("c", Some(5), Some(1))]);
        assert_eq!(
            row_tracking_high_water_mark(&actions).as_deref(),
            Some(r#"{"rowIdHighWaterMark":14}"#)
        );

        // A blind append that was planned on version 0 is retried on version 1, and gets
        // row IDs above the ones of the commit that won.
        CommitBuilder::default()
            .with_actions(vec![CommitAction::Add(row_tracking_add("d", 1))])
            .build(
                created.snapshot.clone(),
                log_store.clone(),
                append_operation(),
            )
            .await?;
        let actions = read_commit_actions(&log_store, 2).await;
        assert_eq!(row_tracking_adds(&actions), vec![("d", Some(15), Some(2))]);
        assert_eq!(
            row_tracking_high_water_mark(&actions).as_deref(),
            Some(r#"{"rowIdHighWaterMark":15}"#)
        );

        // A file that is committed again keeps its row tracking information, and its
        // Remove action carries it. No row ID is assigned, so the high-water mark stays.
        let snapshot = Arc::new(
            DeltaSnapshot::try_new(log_store.as_ref(), Default::default(), Some(2), None).await?,
        );
        let existing = snapshot
            .adds()
            .iter()
            .find(|add| add.path == "c")
            .cloned()
            .ok_or_else(|| DeltaError::generic("missing file c"))?;
        assert_eq!(existing.base_row_id, Some(5));
        assert_eq!(existing.default_row_commit_version, Some(1));
        CommitBuilder::default()
            .with_actions(vec![
                CommitAction::Remove(existing.clone().into_remove(1)),
                CommitAction::Add(existing.clone()),
            ])
            .build(
                Some(snapshot.clone()),
                log_store.clone(),
                DeltaOperation::Delete { predicate: None },
            )
            .await?;
        let actions = read_commit_actions(&log_store, 3).await;
        assert_eq!(row_tracking_adds(&actions), vec![("c", Some(5), Some(1))]);
        assert!(actions.iter().any(|action| matches!(
            action,
            Action::Remove(remove)
                if remove.base_row_id == Some(5) && remove.default_row_commit_version == Some(1)
        )));
        assert_eq!(row_tracking_high_water_mark(&actions), None);
        assert_eq!(row_tracking_preserved(&actions)?, Some("true".into()));

        // The rows that an update copies to a new file get fresh row IDs.
        let snapshot = Arc::new(
            DeltaSnapshot::try_new(log_store.as_ref(), Default::default(), Some(3), None).await?,
        );
        CommitBuilder::default()
            .with_actions(vec![
                CommitAction::Remove(existing.into_remove(1)),
                CommitAction::Add(row_tracking_add("e", 10)),
            ])
            .build(
                Some(snapshot),
                log_store.clone(),
                DeltaOperation::Update { predicate: None },
            )
            .await?;
        let actions = read_commit_actions(&log_store, 4).await;
        assert_eq!(row_tracking_adds(&actions), vec![("e", Some(16), Some(4))]);
        assert_eq!(
            row_tracking_high_water_mark(&actions).as_deref(),
            Some(r#"{"rowIdHighWaterMark":25}"#)
        );
        assert_eq!(row_tracking_preserved(&actions)?, Some("false".into()));

        let snapshot =
            DeltaSnapshot::try_new(log_store.as_ref(), Default::default(), Some(4), None).await?;
        assert_eq!(snapshot.row_tracking_high_water_mark()?, Some(25));
        assert!(appended.snapshot.is_some());

        // An overwrite with a predicate, such as `replaceWhere`, may copy the rows of the
        // removed files that do not match the predicate to new files, while an overwrite
        // without a predicate writes only new rows.
        for (version, predicate, preserved) in [(5, Some("id = 1"), "false"), (6, None, "true")] {
            let snapshot = Arc::new(
                DeltaSnapshot::try_new(
                    log_store.as_ref(),
                    Default::default(),
                    Some(version - 1),
                    None,
                )
                .await?,
            );
            let existing = snapshot
                .adds()
                .first()
                .cloned()
                .ok_or_else(|| DeltaError::generic("missing file"))?;
            CommitBuilder::default()
                .with_actions(vec![
                    CommitAction::Remove(existing.into_remove(1)),
                    CommitAction::Add(row_tracking_add(&format!("overwrite-{version}"), 1)),
                ])
                .build(
                    Some(snapshot),
                    log_store.clone(),
                    DeltaOperation::Write {
                        mode: SaveMode::Overwrite,
                        partition_by: None,
                        predicate: predicate.map(str::to_string),
                    },
                )
                .await?;
            let actions = read_commit_actions(&log_store, version).await;
            assert_eq!(row_tracking_preserved(&actions)?, Some(preserved.into()));
        }
        Ok(())
    }

    #[tokio::test]
    async fn row_tracking_supported_or_suspended_tables() -> DeltaResult<()> {
        // The table feature alone makes writers assign row IDs.
        let log_store = test_log_store(Arc::new(InMemory::new()));
        create_row_tracking_table(
            &log_store,
            &[("delta.feature.rowTracking", "supported")],
            vec![row_tracking_add("a", 3)],
        )
        .await?;
        let actions = read_commit_actions(&log_store, 0).await;
        assert_eq!(row_tracking_adds(&actions), vec![("a", Some(0), Some(0))]);
        assert_eq!(
            row_tracking_high_water_mark(&actions).as_deref(),
            Some(r#"{"rowIdHighWaterMark":2}"#)
        );
        assert_eq!(row_tracking_preserved(&actions)?, None);

        let log_store = test_log_store(Arc::new(InMemory::new()));
        create_row_tracking_table(
            &log_store,
            &[
                ("delta.feature.rowTracking", "supported"),
                ("delta.rowTrackingSuspended", "true"),
            ],
            vec![row_tracking_add("a", 3)],
        )
        .await?;
        let actions = read_commit_actions(&log_store, 0).await;
        assert_eq!(row_tracking_adds(&actions), vec![("a", None, None)]);
        assert_eq!(row_tracking_high_water_mark(&actions), None);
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
    async fn row_tracking_cannot_be_enabled_on_an_existing_table() -> DeltaResult<()> {
        let log_store = test_log_store(Arc::new(InMemory::new()));
        let created =
            create_row_tracking_table(&log_store, &[], vec![row_tracking_add("a", 3)]).await?;
        for configuration in [
            vec![("delta.feature.rowTracking", "supported")],
            vec![("delta.enableRowTracking", "true")],
        ] {
            let metadata = test_metadata(configuration);
            let protocol = crate::schema::protocol_for_metadata(&metadata)?;
            let result = CommitBuilder::default()
                .with_actions(vec![
                    CommitAction::Protocol(protocol),
                    CommitAction::Metadata(metadata),
                ])
                .build(
                    created.snapshot.clone(),
                    log_store.clone(),
                    DeltaOperation::SetTableProperties {
                        properties: HashMap::new(),
                    },
                )
                .await;
            assert!(
                matches!(&result, Err(DeltaError::Unsupported(message)) if message.contains("row tracking")),
                "{:?}",
                result.err()
            );
        }
        Ok(())
    }

    #[tokio::test]
    async fn row_tracking_is_enabled_by_an_overwrite_of_the_whole_table() -> DeltaResult<()> {
        // An overwrite that replaces the table definition removes every file of the table,
        // so no file is left without row IDs.
        let log_store = test_log_store(Arc::new(InMemory::new()));
        let created =
            create_row_tracking_table(&log_store, &[], vec![row_tracking_add("a", 3)]).await?;
        let snapshot = created.snapshot.as_ref().unwrap();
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
                CommitAction::Protocol(protocol),
                CommitAction::Metadata(metadata),
                CommitAction::Remove(row_tracking_add("a", 3).into_remove(0)),
                CommitAction::Add(row_tracking_add("b", 2)),
            ])
            .build(
                Some(snapshot.clone()),
                log_store.clone(),
                DeltaOperation::Write {
                    mode: SaveMode::Overwrite,
                    partition_by: None,
                    predicate: None,
                },
            )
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
    async fn row_tracking_enabled_by_an_overwrite_conflicts_with_concurrently_added_files()
    -> DeltaResult<()> {
        // The overwrite removes the files that it read, so a file that a concurrent commit
        // appended would stay in a table with row tracking enabled, without row IDs.
        let log_store = test_log_store(Arc::new(InMemory::new()));
        let created =
            create_row_tracking_table(&log_store, &[], vec![row_tracking_add("a", 3)]).await?;
        let read_snapshot = created.snapshot.clone();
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
        let result = check_catalog_managed_commit_conflicts(
            &log_store,
            snapshot,
            None,
            1,
            &overwrite_actions(Some(metadata.clone())),
            &overwrite,
        )
        .await;
        assert!(is_concurrent_append(&result), "{result:?}");

        // An overwrite that does not enable row tracking keeps its isolation.
        check_catalog_managed_commit_conflicts(
            &log_store,
            snapshot,
            None,
            1,
            &overwrite_actions(None),
            &overwrite,
        )
        .await?;

        // A commit to the file system that is not a blind append is not retried after
        // another commit wins, so it cannot keep the concurrently added file either.
        let result = CommitBuilder::default()
            .with_actions(overwrite_actions(Some(metadata)))
            .build(read_snapshot, log_store.clone(), overwrite)
            .await
            .map(|_| ());
        assert!(
            matches!(
                result,
                Err(DeltaError::Transaction(
                    TransactionError::MaxCommitAttempts(0)
                ))
            ),
            "{result:?}"
        );
        Ok(())
    }

    #[tokio::test]
    async fn row_tracking_suspended_does_not_require_the_feature() -> DeltaResult<()> {
        let log_store = test_log_store(Arc::new(InMemory::new()));
        let created = create_row_tracking_table(
            &log_store,
            &[("delta.rowTrackingSuspended", "true")],
            vec![row_tracking_add("a", 3)],
        )
        .await?;
        CommitBuilder::default()
            .with_actions(vec![CommitAction::Add(row_tracking_add("b", 1))])
            .build(created.snapshot, log_store.clone(), append_operation())
            .await?;
        let actions = read_commit_actions(&log_store, 1).await;
        assert_eq!(row_tracking_adds(&actions), vec![("b", None, None)]);
        assert_eq!(row_tracking_high_water_mark(&actions), None);
        Ok(())
    }

    #[tokio::test]
    async fn row_tracking_property_without_the_feature_is_refused() -> DeltaResult<()> {
        // As in Delta Spark, a table that sets `delta.enableRowTracking` without the
        // rowTracking feature cannot be written.
        let log_store = test_log_store(Arc::new(InMemory::new()));
        let metadata = test_metadata(vec![("delta.enableRowTracking", "true")]);
        let bytes = actions_to_log_bytes(&[
            CommitAction::Protocol(Protocol::new(1, 2, None, None)),
            CommitAction::Metadata(metadata.clone()),
            CommitAction::Add(row_tracking_add("a", 3)),
        ])
        .unwrap();
        log_store
            .write_commit_entry(0, CommitOrBytes::LogBytes(bytes), Uuid::new_v4())
            .await?;
        let snapshot = Arc::new(
            DeltaSnapshot::try_new(log_store.as_ref(), Default::default(), None, None).await?,
        );
        let is_feature_required = |result: &DeltaResult<()>| {
            matches!(
                result,
                Err(DeltaError::Transaction(
                    TransactionError::TableFeaturesRequired(TableFeature::RowTracking)
                ))
            )
        };

        let result = CommitBuilder::default()
            .with_actions(vec![CommitAction::Add(row_tracking_add("b", 1))])
            .build(
                Some(snapshot.clone()),
                log_store.clone(),
                append_operation(),
            )
            .await
            .map(|_| ());
        assert!(is_feature_required(&result), "{result:?}");

        let result = CommitBuilder::default()
            .with_actions(vec![
                CommitAction::Metadata(metadata.clone()),
                CommitAction::Remove(row_tracking_add("a", 3).into_remove(0)),
                CommitAction::Add(row_tracking_add("c", 2)),
            ])
            .build(
                Some(snapshot.clone()),
                log_store.clone(),
                DeltaOperation::Write {
                    mode: SaveMode::Overwrite,
                    partition_by: None,
                    predicate: None,
                },
            )
            .await
            .map(|_| ());
        assert!(is_feature_required(&result), "{result:?}");

        // DDL derives the protocol from the new metadata, which adds the feature, and the
        // feature cannot be enabled on an existing table.
        let new_metadata = metadata.add_config_key("foo".to_string(), "bar".to_string());
        let protocol = snapshot
            .protocol()
            .merge_upgrade_requirements(&crate::schema::protocol_for_metadata(&new_metadata)?);
        let result = CommitBuilder::default()
            .with_actions(vec![
                CommitAction::Protocol(protocol),
                CommitAction::Metadata(new_metadata),
            ])
            .build(
                Some(snapshot),
                log_store.clone(),
                DeltaOperation::SetTableProperties {
                    properties: [("foo".to_string(), "bar".to_string())].into(),
                },
            )
            .await
            .map(|_| ());
        assert!(
            matches!(&result, Err(DeltaError::Unsupported(message)) if message.contains("row tracking")),
            "{result:?}"
        );
        Ok(())
    }

    #[tokio::test]
    async fn metadata_changes_do_not_add_row_tracking_without_the_property() -> DeltaResult<()> {
        let log_store = test_log_store(Arc::new(InMemory::new()));
        let metadata = test_metadata(vec![]);
        let bytes = actions_to_log_bytes(&[
            CommitAction::Protocol(Protocol::new(1, 2, None, None)),
            CommitAction::Metadata(metadata.clone()),
            CommitAction::Add(row_tracking_add("a", 3)),
        ])
        .unwrap();
        log_store
            .write_commit_entry(0, CommitOrBytes::LogBytes(bytes), Uuid::new_v4())
            .await?;
        let snapshot = Arc::new(
            DeltaSnapshot::try_new(log_store.as_ref(), Default::default(), None, None).await?,
        );
        let new_metadata = metadata.add_config_key("foo".to_string(), "bar".to_string());
        let protocol = snapshot
            .protocol()
            .merge_upgrade_requirements(&crate::schema::protocol_for_metadata(&new_metadata)?);
        assert!(
            !protocol.has_writer_feature(&TableFeature::RowTracking),
            "{protocol:?}"
        );
        let mut actions = Vec::new();
        if &protocol != snapshot.protocol() {
            actions.push(CommitAction::Protocol(protocol));
        }
        actions.push(CommitAction::Metadata(new_metadata));
        CommitBuilder::default()
            .with_actions(actions)
            .build(
                Some(snapshot),
                log_store.clone(),
                DeltaOperation::SetTableProperties {
                    properties: [("foo".to_string(), "bar".to_string())].into(),
                },
            )
            .await?;
        Ok(())
    }

    #[tokio::test]
    async fn row_tracking_cannot_be_enabled_and_suspended() -> DeltaResult<()> {
        let log_store = test_log_store(Arc::new(InMemory::new()));
        let result = create_row_tracking_table(
            &log_store,
            &[
                ("delta.enableRowTracking", "true"),
                ("delta.rowTrackingSuspended", "true"),
            ],
            vec![row_tracking_add("a", 3)],
        )
        .await;
        let Err(error) = result else {
            return Err(DeltaError::generic("expected an error"));
        };
        assert!(error.to_string().contains("cannot both be true"), "{error}");
        Ok(())
    }

    #[tokio::test]
    async fn row_tracking_materialized_column_names_cannot_be_table_columns() -> DeltaResult<()> {
        for configuration in [
            &[
                ("delta.enableRowTracking", "true"),
                ("delta.rowTracking.materializedRowIdColumnName", "id"),
            ][..],
            &[
                ("delta.feature.rowTracking", "supported"),
                (
                    "delta.rowTracking.materializedRowCommitVersionColumnName",
                    "id",
                ),
            ][..],
        ] {
            let log_store = test_log_store(Arc::new(InMemory::new()));
            let result = create_row_tracking_table(
                &log_store,
                configuration,
                vec![row_tracking_add("a", 3)],
            )
            .await;
            let Err(error) = result else {
                return Err(DeltaError::generic("expected an error"));
            };
            assert!(
                error.to_string().contains("`id`") && error.to_string().contains("conflicts"),
                "{error}"
            );
        }

        // The names are checked again when the metadata of an existing table changes.
        let log_store = test_log_store(Arc::new(InMemory::new()));
        let created = create_row_tracking_table(
            &log_store,
            &[("delta.enableRowTracking", "true")],
            vec![row_tracking_add("a", 3)],
        )
        .await?;
        let snapshot = created
            .snapshot
            .clone()
            .ok_or_else(|| DeltaError::generic("missing snapshot"))?;
        let mut configuration = snapshot.metadata().configuration().clone();
        configuration.insert(
            "delta.rowTracking.materializedRowIdColumnName".to_string(),
            "id".to_string(),
        );
        let metadata = Metadata::try_new(
            None,
            None,
            StructType::try_new([StructField::not_null("id", DataType::LONG)])?,
            Vec::new(),
            0,
            configuration,
        )?;
        let result = CommitBuilder::default()
            .with_actions(vec![CommitAction::Metadata(metadata)])
            .build(
                created.snapshot.clone(),
                log_store.clone(),
                DeltaOperation::SetTableProperties {
                    properties: HashMap::new(),
                },
            )
            .await;
        let Err(error) = result else {
            return Err(DeltaError::generic("expected an error"));
        };
        assert!(error.to_string().contains("conflicts"), "{error}");
        Ok(())
    }

    /// Commits a REPLACE of the table with the given configuration and added files. The
    /// protocol is merged with the protocol of the replaced table.
    async fn replace_row_tracking_table(
        log_store: &LogStoreRef,
        snapshot: &Arc<DeltaSnapshot>,
        configuration: Vec<(&'static str, &'static str)>,
        removes: Vec<Add>,
        adds: Vec<Add>,
    ) -> DeltaResult<FinalizedCommit> {
        let metadata = test_metadata(configuration);
        let protocol = snapshot
            .protocol()
            .merge_upgrade_requirements(&crate::schema::protocol_for_metadata(&metadata)?);
        let mut actions = vec![
            CommitAction::Protocol(protocol.clone()),
            CommitAction::Metadata(metadata.clone()),
        ];
        actions.extend(
            removes
                .into_iter()
                .map(|add| CommitAction::Remove(add.into_remove(0))),
        );
        actions.extend(adds.into_iter().map(CommitAction::Add));
        CommitBuilder::default()
            .with_actions(actions)
            .build(
                Some(snapshot.clone()),
                log_store.clone(),
                DeltaOperation::Create {
                    mode: SaveMode::Overwrite,
                    location: "memory:///".to_string(),
                    protocol: Box::new(protocol),
                    metadata: Box::new(metadata),
                },
            )
            .await
    }

    fn row_tracking_removes(actions: &[Action]) -> Vec<(&str, Option<i64>)> {
        actions
            .iter()
            .filter_map(|action| match action {
                Action::Remove(remove) => Some((remove.path.as_str(), remove.base_row_id)),
                _ => None,
            })
            .collect()
    }

    #[tokio::test]
    async fn row_tracking_can_be_enabled_by_replacing_a_table() -> DeltaResult<()> {
        let enabled = || {
            vec![
                ("delta.enableRowTracking", "true"),
                (
                    "delta.rowTracking.materializedRowIdColumnName",
                    "_row-id-col-x",
                ),
                (
                    "delta.rowTracking.materializedRowCommitVersionColumnName",
                    "_row-commit-version-col-x",
                ),
            ]
        };
        // A REPLACE without data removes the files without row IDs and writes no domain.
        let log_store = test_log_store(Arc::new(InMemory::new()));
        let created =
            create_row_tracking_table(&log_store, &[], vec![row_tracking_add("a", 3)]).await?;
        let replaced = replace_row_tracking_table(
            &log_store,
            created.snapshot.as_ref().unwrap(),
            enabled(),
            vec![row_tracking_add("a", 3)],
            vec![],
        )
        .await?;
        let actions = read_commit_actions(&log_store, 1).await;
        assert_eq!(row_tracking_removes(&actions), vec![("a", None)]);
        assert_eq!(row_tracking_high_water_mark(&actions), None);
        let snapshot = replaced.snapshot.as_ref().unwrap();
        assert!(
            snapshot
                .protocol()
                .has_writer_feature(&TableFeature::RowTracking)
        );
        assert!(
            snapshot
                .protocol()
                .has_writer_feature(&TableFeature::DomainMetadata)
        );
        CommitBuilder::default()
            .with_actions(vec![CommitAction::Add(row_tracking_add("b", 2))])
            .build(
                Some(snapshot.clone()),
                log_store.clone(),
                append_operation(),
            )
            .await?;
        let actions = read_commit_actions(&log_store, 2).await;
        assert_eq!(row_tracking_adds(&actions), vec![("b", Some(0), Some(2))]);
        assert_eq!(
            row_tracking_high_water_mark(&actions).as_deref(),
            Some(r#"{"rowIdHighWaterMark":1}"#)
        );

        // A REPLACE with data assigns row IDs from zero in the same commit.
        let log_store = test_log_store(Arc::new(InMemory::new()));
        let created =
            create_row_tracking_table(&log_store, &[], vec![row_tracking_add("a", 3)]).await?;
        replace_row_tracking_table(
            &log_store,
            created.snapshot.as_ref().unwrap(),
            enabled(),
            vec![row_tracking_add("a", 3)],
            vec![row_tracking_add("b", 2)],
        )
        .await?;
        let actions = read_commit_actions(&log_store, 1).await;
        assert_eq!(row_tracking_adds(&actions), vec![("b", Some(0), Some(1))]);
        assert_eq!(row_tracking_removes(&actions), vec![("a", None)]);
        assert_eq!(
            row_tracking_high_water_mark(&actions).as_deref(),
            Some(r#"{"rowIdHighWaterMark":1}"#)
        );

        // A REPLACE of a table with row tracking continues the high-water mark.
        let log_store = test_log_store(Arc::new(InMemory::new()));
        let created = create_row_tracking_table(
            &log_store,
            &enabled(),
            vec![row_tracking_add("a", 3), row_tracking_add("b", 2)],
        )
        .await?;
        let tracked = |path, base_row_id| Add {
            base_row_id: Some(base_row_id),
            default_row_commit_version: Some(0),
            ..row_tracking_add(path, 3)
        };
        replace_row_tracking_table(
            &log_store,
            created.snapshot.as_ref().unwrap(),
            enabled(),
            vec![tracked("a", 0), tracked("b", 3)],
            vec![row_tracking_add("c", 3)],
        )
        .await?;
        let actions = read_commit_actions(&log_store, 1).await;
        assert_eq!(row_tracking_adds(&actions), vec![("c", Some(5), Some(1))]);
        assert_eq!(
            row_tracking_high_water_mark(&actions).as_deref(),
            Some(r#"{"rowIdHighWaterMark":7}"#)
        );
        Ok(())
    }

    #[test]
    fn row_tracking_configuration_is_retained_on_replace() -> DeltaResult<()> {
        let existing: HashMap<String, String> = [
            ("delta.enableRowTracking", "true"),
            (
                "delta.rowTracking.materializedRowIdColumnName",
                "_row-id-col-old",
            ),
            (
                "delta.rowTracking.materializedRowCommitVersionColumnName",
                "_row-commit-version-col-old",
            ),
        ]
        .into_iter()
        .map(|(key, value)| (key.to_string(), value.to_string()))
        .collect();
        let supported = crate::schema::protocol_for_metadata(&test_metadata([(
            "delta.enableRowTracking",
            "true",
        )]))?;
        let unsupported = crate::schema::protocol_for_metadata(&test_metadata([]))?;

        for (statement, expected_enabled) in [(None, "true"), (Some("false"), "false")] {
            let mut configuration = HashMap::new();
            if let Some(value) = statement {
                configuration.insert("delta.enableRowTracking".to_string(), value.to_string());
            }
            row_tracking::retain_for_replace(&supported, &existing, &mut configuration);
            row_tracking::add_materialized_column_names(&mut configuration);
            assert_eq!(
                configuration
                    .get("delta.enableRowTracking")
                    .map(String::as_str),
                Some(expected_enabled)
            );
            assert_eq!(
                configuration
                    .get("delta.rowTracking.materializedRowIdColumnName")
                    .map(String::as_str),
                Some("_row-id-col-old")
            );
            assert_eq!(
                configuration
                    .get("delta.rowTracking.materializedRowCommitVersionColumnName")
                    .map(String::as_str),
                Some("_row-commit-version-col-old")
            );
        }

        // A table without the feature has no row tracking configuration to retain.
        let mut configuration = HashMap::new();
        row_tracking::retain_for_replace(&unsupported, &existing, &mut configuration);
        assert!(configuration.is_empty());
        Ok(())
    }

    fn clustered_metadata(columns: &[&str], partition_columns: &[&str]) -> Metadata {
        Metadata::try_new(
            None,
            None,
            StructType::try_new(
                columns
                    .iter()
                    .map(|name| StructField::nullable(*name, DataType::LONG)),
            )
            .unwrap(),
            partition_columns.iter().map(|x| x.to_string()).collect(),
            0,
            HashMap::new(),
        )
        .unwrap()
    }

    fn clustered_protocol() -> Protocol {
        Protocol::new(
            1,
            7,
            None,
            Some(vec![TableFeature::Clustering, TableFeature::DomainMetadata]),
        )
    }

    /// Creates a table as an engine that clusters data does, with the clustering columns.
    async fn create_clustered_table(
        log_store: &LogStoreRef,
        clustering_columns: Option<serde_json::Value>,
    ) -> DeltaResult<FinalizedCommit> {
        let metadata = clustered_metadata(&["id", "name"], &[]);
        let protocol = clustered_protocol();
        let mut actions = vec![
            CommitAction::Protocol(protocol.clone()),
            CommitAction::Metadata(metadata.clone()),
        ];
        if let Some(clustering_columns) = clustering_columns {
            actions.push(CommitAction::DomainMetadata(DomainMetadata {
                domain: "delta.clustering".to_string(),
                configuration: serde_json::json!({ "clusteringColumns": clustering_columns })
                    .to_string(),
                removed: false,
            }));
        }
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

    fn clustering_domains(actions: &[Action]) -> Vec<serde_json::Value> {
        actions
            .iter()
            .filter_map(|action| match action {
                Action::DomainMetadata(domain) if domain.domain == "delta.clustering" => {
                    assert!(!domain.removed);
                    Some(serde_json::from_str(&domain.configuration).unwrap())
                }
                _ => None,
            })
            .collect()
    }

    fn replace_operation(metadata: &Metadata) -> DeltaOperation {
        DeltaOperation::Create {
            mode: SaveMode::Overwrite,
            location: "memory:///".to_string(),
            protocol: Box::new(clustered_protocol()),
            metadata: Box::new(metadata.clone()),
        }
    }

    /// A table with the clustering table feature can be written. The clustering columns
    /// stay as they are.
    #[tokio::test]
    async fn clustered_table_commits_keep_the_clustering_columns() -> DeltaResult<()> {
        let protocol = clustered_protocol();
        PROTOCOL.can_write_to_protocol(&protocol)?;

        for clustering_columns in [serde_json::json!([["id"]]), serde_json::json!([])] {
            let log_store = test_log_store(Arc::new(InMemory::new()));
            let created =
                create_clustered_table(&log_store, Some(clustering_columns.clone())).await?;
            let expected = serde_json::json!({ "clusteringColumns": clustering_columns });
            assert_eq!(
                clustering_domains(&read_commit_actions(&log_store, 0).await),
                vec![expected.clone()]
            );

            // An append adds files that are not clustered, and does not touch the domain.
            let appended = CommitBuilder::default()
                .with_actions(vec![CommitAction::Add(row_tracking_add("a", 3))])
                .build(
                    created.snapshot.clone(),
                    log_store.clone(),
                    append_operation(),
                )
                .await?;
            let actions = read_commit_actions(&log_store, 1).await;
            assert!(clustering_domains(&actions).is_empty());
            assert!(actions.iter().all(
                |action| !matches!(action, Action::Add(add) if add.clustering_provider.is_some())
            ));
            let snapshot = appended.snapshot.as_ref().unwrap();
            let domain = &snapshot.domain_metadata()["delta.clustering"];
            assert_eq!(
                serde_json::from_str::<serde_json::Value>(&domain.configuration)?,
                expected
            );

            // A change of the schema that keeps the clustering columns is committed.
            CommitBuilder::default()
                .with_actions(vec![CommitAction::Metadata(clustered_metadata(
                    &["id", "name", "more"],
                    &[],
                ))])
                .build(
                    Some(snapshot.clone()),
                    log_store.clone(),
                    append_operation(),
                )
                .await?;
            assert!(clustering_domains(&read_commit_actions(&log_store, 2).await).is_empty());
        }
        Ok(())
    }

    #[tokio::test]
    async fn clustered_table_commits_cannot_remove_clustering_columns_or_partition()
    -> DeltaResult<()> {
        let log_store = test_log_store(Arc::new(InMemory::new()));
        let created = create_clustered_table(&log_store, Some(serde_json::json!([["id"]]))).await?;
        let snapshot = created.snapshot.as_ref().unwrap();
        let commit = |metadata: Metadata, operation: DeltaOperation| {
            CommitBuilder::default()
                .with_actions(vec![CommitAction::Metadata(metadata)])
                .build(Some(snapshot.clone()), log_store.clone(), operation)
        };

        // A commit that is not a replacement of the table keeps the clustering columns.
        let without_id = clustered_metadata(&["name"], &[]);
        let Err(error) = commit(without_id.clone(), append_operation()).await else {
            return Err(DeltaError::generic("expected an error"));
        };
        assert!(
            matches!(&error, DeltaError::Unsupported(message)
                if message.contains("clustering columns (id)")),
            "{error:?}"
        );

        // No commit partitions a clustered table.
        let partitioned = clustered_metadata(&["id", "name"], &["name"]);
        for operation in [append_operation(), replace_operation(&partitioned)] {
            let Err(error) = commit(partitioned.clone(), operation).await else {
                return Err(DeltaError::generic("expected an error"));
            };
            assert!(
                matches!(&error, DeltaError::Unsupported(message)
                    if message.contains("cannot be partitioned")),
                "{error:?}"
            );
        }

        // A `REPLACE TABLE` without `CLUSTER BY` always resets `delta.clustering` to empty
        // clustering columns, even when the replacement schema still has the previous column.
        commit(
            clustered_metadata(&["id", "other"], &[]),
            replace_operation(&without_id),
        )
        .await?;
        assert_eq!(
            clustering_domains(&read_commit_actions(&log_store, 1).await),
            vec![serde_json::json!({"clusteringColumns": []})]
        );
        let mut snapshot = snapshot.as_ref().clone();
        snapshot.update(log_store.as_ref(), Some(1)).await?;
        let replaced = CommitBuilder::default()
            .with_actions(vec![CommitAction::Metadata(without_id.clone())])
            .build(
                Some(Arc::new(snapshot)),
                log_store.clone(),
                replace_operation(&without_id),
            )
            .await?;
        assert_eq!(
            clustering_domains(&read_commit_actions(&log_store, 2).await),
            vec![serde_json::json!({"clusteringColumns": []})]
        );
        let snapshot = replaced.snapshot.as_ref().unwrap();
        assert_eq!(
            snapshot.domain_metadata()["delta.clustering"].configuration,
            r#"{"clusteringColumns":[]}"#
        );
        Ok(())
    }

    #[tokio::test]
    async fn duplicate_domain_metadata_actions_in_one_commit_are_rejected() -> DeltaResult<()> {
        let log_store = test_log_store(Arc::new(InMemory::new()));
        let protocol = Protocol::new(1, 7, None, Some(vec![TableFeature::DomainMetadata]));
        let metadata = clustered_metadata(&["id"], &[]);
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
    async fn a_table_that_becomes_clustered_has_the_clustering_domain() -> DeltaResult<()> {
        // A table that is created with the table feature has no clustering columns.
        let log_store = test_log_store(Arc::new(InMemory::new()));
        create_clustered_table(&log_store, None).await?;
        assert_eq!(
            clustering_domains(&read_commit_actions(&log_store, 0).await),
            vec![serde_json::json!({"clusteringColumns": []})]
        );

        // The table feature is not enabled on an existing table.
        let log_store = test_log_store(Arc::new(InMemory::new()));
        let created = create_row_tracking_table(&log_store, &[], vec![]).await?;
        let protocol = created
            .snapshot
            .as_ref()
            .unwrap()
            .protocol()
            .merge_upgrade_requirements(&clustered_protocol());
        let result = CommitBuilder::default()
            .with_actions(vec![CommitAction::Protocol(protocol)])
            .build(created.snapshot.clone(), log_store, append_operation())
            .await;
        assert!(
            matches!(&result, Err(DeltaError::Unsupported(message))
                if message.contains("Enabling the clustering table feature")),
            "{:?}",
            result.err()
        );
        Ok(())
    }

    #[tokio::test]
    async fn filesystem_commit_checks_row_tracking_concurrent_file_additions() -> DeltaResult<()> {
        let log_store = test_log_store(Arc::new(InMemory::new()));
        let plain_protocol = Protocol::new(1, 2, None, None);
        let plain_metadata = Metadata::try_new(
            None,
            None,
            StructType::try_new([StructField::nullable("id", DataType::LONG)])?,
            vec![],
            0,
            HashMap::new(),
        )?;
        let created = CommitBuilder::default()
            .with_actions(vec![
                CommitAction::Protocol(plain_protocol.clone()),
                CommitAction::Metadata(plain_metadata.clone()),
            ])
            .build(
                None,
                log_store.clone(),
                DeltaOperation::Create {
                    mode: SaveMode::ErrorIfExists,
                    location: log_store.root_uri(),
                    protocol: Box::new(plain_protocol),
                    metadata: Box::new(plain_metadata.clone()),
                },
            )
            .await?;
        let v0_snapshot = created
            .snapshot
            .ok_or_else(|| DeltaError::generic("expected v0 snapshot"))?;

        // Concurrent commit v1 adds a file without CommitInfo and with data_change = false,
        // which ConflictChecker alone downgrades to SnapshotIsolation.
        let mut concurrent_add = row_tracking_add("concurrent.parquet", 2);
        concurrent_add.data_change = false;
        let v1_bytes = actions_to_log_bytes(&[CommitAction::Add(concurrent_add)])?;
        log_store
            .write_commit_entry(1, CommitOrBytes::LogBytes(v1_bytes), Uuid::new_v4())
            .await?;

        // A retryable filesystem commit attempting to enable rowTracking from v0 must fail
        // with ConcurrentAppend from row_tracking::check_files_added_concurrently.
        let rt_protocol = Protocol::new(
            1,
            7,
            None,
            Some(vec![
                TableFeature::RowTracking,
                TableFeature::DomainMetadata,
            ]),
        );
        let mut rt_config =
            HashMap::from([("delta.enableRowTracking".to_string(), "true".to_string())]);
        row_tracking::add_materialized_column_names(&mut rt_config);
        let rt_metadata = plain_metadata.with_configuration(rt_config);
        let err = CommitBuilder::default()
            .with_actions(vec![
                CommitAction::Protocol(rt_protocol),
                CommitAction::Metadata(rt_metadata),
            ])
            .build(
                Some(v0_snapshot),
                log_store,
                DeltaOperation::Optimize { predicate: None },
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
        let created = CommitBuilder::default()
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
        let v0_snapshot = created
            .snapshot
            .ok_or_else(|| DeltaError::generic("expected v0 snapshot"))?;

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
        // catalog-managed conflict checking.
        let mut enabled_config =
            HashMap::from([("delta.enableRowTracking".to_string(), "true".to_string())]);
        row_tracking::add_materialized_column_names(&mut enabled_config);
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
            None,
            1,
            &replace_actions,
            &replace_op,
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

        // On filesystem commits, non-blind-append REPLACE TABLE is not retried after v1 wins,
        // so it also cannot keep the concurrently added file without row IDs.
        let fs_err = CommitBuilder::default()
            .with_actions(replace_actions)
            .build(Some(v0_snapshot), log_store, replace_op)
            .await
            .err()
            .ok_or_else(|| DeltaError::generic("expected MaxCommitAttempts(0) error"))?;
        assert!(
            matches!(
                fs_err,
                DeltaError::Transaction(TransactionError::MaxCommitAttempts(0))
            ),
            "{fs_err:?}"
        );
        Ok(())
    }

    #[tokio::test]
    async fn filesystem_commit_rejects_concurrent_clustering_domain_metadata_conflict()
    -> DeltaResult<()> {
        let log_store = test_log_store(Arc::new(InMemory::new()));
        let protocol = Protocol::new(
            1,
            7,
            None,
            Some(vec![TableFeature::Clustering, TableFeature::DomainMetadata]),
        );
        let metadata = Metadata::try_new(
            None,
            None,
            StructType::try_new([
                StructField::nullable("id", DataType::LONG),
                StructField::nullable("region", DataType::STRING),
            ])?,
            vec![],
            0,
            HashMap::new(),
        )?;
        let created = CommitBuilder::default()
            .with_actions(vec![
                CommitAction::Protocol(protocol.clone()),
                CommitAction::Metadata(metadata.clone()),
                CommitAction::DomainMetadata(DomainMetadata {
                    domain: clustering::CLUSTERING_DOMAIN.to_string(),
                    configuration: r#"{"clusteringColumns":[["id"]]}"#.to_string(),
                    removed: false,
                }),
            ])
            .build(
                None,
                log_store.clone(),
                DeltaOperation::Create {
                    mode: SaveMode::ErrorIfExists,
                    location: log_store.root_uri(),
                    protocol: Box::new(protocol.clone()),
                    metadata: Box::new(metadata.clone()),
                },
            )
            .await?;
        let v0_snapshot = created
            .snapshot
            .ok_or_else(|| DeltaError::generic("expected v0 snapshot"))?;

        // Concurrent commit v1 updates delta.clustering to include `region`.
        let v1_bytes = actions_to_log_bytes(&[CommitAction::DomainMetadata(DomainMetadata {
            domain: clustering::CLUSTERING_DOMAIN.to_string(),
            configuration: r#"{"clusteringColumns":[["id"],["region"]]}"#.to_string(),
            removed: false,
        })])?;
        log_store
            .write_commit_entry(1, CommitOrBytes::LogBytes(v1_bytes), Uuid::new_v4())
            .await?;

        // Retrying INSERT adding a file computed against v0's clustering columns must fail.
        let insert_err = CommitBuilder::default()
            .with_actions(vec![CommitAction::Add(row_tracking_add(
                "part-0.parquet",
                2,
            ))])
            .build(
                Some(v0_snapshot.clone()),
                log_store.clone(),
                DeltaOperation::Write {
                    mode: SaveMode::Append,
                    partition_by: None,
                    predicate: None,
                },
            )
            .await
            .err()
            .ok_or_else(|| DeltaError::generic("expected ConcurrentDomainMetadata on INSERT"))?;
        assert!(
            matches!(
                insert_err,
                DeltaError::Transaction(TransactionError::CommitConflict(
                    CommitConflictError::ConcurrentDomainMetadata(ref domain)
                )) if domain == clustering::CLUSTERING_DOMAIN
            ),
            "{insert_err:?}"
        );

        // Empty REPLACE TABLE emitting delta.clustering in finalize_clustering must fail with
        // ConcurrentDomainMetadata during catalog-managed conflict checking.
        let replace_actions = vec![CommitAction::Metadata(metadata.clone())];
        let replace_op = DeltaOperation::Create {
            mode: SaveMode::Overwrite,
            location: "memory:///".to_string(),
            protocol: Box::new(protocol),
            metadata: Box::new(metadata),
        };
        let replace_err = check_catalog_managed_commit_conflicts(
            &log_store,
            &v0_snapshot,
            None,
            1,
            &replace_actions,
            &replace_op,
        )
        .await
        .err()
        .ok_or_else(|| DeltaError::generic("expected ConcurrentDomainMetadata on REPLACE TABLE"))?;
        assert!(
            matches!(
                replace_err,
                DeltaError::Transaction(TransactionError::CommitConflict(
                    CommitConflictError::ConcurrentDomainMetadata(ref domain)
                )) if domain == clustering::CLUSTERING_DOMAIN
            ),
            "{replace_err:?}"
        );

        // On filesystem commits, non-blind-append REPLACE TABLE is not retried after v1 wins.
        let fs_replace_err = CommitBuilder::default()
            .with_actions(replace_actions)
            .build(Some(v0_snapshot), log_store, replace_op)
            .await
            .err()
            .ok_or_else(|| DeltaError::generic("expected MaxCommitAttempts(0) on REPLACE TABLE"))?;
        assert!(
            matches!(
                fs_replace_err,
                DeltaError::Transaction(TransactionError::MaxCommitAttempts(0))
            ),
            "{fs_replace_err:?}"
        );
        Ok(())
    }

    #[tokio::test]
    async fn domain_metadata_enabled_table_with_empty_domains_writes_empty_array_and_uses_crc_fast_path()
    -> DeltaResult<()> {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let log_store = test_log_store(store.clone());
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

        let v0_crc_bytes = store.get(&checksum_path(0)).await?.bytes().await?;
        let v0_crc_json: Value = serde_json::from_slice(&v0_crc_bytes)?;
        assert_eq!(
            v0_crc_json.get("domainMetadata"),
            Some(&serde_json::json!([]))
        );
        let v0_crc: VersionChecksum = serde_json::from_slice(&v0_crc_bytes)?;
        assert_eq!(v0_crc.domain_metadata, Some(vec![]));

        // Append at v1 without any domainMetadata actions; v1.crc must retain `"domainMetadata": []`.
        CommitBuilder::default()
            .with_actions(vec![CommitAction::Add(row_tracking_add("a.parquet", 2))])
            .build(created.snapshot, log_store.clone(), append_operation())
            .await?;
        let v1_crc_bytes = store.get(&checksum_path(1)).await?.bytes().await?;
        let v1_crc_json: Value = serde_json::from_slice(&v1_crc_bytes)?;
        assert_eq!(
            v1_crc_json.get("domainMetadata"),
            Some(&serde_json::json!([]))
        );

        // Delete the commit JSON files so only v1.crc remains; the .crc fast path must still load
        // cleanly because `"domainMetadata": []` proves the live domain set is genuinely empty.
        store.delete(&commit_path(0)).await?;
        store.delete(&commit_path(1)).await?;
        let fast = DeltaSnapshot::try_new(
            log_store.as_ref(),
            DeltaSnapshotConfig {
                require_files: false,
                ..Default::default()
            },
            Some(1),
            None,
        )
        .await?;
        assert_eq!(fast.version(), 1);
        assert!(fast.domain_metadata().is_empty());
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
            num_metadata: 1,
            num_protocol: 1,
            in_commit_timestamp_opt: None,
            set_transactions: None,
            domain_metadata: None,
            metadata: metadata.clone(),
            protocol: protocol.clone(),
            file_size_histogram: None,
            all_files: None,
        };
        store
            .put(&checksum_path(0), serde_json::to_vec(&v0_crc)?.into())
            .await?;

        let post_commit = PostCommit {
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

    #[test]
    fn self_reading_append_is_not_classified_as_blind_append() {
        let actions = vec![CommitAction::Add(commit_test_add("part-0.parquet"))];
        let op = append_operation();

        assert!(CommitData::is_blind_append(&actions, &op, false));
        assert!(!CommitData::is_blind_append(&actions, &op, true));

        let blind = CommitData::new(
            actions.clone(),
            op.clone(),
            HashMap::new(),
            OperationMetrics::default(),
            vec![],
            None,
            false,
        );
        assert_eq!(
            blind.commit_info().and_then(|info| info.is_blind_append),
            Some(true)
        );

        let self_reading = CommitData::new(
            actions,
            op,
            HashMap::new(),
            OperationMetrics::default(),
            vec![],
            None,
            true,
        );
        assert_eq!(
            self_reading
                .commit_info()
                .and_then(|info| info.is_blind_append),
            Some(false)
        );
    }
}
