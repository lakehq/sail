// SPDX-License-Identifier: Apache-2.0
// SPDX-FileComment: Credit: https://github.com/delta-io/delta-rs/blob/1f0b4d0965a85400c1effc6e9b4c7ebbb6795978/crates/core/src/kernel/transaction/conflict_checker.rs
// SPDX-FileAttributionText: License: https://github.com/delta-io/delta-rs/blob/5575ad16bf641420404611d65f4ad7626e9acb16/LICENSE.txt
// SPDX-FileCopyrightText: Copyright (2020) QP Hou and a number of other contributors.
// SPDX-FileCopyrightText: Portions Copyright (2025-2026) LakeSail, Inc.
// SPDX-FileContributor: Modified by LakeSail, Inc. in 2025-2026

//! Optimistic concurrency conflict detection for Delta Lake transactions.

use std::collections::{HashMap, HashSet};

use bytes::Bytes;
use datafusion::common::ScalarValue;
use datafusion::logical_expr::Expr;

use super::clustering::{self, ClusteringCommitPlan};
use super::effective_protocol_and_metadata_for_commit;
use crate::delta_log::{LogStore, get_actions};
use crate::spec::{
    Action, Add, CLUSTERING_DOMAIN_NAME, CommitAction, CommitConflictError, CommitInfo, DeltaError,
    DeltaOperation, DeltaResult, ExistingClusteringContext, IsolationLevel, LogicalFileKey,
    Protocol, Remove, SaveMode, TableFeature, Transaction, logical_file_key,
};
use crate::table::DeltaSnapshot;
use crate::transaction::PROTOCOL;
use crate::transaction::partition_predicate::{
    any_add_matches_partition_expr, any_add_matches_partition_keys,
    any_remove_matches_partition_expr, extract_partition_predicate,
    read_files_matching_partition_expr, read_files_matching_partition_keys,
};

/// Describes what subset of table data a transaction read, used for optimistic
/// concurrency conflict detection.
#[derive(Debug, Clone, Default)]
pub enum CommitReadScope {
    /// Transaction did not read table data (e.g., blind append, metadata-only DDL, VACUUM).
    #[default]
    None,
    /// Transaction read the entire table (e.g., full overwrite, TRUNCATE, RESTORE,
    /// unpredicated DELETE/UPDATE/MERGE, ADD CONSTRAINT).
    WholeTable,
    /// Transaction read files matching a SQL predicate (enables partition-level concurrency).
    Predicate(String),
    /// Transaction read/overwrote a specific set of partition keys (e.g., dynamic partition overwrite).
    PartitionKeys(HashSet<Vec<ScalarValue>>),
    /// Transaction read a specific set of logical files (e.g., OPTIMIZE).
    Files(HashSet<LogicalFileKey>),
}

impl CommitReadScope {
    /// Infer the default read scope from the transaction's actions and operation.
    pub fn infer(
        actions: &[CommitAction],
        operation: &DeltaOperation,
        reads_target_table: bool,
    ) -> Self {
        if crate::transaction::CommitData::is_blind_append(actions, operation, reads_target_table) {
            return Self::None;
        }
        match operation {
            DeltaOperation::Create {
                mode: SaveMode::Overwrite,
                ..
            } => Self::WholeTable,
            DeltaOperation::Create { .. }
            | DeltaOperation::EnableRowTracking { .. }
            | DeltaOperation::RowTrackingBackfill { .. }
            | DeltaOperation::SetTableProperties { .. }
            | DeltaOperation::UnsetTableProperties { .. }
            | DeltaOperation::AddColumns { .. }
            | DeltaOperation::DropColumns { .. }
            | DeltaOperation::RenameColumn { .. }
            | DeltaOperation::ReplaceColumns { .. }
            | DeltaOperation::AlterColumn { .. }
            | DeltaOperation::DropConstraint { .. }
            | DeltaOperation::VacuumStart { .. }
            | DeltaOperation::VacuumEnd {}
            | DeltaOperation::FileSystemCheck {} => Self::None,
            DeltaOperation::Optimize { .. } | DeltaOperation::Reorg { .. } => {
                let files = actions
                    .iter()
                    .filter_map(|action| match action {
                        CommitAction::Remove(remove) => Some(logical_file_key(
                            &remove.path,
                            remove.deletion_vector.as_ref(),
                        )),
                        _ => None,
                    })
                    .collect();
                Self::Files(files)
            }
            DeltaOperation::Write { .. } if reads_target_table => Self::WholeTable,
            DeltaOperation::Write {
                mode: SaveMode::Append | SaveMode::Ignore | SaveMode::ErrorIfExists,
                predicate: None,
                ..
            } => Self::None,
            _ if operation.read_whole_table() => Self::WholeTable,
            _ => match operation.read_predicate() {
                Some(predicate) => Self::Predicate(predicate),
                None => Self::WholeTable,
            },
        }
    }
}

/// Summary of an already-committed winning version against which we check conflicts.
#[derive(Debug)]
pub(crate) struct WinningCommitSummary {
    pub actions: Vec<Action>,
    pub commit_info: Option<CommitInfo>,
}

impl WinningCommitSummary {
    pub async fn try_new(
        log_store: &dyn LogStore,
        read_version: i64,
        winning_commit_version: i64,
    ) -> DeltaResult<Self> {
        // NOTE using assert, since a wrong version would right now mean a bug in our code.
        assert_eq!(winning_commit_version, read_version + 1);

        let commit_log_bytes = log_store.read_commit_entry(winning_commit_version).await?;
        match commit_log_bytes {
            Some(bytes) => Self::try_from_bytes(winning_commit_version, &bytes),
            None => Err(DeltaError::MissingVersion),
        }
    }

    /// Creates the summary from the content of the commit file of the winning commit.
    pub fn try_from_bytes(winning_commit_version: i64, bytes: &Bytes) -> DeltaResult<Self> {
        let actions = get_actions(winning_commit_version, bytes)?;
        let commit_info = actions.iter().find_map(|action| match action {
            Action::CommitInfo(info) => Some(info.clone()),
            _ => None,
        });

        Ok(Self {
            actions,
            commit_info,
        })
    }

    pub fn has_metadata_updates(&self) -> bool {
        self.actions
            .iter()
            .any(|action| matches!(action, Action::Metadata(_)))
    }

    pub fn app_level_transactions(&self) -> impl Iterator<Item = &str> + '_ {
        self.actions.iter().filter_map(|action| match action {
            Action::Txn(txn) => Some(txn.app_id.as_str()),
            _ => None,
        })
    }

    pub fn protocols(&self) -> impl Iterator<Item = &Protocol> + '_ {
        self.actions.iter().filter_map(|action| match action {
            Action::Protocol(protocol) => Some(protocol),
            _ => None,
        })
    }

    pub fn domain_metadata_domains(&self) -> impl Iterator<Item = &str> + '_ {
        self.actions.iter().filter_map(|action| match action {
            Action::DomainMetadata(domain_metadata) => Some(domain_metadata.domain.as_str()),
            _ => None,
        })
    }

    pub fn removed_files(&self) -> impl Iterator<Item = &Remove> + '_ {
        self.actions.iter().filter_map(|action| match action {
            Action::Remove(remove) => Some(remove),
            _ => None,
        })
    }

    pub fn added_files(&self) -> Vec<Add> {
        self.actions
            .iter()
            .filter_map(|action| match action {
                Action::Add(add) => Some(add.clone()),
                _ => None,
            })
            .collect()
    }

    pub fn is_blind_append(&self) -> bool {
        self.commit_info
            .as_ref()
            .and_then(|info| info.is_blind_append)
            .unwrap_or(false)
    }

    pub fn is_identity_only_metadata_update(&self) -> bool {
        self.commit_info
            .as_ref()
            .and_then(|info| info.tags.as_ref())
            .and_then(|tags| tags.get(super::IDENTITY_COMMITINFO_TAG))
            .is_some_and(|value| value.eq_ignore_ascii_case("true"))
    }
}

/// Pre-resolved read scope compiled once per transaction before checking one or more
/// intervening winning commits.
enum ResolvedReadScope<'a> {
    None,
    WholeTable,
    Files(&'a HashSet<LogicalFileKey>),
    PartitionExpr {
        expr: Expr,
        read_files: Option<HashSet<LogicalFileKey>>,
    },
    PartitionKeys {
        keys: &'a HashSet<Vec<ScalarValue>>,
        read_files: Option<HashSet<LogicalFileKey>>,
    },
}

impl<'a> ResolvedReadScope<'a> {
    fn resolve(read_snapshot: &DeltaSnapshot, scope: &'a CommitReadScope) -> Self {
        match scope {
            CommitReadScope::None => Self::None,
            CommitReadScope::WholeTable => Self::WholeTable,
            CommitReadScope::Files(files) => Self::Files(files),
            CommitReadScope::Predicate(predicate_sql) => {
                match extract_partition_predicate(read_snapshot, predicate_sql) {
                    Some(expr) => {
                        let read_files = read_snapshot
                            .load_config()
                            .require_files
                            .then(|| read_files_matching_partition_expr(read_snapshot, &expr));
                        Self::PartitionExpr { expr, read_files }
                    }
                    // Conservatively treat unpartitioned tables or unprunable predicates as WholeTable.
                    None => Self::WholeTable,
                }
            }
            CommitReadScope::PartitionKeys(keys) => {
                let read_files = read_snapshot
                    .load_config()
                    .require_files
                    .then(|| read_files_matching_partition_keys(read_snapshot, keys));
                Self::PartitionKeys { keys, read_files }
            }
        }
    }
}

/// Precompiled conflict checker for a transaction.
///
/// Precomputes the transaction's effective isolation level, partition predicate, read-file set,
/// deleted-file set, app-transaction dependencies, and domain-metadata domains once so checking
/// across multiple intervening commits avoids redundant SQL parsing, snapshot scans, and allocations.
pub(crate) struct PreparedConflictChecker<'a> {
    read_snapshot: &'a DeltaSnapshot,
    actions: &'a [CommitAction],
    operation: Option<&'a DeltaOperation>,
    isolation_level: IsolationLevel,
    metadata_changed: bool,
    has_protocol_action: bool,
    read_app_ids: HashSet<&'a str>,
    txn_domains: HashSet<&'a str>,
    txn_deleted_files: HashMap<LogicalFileKey, &'a Remove>,
    resolved_scope: ResolvedReadScope<'a>,
}

impl<'a> PreparedConflictChecker<'a> {
    pub fn new(
        read_snapshot: &'a DeltaSnapshot,
        actions: &'a [CommitAction],
        read_scope: &'a CommitReadScope,
        operation: Option<&'a DeltaOperation>,
    ) -> Self {
        let table_isolation_level =
            effective_protocol_and_metadata_for_commit(actions, Some(read_snapshot))
                .map(|(_, metadata)| {
                    crate::spec::TableProperties::from(metadata.configuration().iter())
                        .isolation_level()
                })
                .unwrap_or_else(|| read_snapshot.table_properties().isolation_level());
        let isolation_level = operation
            .map(|op| effective_isolation_level(actions, op, table_isolation_level))
            .unwrap_or(table_isolation_level);

        let mut metadata_changed = false;
        let mut has_protocol_action = false;
        let mut read_app_ids = HashSet::new();
        let mut txn_domains = HashSet::new();
        let mut txn_deleted_files = HashMap::new();

        for action in actions {
            match action {
                CommitAction::Metadata(_) => metadata_changed = true,
                CommitAction::Protocol(_) => has_protocol_action = true,
                CommitAction::Txn(Transaction { app_id, .. }) => {
                    read_app_ids.insert(app_id.as_str());
                }
                CommitAction::DomainMetadata(dm) => {
                    txn_domains.insert(dm.domain.as_str());
                }
                CommitAction::Remove(remove) => {
                    txn_deleted_files.insert(
                        logical_file_key(&remove.path, remove.deletion_vector.as_ref()),
                        remove,
                    );
                }
                CommitAction::CommitInfo(_) | CommitAction::Add(_) | CommitAction::Cdc(_) => {}
            }
        }

        let resolved_scope = ResolvedReadScope::resolve(read_snapshot, read_scope);

        Self {
            read_snapshot,
            actions,
            operation,
            isolation_level,
            metadata_changed,
            has_protocol_action,
            read_app_ids,
            txn_domains,
            txn_deleted_files,
            resolved_scope,
        }
    }

    /// Check conflicts of this transaction against a single winning commit.
    pub fn check_winning_commit(
        &self,
        winning: &WinningCommitSummary,
    ) -> Result<(), CommitConflictError> {
        self.check_protocol_compatibility(winning)?;
        self.check_no_metadata_updates(winning)?;
        self.check_no_domain_metadata_conflicts(winning)?;
        self.check_app_transaction_conflicts(winning)?;
        self.check_added_files(winning)?;
        self.check_deleted_read_files(winning)?;
        self.check_deleted_deleted_files(winning)?;
        Ok(())
    }

    // Blind appends acquire fresh IDs from the rebased snapshot in
    // finalize_attempt. A writer that read old rows cannot do the same.
    fn can_rebase_append(&self) -> bool {
        matches!(self.resolved_scope, ResolvedReadScope::None)
            && self.actions.iter().any(|action| {
                matches!(action, CommitAction::CommitInfo(info) if info.is_blind_append == Some(true))
            })
    }

    fn check_protocol_compatibility(
        &self,
        winning: &WinningCommitSummary,
    ) -> Result<(), CommitConflictError> {
        let read_protocol = self.read_snapshot.protocol();
        for p in winning.protocols() {
            if let Err(err) = PROTOCOL.can_write_to_protocol(p) {
                return Err(CommitConflictError::ProtocolChanged(err.to_string()));
            }
            if self.can_rebase_append()
                && super::row_tracking::is_backfill_upgrade(read_protocol, p)
            {
                continue;
            }
            let (win_read, curr_read) =
                (p.min_reader_version(), read_protocol.min_reader_version());
            let (win_write, curr_write) =
                (p.min_writer_version(), read_protocol.min_writer_version());
            if curr_read < win_read || curr_write < win_write {
                return Err(CommitConflictError::ProtocolChanged(format!(
                    "required read/write {win_read}/{win_write}, current read/write {curr_read}/{curr_write}"
                )));
            }
            if self.has_protocol_action || p != read_protocol {
                return Err(CommitConflictError::ProtocolChanged(
                    "protocol changed".into(),
                ));
            }
        }
        Ok(())
    }

    fn check_no_metadata_updates(
        &self,
        winning: &WinningCommitSummary,
    ) -> Result<(), CommitConflictError> {
        if winning.has_metadata_updates() {
            // Match Delta Spark ConflictChecker.checkNoMetadataUpdates: a winning commit that
            // only updates IDENTITY high water marks does not conflict with a concurrent
            // transaction that performs no metadata update.
            let tolerate_identity_only =
                winning.is_identity_only_metadata_update() && !self.metadata_changed;
            let tolerate_enablement = self.can_rebase_append()
                && winning.actions.iter().all(|action| match action {
                    Action::Metadata(metadata) => super::row_tracking::is_enablement_only(
                        self.read_snapshot.metadata(),
                        metadata,
                    ),
                    _ => true,
                });
            if !tolerate_identity_only && !tolerate_enablement {
                return Err(CommitConflictError::MetadataChanged);
            }
        }
        Ok(())
    }

    fn check_no_domain_metadata_conflicts(
        &self,
        winning: &WinningCommitSummary,
    ) -> Result<(), CommitConflictError> {
        let mut winning_has_clustering = false;
        for domain in winning.domain_metadata_domains() {
            if self.txn_domains.contains(domain) {
                return Err(CommitConflictError::ConcurrentDomainMetadata(
                    domain.to_owned(),
                ));
            }
            if domain == CLUSTERING_DOMAIN_NAME {
                winning_has_clustering = true;
            }
        }

        if winning_has_clustering {
            self.check_clustering_domain_metadata_conflict(winning)?;
        }

        Ok(())
    }

    fn check_clustering_domain_metadata_conflict(
        &self,
        winning: &WinningCommitSummary,
    ) -> Result<(), CommitConflictError> {
        let read_snapshot = self.read_snapshot;
        let Some((protocol, metadata)) =
            effective_protocol_and_metadata_for_commit(self.actions, Some(read_snapshot))
        else {
            return Ok(());
        };
        let is_clustered = read_snapshot
            .protocol()
            .supports_writer_feature(&TableFeature::Clustering)
            || protocol.supports_writer_feature(&TableFeature::Clustering);
        let local_adds_files_to_clustered_table = is_clustered
            && self
                .actions
                .iter()
                .any(|action| matches!(action, CommitAction::Add(_)));
        if local_adds_files_to_clustered_table {
            return Err(CommitConflictError::ConcurrentDomainMetadata(
                CLUSTERING_DOMAIN_NAME.to_string(),
            ));
        }

        let Some(operation) = self.operation else {
            return Ok(());
        };
        if is_clustered && matches!(operation, DeltaOperation::Create { .. }) {
            return Err(CommitConflictError::ConcurrentDomainMetadata(
                CLUSTERING_DOMAIN_NAME.to_string(),
            ));
        }
        let Ok(schema) = metadata.parse_schema() else {
            return Err(CommitConflictError::ConcurrentDomainMetadata(
                CLUSTERING_DOMAIN_NAME.to_string(),
            ));
        };
        let existing_schema = read_snapshot.metadata().parse_schema().ok();
        let existing_mode = read_snapshot.effective_column_mapping_mode();
        let check_plan = |ctx: &ExistingClusteringContext<'_>| {
            if matches!(
                clustering::plan_clustering_commit(
                    Some(ctx),
                    self.actions,
                    protocol,
                    metadata,
                    &schema,
                    operation,
                ),
                Ok(ClusteringCommitPlan::KeepExisting)
            ) {
                Ok(())
            } else {
                Err(CommitConflictError::ConcurrentDomainMetadata(
                    CLUSTERING_DOMAIN_NAME.to_string(),
                ))
            }
        };

        let read_ctx = ExistingClusteringContext {
            protocol: read_snapshot.protocol(),
            domain_metadata: read_snapshot.domain_metadata(),
            schema: existing_schema.as_ref().map(|s| (s, existing_mode)),
        };
        check_plan(&read_ctx)?;

        let mut post_winning_domains = read_snapshot.domain_metadata().clone();
        for action in &winning.actions {
            if let Action::DomainMetadata(domain) = action
                && domain.domain == CLUSTERING_DOMAIN_NAME
            {
                if domain.removed {
                    post_winning_domains.remove(&domain.domain);
                } else {
                    post_winning_domains.insert(domain.domain.clone(), domain.clone());
                }
            }
        }
        let winning_protocol = winning
            .protocols()
            .last()
            .unwrap_or_else(|| read_snapshot.protocol());
        let winning_ctx = ExistingClusteringContext {
            protocol: winning_protocol,
            domain_metadata: &post_winning_domains,
            schema: existing_schema.as_ref().map(|s| (s, existing_mode)),
        };
        check_plan(&winning_ctx)
    }

    fn check_app_transaction_conflicts(
        &self,
        winning: &WinningCommitSummary,
    ) -> Result<(), CommitConflictError> {
        if self.read_app_ids.is_empty() {
            return Ok(());
        }
        if winning
            .app_level_transactions()
            .any(|app_id| self.read_app_ids.contains(app_id))
        {
            Err(CommitConflictError::ConcurrentTransaction)
        } else {
            Ok(())
        }
    }

    fn check_added_files(&self, winning: &WinningCommitSummary) -> Result<(), CommitConflictError> {
        // A concurrent add invalidates whole-table validation of a new CHECK constraint,
        // the statistics required for new clustering columns, or a whole-table ALTER COLUMN
        // scan (such as SYNC IDENTITY), even under SnapshotIsolation.
        let sets_nonempty_clustering_columns = matches!(
            self.operation,
            Some(DeltaOperation::ClusterBy {
                new_clustering_columns,
                ..
            }) if !new_clustering_columns.is_empty()
        )
            || super::clustering::clustering_columns_from_actions(self.actions)
                .map_err(|source| CommitConflictError::CorruptedState {
                    source: Box::new(source),
                })?
                .is_some_and(|cols| !cols.is_empty());
        let is_whole_table_alter_column =
            matches!(self.operation, Some(DeltaOperation::AlterColumn { .. }))
                && matches!(self.resolved_scope, ResolvedReadScope::WholeTable);
        if (matches!(self.operation, Some(DeltaOperation::AddConstraint { .. }))
            || sets_nonempty_clustering_columns
            || is_whole_table_alter_column)
            && !winning.added_files().is_empty()
        {
            return Err(CommitConflictError::ConcurrentAppend);
        }

        // A backfill can replace the Add without changing the data. Even under
        // snapshot isolation a Remove must carry the latest row tracking fields.
        if !self.txn_deleted_files.is_empty()
            && winning.actions.iter().any(|action| {
                let Action::Add(add) = action else {
                    return false;
                };
                !add.data_change
                    && add.base_row_id.is_some()
                    && add.default_row_commit_version.is_some()
                    && self
                        .txn_deleted_files
                        .get(&logical_file_key(&add.path, add.deletion_vector.as_ref()))
                        .is_some_and(|remove| {
                            remove.base_row_id != add.base_row_id
                                || remove.default_row_commit_version
                                    != add.default_row_commit_version
                        })
            })
        {
            return Err(CommitConflictError::ConcurrentAppend);
        }

        if matches!(self.isolation_level, IsolationLevel::SnapshotIsolation)
            || matches!(self.resolved_scope, ResolvedReadScope::None)
        {
            return Ok(());
        }

        // Under WriteSerializable (when metadata didn't change), blind appends do not conflict.
        if matches!(self.isolation_level, IsolationLevel::WriteSerializable)
            && !self.metadata_changed
            && winning.is_blind_append()
        {
            return Ok(());
        }

        let added_files = winning.added_files();
        if added_files.is_empty() {
            return Ok(());
        }

        let has_matching_added_file = match &self.resolved_scope {
            ResolvedReadScope::None => false,
            ResolvedReadScope::WholeTable | ResolvedReadScope::Files(_) => true,
            ResolvedReadScope::PartitionExpr { expr, .. } => {
                any_add_matches_partition_expr(self.read_snapshot, &added_files, expr)
            }
            ResolvedReadScope::PartitionKeys { keys, .. } => {
                any_add_matches_partition_keys(self.read_snapshot, &added_files, keys)
            }
        };

        if has_matching_added_file {
            Err(CommitConflictError::ConcurrentAppend)
        } else {
            Ok(())
        }
    }

    fn check_deleted_read_files(
        &self,
        winning: &WinningCommitSummary,
    ) -> Result<(), CommitConflictError> {
        let mut removed = winning.removed_files().peekable();
        if removed.peek().is_none() {
            return Ok(());
        }

        let conflict = match &self.resolved_scope {
            ResolvedReadScope::None => false,
            ResolvedReadScope::WholeTable => true,
            ResolvedReadScope::Files(read_file_keys) => removed.any(|f| {
                read_file_keys.contains(&logical_file_key(&f.path, f.deletion_vector.as_ref()))
            }),
            ResolvedReadScope::PartitionExpr {
                expr,
                read_files: Some(read_file_keys),
            } => {
                let _ = expr;
                removed.any(|f| {
                    read_file_keys.contains(&logical_file_key(&f.path, f.deletion_vector.as_ref()))
                })
            }
            ResolvedReadScope::PartitionExpr {
                expr,
                read_files: None,
            } => {
                let removed_refs: Vec<&Remove> = removed.collect();
                any_remove_matches_partition_expr(self.read_snapshot, &removed_refs, expr)
            }
            ResolvedReadScope::PartitionKeys {
                read_files: Some(read_file_keys),
                ..
            } => removed.any(|f| {
                read_file_keys.contains(&logical_file_key(&f.path, f.deletion_vector.as_ref()))
            }),
            ResolvedReadScope::PartitionKeys {
                read_files: None, ..
            } => true,
        };

        if conflict {
            Err(CommitConflictError::ConcurrentDeleteRead)
        } else {
            Ok(())
        }
    }

    fn check_deleted_deleted_files(
        &self,
        winning: &WinningCommitSummary,
    ) -> Result<(), CommitConflictError> {
        if self.txn_deleted_files.is_empty() {
            return Ok(());
        }
        if winning.removed_files().any(|r| {
            self.txn_deleted_files
                .contains_key(&logical_file_key(&r.path, r.deletion_vector.as_ref()))
        }) {
            Err(CommitConflictError::ConcurrentDeleteDelete)
        } else {
            Ok(())
        }
    }
}

/// Compute the effective isolation level for a transaction, downgrading to
/// `SnapshotIsolation` when safe (e.g., no-data-change operations like `OPTIMIZE`
/// or empty commits without metadata/protocol/txn/domainMetadata actions).
pub(crate) fn effective_isolation_level(
    actions: &[CommitAction],
    operation: &DeltaOperation,
    table_isolation_level: IsolationLevel,
) -> IsolationLevel {
    if can_downgrade_to_snapshot_isolation(actions, operation, &table_isolation_level) {
        IsolationLevel::SnapshotIsolation
    } else {
        table_isolation_level
    }
}

// Implementation and comments adopted from Delta Spark:
// `OptimisticTransaction.scala` / `TransactionHelper.scala` (`canDowngradeToSnapshotIsolation`).
//
// For no-data-change transactions such as OPTIMIZE/Auto Compaction/ZorderBY, we can
// change the isolation level to SnapshotIsolation. SnapshotIsolation allows reduced conflict
// detection by skipping the concurrent-append check.
//
// We can also use SnapshotIsolation for empty transactions. Metadata-only update transactions
// are NOT considered empty because moving them before a concurrent write changes what schema or
// properties the concurrent write should have observed.
pub(super) fn can_downgrade_to_snapshot_isolation<'a>(
    actions: impl IntoIterator<Item = &'a CommitAction>,
    operation: &DeltaOperation,
    isolation_level: &IsolationLevel,
) -> bool {
    let mut data_changed = false;
    let mut has_non_file_actions = false;
    for action in actions {
        match action {
            CommitAction::CommitInfo(_) => {}
            CommitAction::Add(act) => data_changed |= act.data_change,
            CommitAction::Remove(rem) => data_changed |= rem.data_change,
            CommitAction::Cdc(cdc) => data_changed |= cdc.data_change,
            CommitAction::Protocol(_)
            | CommitAction::Metadata(_)
            | CommitAction::Txn(_)
            | CommitAction::DomainMetadata(_) => {
                has_non_file_actions = true;
            }
        }
    }

    if has_non_file_actions {
        return false;
    }

    match isolation_level {
        IsolationLevel::Serializable => !data_changed,
        IsolationLevel::WriteSerializable => !data_changed && !operation.changes_data(),
        IsolationLevel::SnapshotIsolation => false, // already at snapshot isolation
    }
}

#[cfg(test)]
#[expect(clippy::unwrap_used)]
mod tests {
    use std::collections::HashMap;
    use std::sync::Arc;

    use object_store::memory::InMemory;
    use url::Url;

    use super::*;
    use crate::delta_log::{StorageConfig, default_logstore};
    use crate::spec::{DataType, Metadata, StructField, StructType, TableFeature};
    use crate::transaction::CommitBuilder;

    async fn create_test_snapshot(
        partition_columns: Vec<String>,
        isolation_level: IsolationLevel,
        adds: Vec<Add>,
    ) -> Arc<DeltaSnapshot> {
        let store = Arc::new(InMemory::new());
        let log_store = default_logstore(
            store.clone(),
            store,
            &Url::parse("memory:///").unwrap(),
            &StorageConfig,
        );
        let mut fields = vec![StructField::not_null("id", DataType::LONG)];
        for col_name in &partition_columns {
            fields.push(StructField::nullable(col_name.clone(), DataType::INTEGER));
        }
        let mut config = HashMap::new();
        config.insert(
            "delta.isolationLevel".to_string(),
            isolation_level.as_ref().to_string(),
        );
        let metadata = Metadata::try_new(
            None,
            None,
            StructType::try_new(fields).unwrap(),
            partition_columns,
            0,
            config,
        )
        .unwrap();
        let protocol = Protocol::new(1, 2, None, None);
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
            .unwrap()
            .snapshot
            .unwrap();
        Arc::new(
            DeltaSnapshot::try_new(log_store.as_ref(), Default::default(), Some(0), None)
                .await
                .unwrap(),
        )
    }

    fn test_add(path: &str, p: Option<&str>, data_change: bool) -> Add {
        let mut partition_values = HashMap::new();
        if let Some(p_val) = p {
            partition_values.insert("p".to_string(), Some(p_val.to_string()));
        }
        Add {
            path: path.to_string(),
            partition_values,
            size: 100,
            modification_time: 1,
            data_change,
            stats: None,
            tags: None,
            deletion_vector: None,
            base_row_id: None,
            default_row_commit_version: None,
            clustering_provider: None,
            commit_version: None,
            commit_timestamp: None,
        }
    }

    fn test_remove(path: &str, p: Option<&str>, data_change: bool) -> Remove {
        let mut partition_values = HashMap::new();
        if let Some(p_val) = p {
            partition_values.insert("p".to_string(), Some(p_val.to_string()));
        }
        Remove {
            path: path.to_string(),
            data_change,
            deletion_timestamp: Some(1),
            extended_file_metadata: Some(true),
            partition_values: (!partition_values.is_empty()).then_some(partition_values),
            size: Some(100),
            tags: None,
            deletion_vector: None,
            base_row_id: None,
            default_row_commit_version: None,
            stats: None,
        }
    }

    fn winning_summary(actions: Vec<Action>, is_blind_append: bool) -> WinningCommitSummary {
        let commit_info = CommitInfo {
            is_blind_append: Some(is_blind_append),
            ..Default::default()
        };
        WinningCommitSummary {
            actions,
            commit_info: Some(commit_info),
        }
    }

    #[test]
    fn downgrade_to_snapshot_isolation_ignores_commit_info_and_handles_optimize() {
        let optimize_op = DeltaOperation::Optimize {
            predicate: None,
            z_order_by: vec![],
            cluster_by: vec![],
        };
        let actions = vec![
            CommitAction::CommitInfo(CommitInfo::default()),
            CommitAction::Add(test_add("compacted.parquet", None, false)),
            CommitAction::Remove(test_remove("old.parquet", None, false)),
        ];
        assert_eq!(
            effective_isolation_level(&actions, &optimize_op, IsolationLevel::Serializable),
            IsolationLevel::SnapshotIsolation
        );
        assert_eq!(
            effective_isolation_level(&actions, &optimize_op, IsolationLevel::WriteSerializable),
            IsolationLevel::SnapshotIsolation
        );

        let metadata = Metadata::try_new(
            None,
            None,
            StructType::try_new([StructField::not_null("id", DataType::LONG)]).unwrap(),
            vec![],
            0,
            HashMap::new(),
        )
        .unwrap();
        let actions_with_meta = vec![
            CommitAction::CommitInfo(CommitInfo::default()),
            CommitAction::Metadata(metadata),
        ];
        assert_eq!(
            effective_isolation_level(
                &actions_with_meta,
                &optimize_op,
                IsolationLevel::Serializable
            ),
            IsolationLevel::Serializable
        );
    }

    #[tokio::test]
    async fn protocol_upgrade_conflicts_on_writer_version_and_features() {
        let snapshot = create_test_snapshot(vec![], IsolationLevel::Serializable, vec![]).await;
        let current_actions = vec![CommitAction::Add(test_add("a.parquet", None, true))];
        let scope = CommitReadScope::None;
        let checker = PreparedConflictChecker::new(&snapshot, &current_actions, &scope, None);

        let winning = winning_summary(
            vec![Action::Protocol(Protocol::new(1, 5, None, None))],
            false,
        );
        assert!(matches!(
            checker.check_winning_commit(&winning),
            Err(CommitConflictError::ProtocolChanged(_))
        ));

        let winning_v7 = winning_summary(
            vec![Action::Protocol(Protocol::new(
                3,
                7,
                Some(vec![TableFeature::DeletionVectors]),
                Some(vec![TableFeature::DeletionVectors]),
            ))],
            false,
        );
        assert!(matches!(
            checker.check_winning_commit(&winning_v7),
            Err(CommitConflictError::ProtocolChanged(_))
        ));
    }

    #[tokio::test]
    async fn identical_metadata_updates_still_conflict() {
        let snapshot =
            create_test_snapshot(vec![], IsolationLevel::SnapshotIsolation, vec![]).await;
        let same_metadata = snapshot.metadata().clone();
        let current_actions = vec![
            CommitAction::Metadata(same_metadata.clone()),
            CommitAction::Add(test_add("a.parquet", None, true)),
        ];
        let scope = CommitReadScope::None;
        let checker = PreparedConflictChecker::new(&snapshot, &current_actions, &scope, None);
        let winning = winning_summary(vec![Action::Metadata(same_metadata)], false);
        assert!(matches!(
            checker.check_winning_commit(&winning),
            Err(CommitConflictError::MetadataChanged)
        ));
    }

    #[tokio::test]
    async fn partitioned_delete_allows_disjoint_and_rejects_overlapping_by_isolation_level() {
        let f1 = test_add("p=1/f1.parquet", Some("1"), true);
        let f2 = test_add("p=2/f2.parquet", Some("2"), true);
        let delete_p1 = DeltaOperation::Delete {
            predicate: Some("p = 1".to_string()),
        };
        let current_actions = vec![CommitAction::Remove(test_remove(
            "p=1/f1.parquet",
            Some("1"),
            true,
        ))];
        let scope = CommitReadScope::Predicate("p = 1".to_string());

        for isolation in [
            IsolationLevel::Serializable,
            IsolationLevel::WriteSerializable,
            IsolationLevel::SnapshotIsolation,
        ] {
            let snapshot = create_test_snapshot(
                vec!["p".to_string()],
                isolation,
                vec![f1.clone(), f2.clone()],
            )
            .await;
            let checker =
                PreparedConflictChecker::new(&snapshot, &current_actions, &scope, Some(&delete_p1));

            // 1. Disjoint blind append to p=2 -> always OK.
            let win_append_p2 = winning_summary(
                vec![Action::Add(test_add("p=2/new.parquet", Some("2"), true))],
                true,
            );
            assert!(
                checker.check_winning_commit(&win_append_p2).is_ok(),
                "isolation={isolation:?}"
            );

            // 2. Overlapping blind append to p=1 -> conflict only under Serializable.
            let win_append_p1 = winning_summary(
                vec![Action::Add(test_add("p=1/new.parquet", Some("1"), true))],
                true,
            );
            match isolation {
                IsolationLevel::Serializable => assert!(matches!(
                    checker.check_winning_commit(&win_append_p1),
                    Err(CommitConflictError::ConcurrentAppend)
                )),
                IsolationLevel::WriteSerializable | IsolationLevel::SnapshotIsolation => {
                    assert!(
                        checker.check_winning_commit(&win_append_p1).is_ok(),
                        "isolation={isolation:?}"
                    );
                }
            }

            // 3. Overlapping non-blind add to p=1 -> conflict under Serializable and WriteSerializable.
            let win_changed_p1 = winning_summary(
                vec![Action::Add(test_add(
                    "p=1/rewritten.parquet",
                    Some("1"),
                    true,
                ))],
                false,
            );
            match isolation {
                IsolationLevel::Serializable | IsolationLevel::WriteSerializable => {
                    assert!(matches!(
                        checker.check_winning_commit(&win_changed_p1),
                        Err(CommitConflictError::ConcurrentAppend)
                    ));
                }
                IsolationLevel::SnapshotIsolation => {
                    assert!(checker.check_winning_commit(&win_changed_p1).is_ok());
                }
            }

            // 4. Disjoint delete on p=2 -> always OK!
            let win_delete_p2 = winning_summary(
                vec![Action::Remove(test_remove(
                    "p=2/f2.parquet",
                    Some("2"),
                    true,
                ))],
                false,
            );
            assert!(
                checker.check_winning_commit(&win_delete_p2).is_ok(),
                "isolation={isolation:?}"
            );

            // 5. Overlapping delete on p=1 (same file) -> always conflicts!
            let win_delete_p1 = winning_summary(
                vec![Action::Remove(test_remove(
                    "p=1/f1.parquet",
                    Some("1"),
                    true,
                ))],
                false,
            );
            assert!(matches!(
                checker.check_winning_commit(&win_delete_p1),
                Err(CommitConflictError::ConcurrentDeleteRead
                    | CommitConflictError::ConcurrentDeleteDelete)
            ));
        }
    }

    #[tokio::test]
    async fn mixed_and_disjunctive_partition_predicates_behave_conservatively() {
        let f1 = test_add("p=1/f1.parquet", Some("1"), true);
        let f2 = test_add("p=2/f2.parquet", Some("2"), true);
        let snapshot = create_test_snapshot(
            vec!["p".to_string()],
            IsolationLevel::Serializable,
            vec![f1, f2],
        )
        .await;
        let current_actions = vec![CommitAction::Remove(test_remove(
            "p=1/f1.parquet",
            Some("1"),
            true,
        ))];
        let win_p2 = winning_summary(
            vec![Action::Add(test_add("p=2/new.parquet", Some("2"), true))],
            true,
        );

        let conj_scope = CommitReadScope::Predicate("p = 1 AND id > 5".to_string());
        let conj_op = DeltaOperation::Delete {
            predicate: Some("p = 1 AND id > 5".to_string()),
        };
        let conj_checker =
            PreparedConflictChecker::new(&snapshot, &current_actions, &conj_scope, Some(&conj_op));
        assert!(conj_checker.check_winning_commit(&win_p2).is_ok());

        let disj_scope = CommitReadScope::Predicate("p = 1 OR id > 5".to_string());
        let disj_op = DeltaOperation::Delete {
            predicate: Some("p = 1 OR id > 5".to_string()),
        };
        let disj_checker =
            PreparedConflictChecker::new(&snapshot, &current_actions, &disj_scope, Some(&disj_op));
        assert!(matches!(
            disj_checker.check_winning_commit(&win_p2),
            Err(CommitConflictError::ConcurrentAppend)
        ));
    }

    #[tokio::test]
    async fn dynamic_partition_overwrite_allows_disjoint_and_rejects_overlapping_partitions() {
        let f1 = test_add("p=1/f1.parquet", Some("1"), true);
        let f2 = test_add("p=2/f2.parquet", Some("2"), true);
        let snapshot = create_test_snapshot(
            vec!["p".to_string()],
            IsolationLevel::Serializable,
            vec![f1, f2],
        )
        .await;
        let op = DeltaOperation::DynamicPartitionOverwrite {
            partition_by: Some(vec!["p".to_string()]),
        };
        let current_actions = vec![
            CommitAction::Remove(test_remove("p=1/f1.parquet", Some("1"), true)),
            CommitAction::Add(test_add("p=1/new1.parquet", Some("1"), true)),
        ];
        let mut keys = HashSet::new();
        keys.insert(vec![ScalarValue::Int32(Some(1))]);
        let scope = CommitReadScope::PartitionKeys(keys);
        let checker = PreparedConflictChecker::new(&snapshot, &current_actions, &scope, Some(&op));

        let win_p2 = winning_summary(
            vec![
                Action::Remove(test_remove("p=2/f2.parquet", Some("2"), true)),
                Action::Add(test_add("p=2/new2.parquet", Some("2"), true)),
            ],
            false,
        );
        assert!(checker.check_winning_commit(&win_p2).is_ok());

        let win_p1 = winning_summary(
            vec![Action::Add(test_add("p=1/other.parquet", Some("1"), true))],
            true,
        );
        assert!(matches!(
            checker.check_winning_commit(&win_p1),
            Err(CommitConflictError::ConcurrentAppend)
        ));
    }

    #[test]
    fn infer_read_scope_treats_replace_create_and_self_read_writes_as_whole_table() {
        let replace_op = DeltaOperation::Create {
            mode: SaveMode::Overwrite,
            location: "memory:///".to_string(),
            protocol: Box::new(Protocol::new(1, 2, None, None)),
            metadata: Box::new(
                crate::spec::Metadata::try_new(
                    None,
                    None,
                    StructType::try_new([StructField::nullable("id", DataType::LONG)]).unwrap(),
                    vec![],
                    0,
                    HashMap::new(),
                )
                .unwrap(),
            ),
        };
        assert!(matches!(
            CommitReadScope::infer(&[], &replace_op, false),
            CommitReadScope::WholeTable
        ));

        let replace_where_op = DeltaOperation::Write {
            mode: SaveMode::Overwrite,
            partition_by: Some(vec!["p".to_string()]),
            predicate: Some("p = 1".to_string()),
            overwrite_scope: None,
        };
        assert!(matches!(
            CommitReadScope::infer(&[], &replace_where_op, true),
            CommitReadScope::WholeTable
        ));
        assert!(matches!(
            CommitReadScope::infer(&[], &replace_where_op, false),
            CommitReadScope::Predicate(ref pred) if pred == "p = 1"
        ));
    }

    #[tokio::test]
    async fn replacement_upgrading_isolation_level_checks_conflicts_with_effective_metadata() {
        let snapshot =
            create_test_snapshot(vec![], IsolationLevel::SnapshotIsolation, vec![]).await;
        let serializable_metadata = crate::spec::Metadata::try_new(
            None,
            None,
            StructType::try_new([StructField::nullable("id", DataType::LONG)]).unwrap(),
            vec![],
            0,
            HashMap::from([(
                "delta.isolationLevel".to_string(),
                "Serializable".to_string(),
            )]),
        )
        .unwrap();
        let replace_op = DeltaOperation::Create {
            mode: SaveMode::Overwrite,
            location: "memory:///".to_string(),
            protocol: Box::new(snapshot.protocol().clone()),
            metadata: Box::new(serializable_metadata.clone()),
        };
        let current_actions = vec![CommitAction::Metadata(serializable_metadata)];
        let scope = CommitReadScope::infer(&current_actions, &replace_op, false);
        let checker =
            PreparedConflictChecker::new(&snapshot, &current_actions, &scope, Some(&replace_op));
        let concurrent_append = winning_summary(
            vec![Action::Add(test_add("concurrent.parquet", None, true))],
            true,
        );
        assert!(matches!(
            checker.check_winning_commit(&concurrent_append),
            Err(CommitConflictError::ConcurrentAppend)
        ));
    }

    #[tokio::test]
    async fn sync_identity_conflict_rules() {
        let base_add = test_add("base.parquet", None, true);
        let sync_op = DeltaOperation::AlterColumn {
            column: serde_json::json!({"name": "id"}),
            position: None,
        };
        let sync_scope = CommitReadScope::WholeTable;

        // Whole-table SYNC IDENTITY must detect concurrent appends and deletes under every
        // isolation level, including WriteSerializable and SnapshotIsolation.
        for isolation_level in [
            IsolationLevel::Serializable,
            IsolationLevel::WriteSerializable,
            IsolationLevel::SnapshotIsolation,
        ] {
            let snapshot =
                create_test_snapshot(vec![], isolation_level, vec![base_add.clone()]).await;
            let sync_actions = vec![CommitAction::Metadata(snapshot.metadata().clone())];
            let sync_checker =
                PreparedConflictChecker::new(&snapshot, &sync_actions, &sync_scope, Some(&sync_op));

            // Concurrent append (blind or non-blind) conflicts with SYNC IDENTITY.
            for is_blind_append in [true, false] {
                let win_append = winning_summary(
                    vec![Action::Add(test_add("new.parquet", None, true))],
                    is_blind_append,
                );
                assert!(
                    matches!(
                        sync_checker.check_winning_commit(&win_append),
                        Err(CommitConflictError::ConcurrentAppend)
                    ),
                    "expected ConcurrentAppend for isolation_level={isolation_level:?}, is_blind_append={is_blind_append}"
                );
            }

            // Concurrent delete conflicts with SYNC IDENTITY.
            let win_delete = winning_summary(
                vec![Action::Remove(Remove {
                    path: base_add.path.clone(),
                    data_change: true,
                    deletion_timestamp: Some(1),
                    extended_file_metadata: Some(true),
                    partition_values: Some(HashMap::new()),
                    size: Some(base_add.size),
                    stats: None,
                    tags: None,
                    deletion_vector: None,
                    base_row_id: None,
                    default_row_commit_version: None,
                })],
                false,
            );
            assert!(
                matches!(
                    sync_checker.check_winning_commit(&win_delete),
                    Err(CommitConflictError::ConcurrentDeleteRead)
                ),
                "expected ConcurrentDeleteRead for isolation_level={isolation_level:?}"
            );

            // Winning SYNC IDENTITY (tagged identity-only metadata update) conflicts with another
            // metadata-updating transaction, but does NOT conflict with a concurrent non-metadata append.
            let win_sync = WinningCommitSummary {
                actions: vec![Action::Metadata(snapshot.metadata().clone())],
                commit_info: Some(CommitInfo {
                    is_blind_append: Some(false),
                    tags: Some(HashMap::from([(
                        super::super::IDENTITY_COMMITINFO_TAG.to_string(),
                        "true".to_string(),
                    )])),
                    ..Default::default()
                }),
            };
            assert!(
                matches!(
                    sync_checker.check_winning_commit(&win_sync),
                    Err(CommitConflictError::MetadataChanged)
                ),
                "expected MetadataChanged for isolation_level={isolation_level:?}"
            );

            let append_op = DeltaOperation::Write {
                mode: SaveMode::Append,
                partition_by: None,
                predicate: None,
                overwrite_scope: None,
            };
            let append_actions = vec![CommitAction::Add(test_add("explicit.parquet", None, true))];
            let append_checker = PreparedConflictChecker::new(
                &snapshot,
                &append_actions,
                &CommitReadScope::None,
                Some(&append_op),
            );
            assert!(
                append_checker.check_winning_commit(&win_sync).is_ok(),
                "expected concurrent explicit append to tolerate identity-only metadata update for isolation_level={isolation_level:?}"
            );
        }
    }
}
