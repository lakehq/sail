// SPDX-License-Identifier: Apache-2.0
// SPDX-FileComment: Credit: https://github.com/delta-io/delta-rs/blob/1f0b4d0965a85400c1effc6e9b4c7ebbb6795978/crates/core/src/kernel/transaction/conflict_checker.rs
// SPDX-FileAttributionText: License: https://github.com/delta-io/delta-rs/blob/5575ad16bf641420404611d65f4ad7626e9acb16/LICENSE.txt
// SPDX-FileCopyrightText: Copyright (2020) QP Hou and a number of other contributors.
// SPDX-FileCopyrightText: Portions Copyright (2025-2026) LakeSail, Inc.
// SPDX-FileContributor: Modified by LakeSail, Inc. in 2025-2026

//! Helper module to check if a transaction can be committed in case of conflicting commits.

use std::collections::HashSet;

use bytes::Bytes;
use datafusion::arrow::array::Array;
use datafusion::common::tree_node::{TreeNode, TreeNodeRecursion};
use datafusion::common::{Column, ScalarValue};
use datafusion::logical_expr::utils::conjunction;
use datafusion::logical_expr::{BinaryExpr, Expr, Operator, col, lit};
use datafusion::prelude::SessionContext;

use crate::conversion::parse_optional_partition_value;
use crate::datasource::pruning::partition_filter_mask;
use crate::delta_log::{LogStore, get_actions};
use crate::spec::{
    Action, Add, CommitAction, CommitConflictError, CommitInfo, DeltaError, DeltaOperation,
    DeltaResult, IsolationLevel, LogicalFileKey, Metadata, Protocol, Remove, SaveMode, Transaction,
    logical_file_key,
};
use crate::table::DeltaSnapshot;
use crate::transaction::PROTOCOL;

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
    pub fn infer(actions: &[CommitAction], operation: &DeltaOperation) -> Self {
        if crate::transaction::CommitData::is_blind_append(actions, operation) {
            return Self::None;
        }
        match operation {
            DeltaOperation::Create { .. }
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
            DeltaOperation::Optimize { .. } => {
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

/// A struct representing different attributes of current transaction needed for conflict detection.
pub(crate) struct TransactionInfo<'a> {
    /// appIds that have been seen by the transaction
    read_app_ids: HashSet<String>,
    /// delta log actions that the transaction wants to commit (commit-only actions)
    actions: &'a [CommitAction],
    /// read snapshot used for the transaction
    read_snapshot: &'a DeltaSnapshot,
    /// Scope of data read by the transaction
    read_scope: &'a CommitReadScope,
}

impl<'a> TransactionInfo<'a> {
    pub fn try_new(
        read_snapshot: &'a DeltaSnapshot,
        actions: &'a [CommitAction],
        read_scope: &'a CommitReadScope,
    ) -> DeltaResult<Self> {
        Ok(Self::new(read_snapshot, actions, read_scope))
    }

    pub fn new(
        read_snapshot: &'a DeltaSnapshot,
        actions: &'a [CommitAction],
        read_scope: &'a CommitReadScope,
    ) -> Self {
        let mut read_app_ids = HashSet::<String>::new();
        for action in actions.iter() {
            if let CommitAction::Txn(Transaction { app_id, .. }) = action {
                read_app_ids.insert(app_id.clone());
            }
        }
        Self {
            read_app_ids,
            actions,
            read_snapshot,
            read_scope,
        }
    }

    /// Whether the transaction changed the table's metadata
    pub fn metadata_changed(&self) -> bool {
        self.actions
            .iter()
            .any(|a| matches!(a, CommitAction::Metadata(_)))
    }

    pub fn protocol_action(&self) -> Option<&Protocol> {
        self.actions.iter().find_map(|a| match a {
            CommitAction::Protocol(p) => Some(p),
            _ => None,
        })
    }

    pub fn domain_metadata_domains(&self) -> HashSet<String> {
        self.actions
            .iter()
            .filter_map(|action| match action {
                CommitAction::DomainMetadata(domain_metadata) => {
                    Some(domain_metadata.domain.clone())
                }
                _ => None,
            })
            .collect()
    }
}

/// Summary of the Winning commit against which we want to check the conflict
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
            Some(bytes) => Self::from_bytes(winning_commit_version, &bytes),
            None => Err(DeltaError::MissingVersion),
        }
    }

    pub fn from_bytes(winning_commit_version: i64, bytes: &Bytes) -> DeltaResult<Self> {
        let actions = get_actions(winning_commit_version, bytes)?;
        let commit_info = actions
            .iter()
            .find(|action| matches!(action, Action::CommitInfo(_)))
            .map(|action| match action {
                Action::CommitInfo(info) => info.clone(),
                _ => unreachable!(),
            });

        Ok(Self {
            actions,
            commit_info,
        })
    }

    pub fn metadata_updates(&self) -> Vec<Metadata> {
        self.actions
            .iter()
            .cloned()
            .filter_map(|action| match action {
                Action::Metadata(metadata) => Some(metadata),
                _ => None,
            })
            .collect()
    }

    pub fn app_level_transactions(&self) -> HashSet<String> {
        self.actions
            .iter()
            .cloned()
            .filter_map(|action| match action {
                Action::Txn(txn) => Some(txn.app_id),
                _ => None,
            })
            .collect()
    }

    pub fn protocol(&self) -> Vec<Protocol> {
        self.actions
            .iter()
            .cloned()
            .filter_map(|action| match action {
                Action::Protocol(protocol) => Some(protocol),
                _ => None,
            })
            .collect()
    }

    pub fn domain_metadata_domains(&self) -> HashSet<String> {
        self.actions
            .iter()
            .cloned()
            .filter_map(|action| match action {
                Action::DomainMetadata(domain_metadata) => Some(domain_metadata.domain),
                _ => None,
            })
            .collect()
    }

    pub fn removed_files(&self) -> Vec<Remove> {
        self.actions
            .iter()
            .cloned()
            .filter_map(|action| match action {
                Action::Remove(remove) => Some(remove),
                _ => None,
            })
            .collect()
    }

    pub fn added_files(&self) -> Vec<Add> {
        self.actions
            .iter()
            .cloned()
            .filter_map(|action| match action {
                Action::Add(add) => Some(add),
                _ => None,
            })
            .collect()
    }

    pub fn blind_append_added_files(&self) -> Vec<Add> {
        if self.is_blind_append().unwrap_or(false) {
            self.added_files()
        } else {
            vec![]
        }
    }

    pub fn changed_data_added_files(&self) -> Vec<Add> {
        if self.is_blind_append().unwrap_or(false) {
            vec![]
        } else {
            self.added_files()
        }
    }

    pub fn is_blind_append(&self) -> Option<bool> {
        self.commit_info
            .as_ref()
            .map(|opt| opt.is_blind_append.unwrap_or(false))
    }
}

/// Checks if a failed commit may be committed after a conflicting winning commit
pub(crate) struct ConflictChecker<'a> {
    /// transaction information for current transaction at start of check
    txn_info: TransactionInfo<'a>,
    /// Summary of the transaction, that has been committed ahead of the current transaction
    winning_commit_summary: WinningCommitSummary,
    /// Isolation level for the current transaction
    isolation_level: IsolationLevel,
}

impl<'a> ConflictChecker<'a> {
    pub fn new(
        transaction_info: TransactionInfo<'a>,
        winning_commit_summary: WinningCommitSummary,
        operation: Option<&DeltaOperation>,
    ) -> ConflictChecker<'a> {
        let table_isolation_level = transaction_info
            .read_snapshot
            .table_properties()
            .isolation_level();
        let isolation_level = operation
            .map(|op| {
                effective_isolation_level(transaction_info.actions, op, table_isolation_level)
            })
            .unwrap_or(table_isolation_level);

        Self {
            txn_info: transaction_info,
            winning_commit_summary,
            isolation_level,
        }
    }

    /// Check conflicts of the current transaction against the winning commit.
    pub fn check_conflicts(&self) -> Result<(), CommitConflictError> {
        self.check_protocol_compatibility()?;
        self.check_no_metadata_updates()?;
        self.check_no_domain_metadata_conflicts()?;
        self.check_for_updated_application_transaction_ids_that_current_txn_depends_on()?;
        self.check_for_added_files_that_should_have_been_read_by_current_txn()?;
        self.check_for_deleted_files_against_current_txn_read_files()?;
        self.check_for_deleted_files_against_current_txn_deleted_files()?;
        Ok(())
    }

    /// Asserts that the client is up to date with the protocol and is allowed
    /// to read and write against the protocol set by the committed transaction.
    fn check_protocol_compatibility(&self) -> Result<(), CommitConflictError> {
        let winning_protocols = self.winning_commit_summary.protocol();
        if winning_protocols.is_empty() {
            return Ok(());
        }
        let read_protocol = self.txn_info.read_snapshot.protocol();
        for p in &winning_protocols {
            if let Err(err) = PROTOCOL.can_write_to_protocol(p) {
                return Err(CommitConflictError::ProtocolChanged(err.to_string()));
            }
            let (win_read, curr_read) = (
                p.min_reader_version(),
                read_protocol.min_reader_version(),
            );
            let (win_write, curr_write) = (
                p.min_writer_version(),
                read_protocol.min_writer_version(),
            );
            if curr_read < win_read || curr_write < win_write {
                return Err(CommitConflictError::ProtocolChanged(format!(
                    "required read/write {win_read}/{win_write}, current read/write {curr_read}/{curr_write}"
                )));
            }
        }
        if self.txn_info.protocol_action().is_some() {
            return Err(CommitConflictError::ProtocolChanged(
                "protocol changed".into(),
            ));
        }
        if winning_protocols.iter().any(|p| p != read_protocol) {
            return Err(CommitConflictError::ProtocolChanged(
                "protocol changed".into(),
            ));
        }
        Ok(())
    }

    /// Check if the committed transaction has changed metadata.
    fn check_no_metadata_updates(&self) -> Result<(), CommitConflictError> {
        // Any metadata update in a winning commit conflicts with concurrent transactions
        // (including when both transactions update metadata, e.g. identity high-water marks).
        if !self.winning_commit_summary.metadata_updates().is_empty() {
            return Err(CommitConflictError::MetadataChanged);
        }
        Ok(())
    }

    fn check_no_domain_metadata_conflicts(&self) -> Result<(), CommitConflictError> {
        let txn_domains = self.txn_info.domain_metadata_domains();
        if txn_domains.is_empty() {
            return Ok(());
        }

        let winning_domains = self.winning_commit_summary.domain_metadata_domains();
        if let Some(domain) = txn_domains.intersection(&winning_domains).next() {
            Err(CommitConflictError::ConcurrentDomainMetadata(
                (*domain).clone(),
            ))
        } else {
            Ok(())
        }
    }

    /// Check if the new files added by the already committed transactions
    /// should have been read by the current transaction.
    fn check_for_added_files_that_should_have_been_read_by_current_txn(
        &self,
    ) -> Result<(), CommitConflictError> {
        // Skip check if running at SnapshotIsolation (configured or downgraded).
        if matches!(self.isolation_level, IsolationLevel::SnapshotIsolation) {
            return Ok(());
        }

        // Transactions that did not read table data (e.g. blind appends) never conflict
        // with concurrent appends.
        if matches!(self.txn_info.read_scope, CommitReadScope::None) {
            return Ok(());
        }

        // Fail if new files have been added that the txn should have read.
        let added_files_to_check = match self.isolation_level {
            IsolationLevel::WriteSerializable if !self.txn_info.metadata_changed() => {
                // don't conflict with blind appends
                self.winning_commit_summary.changed_data_added_files()
            }
            IsolationLevel::Serializable | IsolationLevel::WriteSerializable => {
                let mut files = self.winning_commit_summary.changed_data_added_files();
                files.extend(self.winning_commit_summary.blind_append_added_files());
                files
            }
            IsolationLevel::SnapshotIsolation => vec![],
        };

        if added_files_to_check.is_empty() {
            return Ok(());
        }

        let has_matching_added_file = match self.txn_info.read_scope {
            CommitReadScope::None => false,
            CommitReadScope::WholeTable | CommitReadScope::Files(_) => true,
            CommitReadScope::Predicate(predicate_sql) => any_add_matches_partition_predicate(
                self.txn_info.read_snapshot,
                &added_files_to_check,
                predicate_sql,
            ),
            CommitReadScope::PartitionKeys(keys) => {
                any_add_matches_partition_keys(self.txn_info.read_snapshot, &added_files_to_check, keys)
            }
        };

        if has_matching_added_file {
            Err(CommitConflictError::ConcurrentAppend)
        } else {
            Ok(())
        }
    }

    /// Check if [Remove] actions added by already committed transactions
    /// conflict with files read by the current transaction.
    fn check_for_deleted_files_against_current_txn_read_files(
        &self,
    ) -> Result<(), CommitConflictError> {
        let removed_files = self.winning_commit_summary.removed_files();
        if removed_files.is_empty() {
            return Ok(());
        }

        match self.txn_info.read_scope {
            CommitReadScope::None => Ok(()),
            CommitReadScope::WholeTable => Err(CommitConflictError::ConcurrentDeleteRead),
            CommitReadScope::Files(read_file_keys) => {
                if removed_files.iter().any(|f| {
                    read_file_keys.contains(&logical_file_key(&f.path, f.deletion_vector.as_ref()))
                }) {
                    Err(CommitConflictError::ConcurrentDeleteRead)
                } else {
                    Ok(())
                }
            }
            CommitReadScope::Predicate(predicate_sql) => {
                if !self.txn_info.read_snapshot.load_config().require_files {
                    // Snapshot did not materialize file list; fall back conservatively unless
                    // partition predicate can exclude all removed files via their partition values.
                    return if any_remove_matches_partition_predicate(
                        self.txn_info.read_snapshot,
                        &removed_files,
                        predicate_sql,
                    ) {
                        Err(CommitConflictError::ConcurrentDeleteRead)
                    } else {
                        Ok(())
                    };
                }
                let read_file_keys = read_files_matching_partition_predicate(
                    self.txn_info.read_snapshot,
                    predicate_sql,
                );
                if removed_files.iter().any(|f| {
                    read_file_keys.contains(&logical_file_key(&f.path, f.deletion_vector.as_ref()))
                }) {
                    Err(CommitConflictError::ConcurrentDeleteRead)
                } else {
                    Ok(())
                }
            }
            CommitReadScope::PartitionKeys(keys) => {
                if !self.txn_info.read_snapshot.load_config().require_files {
                    return Err(CommitConflictError::ConcurrentDeleteRead);
                }
                let read_file_keys =
                    read_files_matching_partition_keys(self.txn_info.read_snapshot, keys);
                if removed_files.iter().any(|f| {
                    read_file_keys.contains(&logical_file_key(&f.path, f.deletion_vector.as_ref()))
                }) {
                    Err(CommitConflictError::ConcurrentDeleteRead)
                } else {
                    Ok(())
                }
            }
        }
    }

    /// Check if [Remove] actions added by already committed transactions conflict
    /// with [Remove] actions this transaction is trying to add.
    fn check_for_deleted_files_against_current_txn_deleted_files(
        &self,
    ) -> Result<(), CommitConflictError> {
        // Fail if a file is deleted twice.
        let txn_deleted_files: HashSet<LogicalFileKey> = self
            .txn_info
            .actions
            .iter()
            .filter_map(|action| match action {
                CommitAction::Remove(remove) => Some(logical_file_key(
                    &remove.path,
                    remove.deletion_vector.as_ref(),
                )),
                _ => None,
            })
            .collect();
        if txn_deleted_files.is_empty() {
            return Ok(());
        }
        let winning_deleted_files: HashSet<LogicalFileKey> = self
            .winning_commit_summary
            .removed_files()
            .iter()
            .map(|r| logical_file_key(&r.path, r.deletion_vector.as_ref()))
            .collect();

        if txn_deleted_files.intersection(&winning_deleted_files).next().is_some() {
            Err(CommitConflictError::ConcurrentDeleteDelete)
        } else {
            Ok(())
        }
    }

    /// Checks if the winning transaction corresponds to some AppId on which
    /// current transaction also depends.
    fn check_for_updated_application_transaction_ids_that_current_txn_depends_on(
        &self,
    ) -> Result<(), CommitConflictError> {
        // Fail if the appIds seen by the current transaction have been updated by the winning
        // transaction i.e. the winning transaction has [Txn] corresponding to
        // some appId on which current transaction depends on. Example - This can happen when
        // multiple instances of the same streaming query are running at the same time.
        let winning_txns = self.winning_commit_summary.app_level_transactions();
        if winning_txns
            .intersection(&self.txn_info.read_app_ids)
            .next()
            .is_some()
        {
            Err(CommitConflictError::ConcurrentTransaction)
        } else {
            Ok(())
        }
    }
}

/// Extract deterministic conjuncts that reference only partition columns.
fn extract_partition_predicate(snapshot: &DeltaSnapshot, predicate_sql: &str) -> Option<Expr> {
    let partition_columns = snapshot.metadata().partition_columns();
    if partition_columns.is_empty() {
        return None;
    }
    let logical_schema = snapshot.input_schema().ok()?;

    let partition_conjuncts: Vec<Expr> = split_top_level_and(predicate_sql)
        .into_iter()
        .filter_map(|conjunct_sql| {
            let expr = parse_simple_sql_expr(conjunct_sql, partition_columns, logical_schema.as_ref())?;
            is_deterministic_partition_expr(partition_columns, &expr).then_some(expr)
        })
        .collect();

    conjunction(partition_conjuncts)
}

/// Split a SQL predicate on top-level `AND` keywords (respecting parentheses, quotes,
/// and `BETWEEN ... AND ...`).
fn split_top_level_and(sql: &str) -> Vec<&str> {
    let bytes = sql.as_bytes();
    let len = bytes.len();
    let mut parts = Vec::new();
    let mut start = 0usize;
    let mut i = 0usize;
    let mut depth = 0usize;
    let mut in_between = false;

    while i < len {
        match bytes[i] {
            b'\'' | b'"' | b'`' => {
                let quote = bytes[i];
                i += 1;
                while i < len {
                    if bytes[i] == quote {
                        if i + 1 < len && bytes[i + 1] == quote {
                            i += 2;
                        } else {
                            i += 1;
                            break;
                        }
                    } else {
                        i += 1;
                    }
                }
            }
            b'(' => {
                depth += 1;
                i += 1;
            }
            b')' => {
                depth = depth.saturating_sub(1);
                i += 1;
            }
            c if depth == 0 && (c.is_ascii_alphabetic() || c == b'_') => {
                let word_start = i;
                while i < len && (bytes[i].is_ascii_alphanumeric() || bytes[i] == b'_') {
                    i += 1;
                }
                let word = &sql[word_start..i];
                if word.eq_ignore_ascii_case("BETWEEN") {
                    in_between = true;
                } else if word.eq_ignore_ascii_case("AND") {
                    if in_between {
                        in_between = false;
                    } else {
                        let part = sql[start..word_start].trim();
                        if !part.is_empty() {
                            parts.push(part);
                        }
                        start = i;
                    }
                }
            }
            _ => {
                i += 1;
            }
        }
    }

    let tail = sql[start..].trim();
    if !tail.is_empty() {
        parts.push(tail);
    }
    parts
}

#[derive(Debug, Clone, PartialEq)]
enum SqlToken {
    LParen,
    RParen,
    Comma,
    Eq,
    NotEq,
    Lt,
    LtEq,
    Gt,
    GtEq,
    Ident(String),
    StringLit(String),
    NumberLit(String),
}

fn tokenize_sql_expr(input: &str) -> Option<Vec<SqlToken>> {
    let bytes = input.as_bytes();
    let len = bytes.len();
    let mut i = 0;
    let mut tokens = Vec::new();

    while i < len {
        let b = bytes[i];
        if b.is_ascii_whitespace() {
            i += 1;
            continue;
        }
        match b {
            b'(' => {
                tokens.push(SqlToken::LParen);
                i += 1;
            }
            b')' => {
                tokens.push(SqlToken::RParen);
                i += 1;
            }
            b',' => {
                tokens.push(SqlToken::Comma);
                i += 1;
            }
            b'=' => {
                tokens.push(SqlToken::Eq);
                i += 1;
                if i < len && bytes[i] == b'=' {
                    i += 1;
                }
            }
            b'!' if i + 1 < len && bytes[i + 1] == b'=' => {
                tokens.push(SqlToken::NotEq);
                i += 2;
            }
            b'<' => {
                if i + 1 < len && bytes[i + 1] == b'=' {
                    tokens.push(SqlToken::LtEq);
                    i += 2;
                } else if i + 1 < len && bytes[i + 1] == b'>' {
                    tokens.push(SqlToken::NotEq);
                    i += 2;
                } else {
                    tokens.push(SqlToken::Lt);
                    i += 1;
                }
            }
            b'>' => {
                if i + 1 < len && bytes[i + 1] == b'=' {
                    tokens.push(SqlToken::GtEq);
                    i += 2;
                } else {
                    tokens.push(SqlToken::Gt);
                    i += 1;
                }
            }
            b'\'' => {
                i += 1;
                let mut s = String::new();
                let mut closed = false;
                while i < len {
                    if bytes[i] == b'\'' {
                        if i + 1 < len && bytes[i + 1] == b'\'' {
                            s.push('\'');
                            i += 2;
                        } else {
                            i += 1;
                            closed = true;
                            break;
                        }
                    } else {
                        let ch = input[i..].chars().next()?;
                        s.push(ch);
                        i += ch.len_utf8();
                    }
                }
                if !closed {
                    return None;
                }
                tokens.push(SqlToken::StringLit(s));
            }
            b'`' | b'"' => {
                let quote = b;
                i += 1;
                let mut s = String::new();
                let mut closed = false;
                while i < len {
                    if bytes[i] == quote {
                        if i + 1 < len && bytes[i + 1] == quote {
                            s.push(quote as char);
                            i += 2;
                        } else {
                            i += 1;
                            closed = true;
                            break;
                        }
                    } else {
                        let ch = input[i..].chars().next()?;
                        s.push(ch);
                        i += ch.len_utf8();
                    }
                }
                if !closed {
                    return None;
                }
                tokens.push(SqlToken::Ident(s));
            }
            b'-' | b'+' if i + 1 < len && bytes[i + 1].is_ascii_digit() => {
                let start = i;
                i += 1;
                while i < len && (bytes[i].is_ascii_digit() || bytes[i] == b'.') {
                    i += 1;
                }
                tokens.push(SqlToken::NumberLit(input[start..i].to_string()));
            }
            b'0'..=b'9' => {
                let start = i;
                while i < len && (bytes[i].is_ascii_digit() || bytes[i] == b'.') {
                    i += 1;
                }
                tokens.push(SqlToken::NumberLit(input[start..i].to_string()));
            }
            c if c.is_ascii_alphabetic() || c == b'_' => {
                let start = i;
                while i < len && (bytes[i].is_ascii_alphanumeric() || bytes[i] == b'_') {
                    i += 1;
                }
                // Handle qualified identifiers like `t.p` by taking the last segment.
                let mut ident = input[start..i].to_string();
                while i < len && bytes[i] == b'.' {
                    i += 1;
                    if i >= len {
                        return None;
                    }
                    if bytes[i] == b'`' || bytes[i] == b'"' {
                        let quote = bytes[i];
                        i += 1;
                        let mut seg = String::new();
                        let mut closed = false;
                        while i < len {
                            if bytes[i] == quote {
                                i += 1;
                                closed = true;
                                break;
                            }
                            let ch = input[i..].chars().next()?;
                            seg.push(ch);
                            i += ch.len_utf8();
                        }
                        if !closed {
                            return None;
                        }
                        ident = seg;
                    } else if bytes[i].is_ascii_alphabetic() || bytes[i] == b'_' {
                        let seg_start = i;
                        while i < len && (bytes[i].is_ascii_alphanumeric() || bytes[i] == b'_') {
                            i += 1;
                        }
                        ident = input[seg_start..i].to_string();
                    } else {
                        return None;
                    }
                }
                tokens.push(SqlToken::Ident(ident));
            }
            _ => return None,
        }
    }
    Some(tokens)
}

struct PartitionExprParser<'a> {
    tokens: &'a [SqlToken],
    pos: usize,
    partition_columns: &'a [String],
    logical_schema: &'a datafusion::arrow::datatypes::Schema,
}

impl<'a> PartitionExprParser<'a> {
    fn peek(&self) -> Option<&SqlToken> {
        self.tokens.get(self.pos)
    }

    fn next(&mut self) -> Option<&SqlToken> {
        let tok = self.tokens.get(self.pos)?;
        self.pos += 1;
        Some(tok)
    }

    fn eat_keyword(&mut self, kw: &str) -> bool {
        if let Some(SqlToken::Ident(s)) = self.peek()
            && s.eq_ignore_ascii_case(kw)
        {
            self.pos += 1;
            true
        } else {
            false
        }
    }

    fn parse_or(&mut self) -> Option<Expr> {
        let mut left = self.parse_and()?;
        while self.eat_keyword("OR") {
            let right = self.parse_and()?;
            left = left.or(right);
        }
        Some(left)
    }

    fn parse_and(&mut self) -> Option<Expr> {
        let mut left = self.parse_not()?;
        while self.eat_keyword("AND") {
            let right = self.parse_not()?;
            left = left.and(right);
        }
        Some(left)
    }

    fn parse_not(&mut self) -> Option<Expr> {
        if self.eat_keyword("NOT") {
            let inner = self.parse_not()?;
            Some(Expr::Not(Box::new(inner)))
        } else {
            self.parse_predicate()
        }
    }

    fn parse_predicate(&mut self) -> Option<Expr> {
        if matches!(self.peek(), Some(SqlToken::LParen)) {
            self.next();
            let inner = self.parse_or()?;
            if !matches!(self.next(), Some(SqlToken::RParen)) {
                return None;
            }
            return Some(inner);
        }

        let lhs = self.parse_atom()?;

        if self.eat_keyword("IS") {
            let negated = self.eat_keyword("NOT");
            if self.eat_keyword("NULL") {
                return Some(if negated {
                    lhs.is_not_null()
                } else {
                    lhs.is_null()
                });
            }
            return None;
        }

        let negated = self.eat_keyword("NOT");
        if self.eat_keyword("IN") {
            if !matches!(self.next(), Some(SqlToken::LParen)) {
                return None;
            }
            let mut list = Vec::new();
            loop {
                list.push(self.parse_typed_literal_for(&lhs)?);
                match self.next() {
                    Some(SqlToken::Comma) => continue,
                    Some(SqlToken::RParen) => break,
                    _ => return None,
                }
            }
            return Some(lhs.in_list(list, negated));
        }

        if self.eat_keyword("BETWEEN") {
            let low = self.parse_typed_literal_for(&lhs)?;
            if !self.eat_keyword("AND") {
                return None;
            }
            let high = self.parse_typed_literal_for(&lhs)?;
            return Some(Expr::Between(datafusion::logical_expr::expr::Between::new(
                Box::new(lhs),
                negated,
                Box::new(low),
                Box::new(high),
            )));
        }

        if negated {
            return None;
        }

        let op = match self.peek() {
            Some(SqlToken::Eq) => Operator::Eq,
            Some(SqlToken::NotEq) => Operator::NotEq,
            Some(SqlToken::Lt) => Operator::Lt,
            Some(SqlToken::LtEq) => Operator::LtEq,
            Some(SqlToken::Gt) => Operator::Gt,
            Some(SqlToken::GtEq) => Operator::GtEq,
            _ => return Some(lhs),
        };
        self.next();

        let rhs = if let Expr::Column(_) = &lhs {
            self.parse_typed_literal_for(&lhs)?
        } else {
            self.parse_atom()?
        };

        Some(Expr::BinaryExpr(BinaryExpr::new(
            Box::new(lhs),
            op,
            Box::new(rhs),
        )))
    }

    fn parse_atom(&mut self) -> Option<Expr> {
        match self.next()?.clone() {
            SqlToken::Ident(name) => {
                if name.eq_ignore_ascii_case("TRUE") {
                    Some(lit(true))
                } else if name.eq_ignore_ascii_case("FALSE") {
                    Some(lit(false))
                } else if name.eq_ignore_ascii_case("NULL") {
                    Some(lit(ScalarValue::Null))
                } else {
                    // Resolve case-insensitively against partition columns.
                    let canonical = self
                        .partition_columns
                        .iter()
                        .find(|p| p.eq_ignore_ascii_case(&name))?;
                    Some(col(canonical.as_str()))
                }
            }
            SqlToken::StringLit(s) => Some(lit(s)),
            SqlToken::NumberLit(n) => {
                if let Ok(i) = n.parse::<i64>() {
                    Some(lit(i))
                } else if let Ok(f) = n.parse::<f64>() {
                    Some(lit(f))
                } else {
                    None
                }
            }
            _ => None,
        }
    }

    fn parse_typed_literal_for(&mut self, lhs: &Expr) -> Option<Expr> {
        let data_type = match lhs {
            Expr::Column(Column { name, .. }) => self
                .logical_schema
                .field_with_name(name)
                .ok()
                .map(|f| f.data_type().clone()),
            _ => None,
        };
        match self.next()?.clone() {
            SqlToken::StringLit(s) => {
                if let Some(dt) = data_type
                    && let Ok(scalar) = parse_optional_partition_value(Some(s.as_str()), &dt)
                {
                    return Some(lit(scalar));
                }
                Some(lit(s))
            }
            SqlToken::NumberLit(n) => {
                if let Some(dt) = data_type
                    && let Ok(scalar) = parse_optional_partition_value(Some(n.as_str()), &dt)
                {
                    return Some(lit(scalar));
                }
                if let Ok(i) = n.parse::<i64>() {
                    Some(lit(i))
                } else if let Ok(f) = n.parse::<f64>() {
                    Some(lit(f))
                } else {
                    None
                }
            }
            SqlToken::Ident(name) => {
                if name.eq_ignore_ascii_case("TRUE") {
                    Some(lit(true))
                } else if name.eq_ignore_ascii_case("FALSE") {
                    Some(lit(false))
                } else if name.eq_ignore_ascii_case("NULL") {
                    Some(lit(ScalarValue::Null))
                } else {
                    let canonical = self
                        .partition_columns
                        .iter()
                        .find(|p| p.eq_ignore_ascii_case(&name))?;
                    Some(col(canonical.as_str()))
                }
            }
            _ => None,
        }
    }
}

fn parse_simple_sql_expr(
    sql: &str,
    partition_columns: &[String],
    logical_schema: &datafusion::arrow::datatypes::Schema,
) -> Option<Expr> {
    let tokens = tokenize_sql_expr(sql)?;
    if tokens.is_empty() {
        return None;
    }
    let mut parser = PartitionExprParser {
        tokens: &tokens,
        pos: 0,
        partition_columns,
        logical_schema,
    };
    let expr = parser.parse_or()?;
    if parser.pos != tokens.len() {
        return None;
    }
    Some(expr)
}

fn is_deterministic_partition_expr(partition_cols: &[String], expr: &Expr) -> bool {
    let mut valid = true;
    let mut has_column = false;
    let _ = expr.apply(|node| match node {
        Expr::Column(Column { name, .. }) => {
            has_column = true;
            valid &= partition_cols.iter().any(|p| p == name);
            if valid {
                Ok(TreeNodeRecursion::Jump)
            } else {
                Ok(TreeNodeRecursion::Stop)
            }
        }
        Expr::BinaryExpr(BinaryExpr { op, .. }) => {
            valid &= matches!(
                op,
                Operator::And
                    | Operator::Or
                    | Operator::NotEq
                    | Operator::Eq
                    | Operator::Gt
                    | Operator::GtEq
                    | Operator::Lt
                    | Operator::LtEq
                    | Operator::IsDistinctFrom
                    | Operator::IsNotDistinctFrom
            );
            if valid {
                Ok(TreeNodeRecursion::Continue)
            } else {
                Ok(TreeNodeRecursion::Stop)
            }
        }
        Expr::Literal(..)
        | Expr::Not(_)
        | Expr::IsNotNull(_)
        | Expr::IsNull(_)
        | Expr::IsTrue(_)
        | Expr::IsNotTrue(_)
        | Expr::IsFalse(_)
        | Expr::IsNotFalse(_)
        | Expr::Between(_)
        | Expr::InList(_)
        | Expr::Cast(_)
        | Expr::TryCast(_) => Ok(TreeNodeRecursion::Continue),
        _ => {
            valid = false;
            Ok(TreeNodeRecursion::Stop)
        }
    });
    valid && has_column
}

fn any_add_matches_partition_predicate(
    snapshot: &DeltaSnapshot,
    adds: &[Add],
    predicate_sql: &str,
) -> bool {
    if adds.is_empty() {
        return false;
    }
    let Some(partition_expr) = extract_partition_predicate(snapshot, predicate_sql) else {
        // Conservatively treat unpartitioned tables or unprunable predicates as matching all files.
        return true;
    };
    let Ok(logical_schema) = snapshot.input_schema() else {
        return true;
    };
    let session = SessionContext::new();
    let Ok(mask) = partition_filter_mask(
        &session.state(),
        snapshot,
        logical_schema.as_ref(),
        adds,
        partition_expr,
    ) else {
        return true;
    };
    (0..mask.len()).any(|idx| !mask.is_null(idx) && mask.value(idx))
}

fn any_remove_matches_partition_predicate(
    snapshot: &DeltaSnapshot,
    removes: &[Remove],
    predicate_sql: &str,
) -> bool {
    if removes.is_empty() {
        return false;
    }
    // If any Remove lacks partition_values, conservatively assume conflict.
    let mut synthetic_adds = Vec::with_capacity(removes.len());
    for remove in removes {
        let Some(partition_values) = &remove.partition_values else {
            return true;
        };
        synthetic_adds.push(Add {
            path: remove.path.clone(),
            partition_values: partition_values.clone(),
            size: remove.size.unwrap_or(0),
            modification_time: 0,
            data_change: remove.data_change,
            stats: None,
            tags: None,
            deletion_vector: remove.deletion_vector.clone(),
            base_row_id: None,
            default_row_commit_version: None,
            clustering_provider: None,
            commit_version: None,
            commit_timestamp: None,
        });
    }
    any_add_matches_partition_predicate(snapshot, &synthetic_adds, predicate_sql)
}

fn read_files_matching_partition_predicate(
    snapshot: &DeltaSnapshot,
    predicate_sql: &str,
) -> HashSet<LogicalFileKey> {
    let adds = snapshot.adds();
    let Some(partition_expr) = extract_partition_predicate(snapshot, predicate_sql) else {
        return adds
            .iter()
            .map(|f| logical_file_key(&f.path, f.deletion_vector.as_ref()))
            .collect();
    };
    let Ok(logical_schema) = snapshot.input_schema() else {
        return adds
            .iter()
            .map(|f| logical_file_key(&f.path, f.deletion_vector.as_ref()))
            .collect();
    };
    let session = SessionContext::new();
    let Ok(mask) = partition_filter_mask(
        &session.state(),
        snapshot,
        logical_schema.as_ref(),
        adds,
        partition_expr,
    ) else {
        return adds
            .iter()
            .map(|f| logical_file_key(&f.path, f.deletion_vector.as_ref()))
            .collect();
    };
    adds.iter()
        .enumerate()
        .filter(|(idx, _)| !mask.is_null(*idx) && mask.value(*idx))
        .map(|(_, f)| logical_file_key(&f.path, f.deletion_vector.as_ref()))
        .collect()
}

fn add_partition_key(snapshot: &DeltaSnapshot, add: &Add) -> Option<Vec<ScalarValue>> {
    let logical_schema = snapshot.input_schema().ok()?;
    let partition_fields = snapshot.physical_partition_columns();
    if partition_fields.is_empty() {
        return None;
    }
    let mut key = Vec::with_capacity(partition_fields.len());
    for column in partition_fields {
        let field = logical_schema.field_with_name(&column.logical_name).ok()?;
        let raw = add
            .partition_values
            .get(&column.physical_name)
            .and_then(|v| v.as_deref());
        let scalar = parse_optional_partition_value(raw, field.data_type()).ok()?;
        let normalized = match scalar {
            ScalarValue::Float32(Some(0.0)) => ScalarValue::Float32(Some(0.0)),
            ScalarValue::Float64(Some(0.0)) => ScalarValue::Float64(Some(0.0)),
            value => value,
        };
        key.push(normalized);
    }
    Some(key)
}

fn any_add_matches_partition_keys(
    snapshot: &DeltaSnapshot,
    adds: &[Add],
    keys: &HashSet<Vec<ScalarValue>>,
) -> bool {
    if adds.is_empty() || keys.is_empty() {
        return false;
    }
    adds.iter().any(|add| match add_partition_key(snapshot, add) {
        Some(key) => keys.contains(&key),
        // Conservatively treat unparseable partition keys as matching.
        None => true,
    })
}

fn read_files_matching_partition_keys(
    snapshot: &DeltaSnapshot,
    keys: &HashSet<Vec<ScalarValue>>,
) -> HashSet<LogicalFileKey> {
    snapshot
        .adds()
        .iter()
        .filter(|add| match add_partition_key(snapshot, add) {
            Some(key) => keys.contains(&key),
            None => true,
        })
        .map(|f| logical_file_key(&f.path, f.deletion_vector.as_ref()))
        .collect()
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
// detection by skipping the
// [ConflictChecker::check_for_added_files_that_should_have_been_read_by_current_txn] check i.e.
// don't worry about concurrent appends.
//
// We can also use SnapshotIsolation for empty transactions. e.g. consider a commit:
// t0 - Initial state of table
// t1 - Q1, Q2 starts
// t2 - Q1 commits
// t3 - Q2 is empty and wants to commit.
// In this scenario, we can always allow Q2 to commit without worrying about new files
// generated by Q1.
//
// The final order which satisfies both Serializability and WriteSerializability is: Q2, Q1.
// Note that Metadata-only update transactions shouldn't be considered empty.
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
            CommitAction::Add(act) => {
                if act.data_change {
                    data_changed = true;
                }
            }
            CommitAction::Remove(rem) => {
                if rem.data_change {
                    data_changed = true;
                }
            }
            CommitAction::Cdc(cdc) => {
                if cdc.data_change {
                    data_changed = true;
                }
            }
            CommitAction::Protocol(_)
            | CommitAction::Metadata(_)
            | CommitAction::Txn(_)
            | CommitAction::DomainMetadata(_) => {
                has_non_file_actions = true;
            }
        }
    }

    if has_non_file_actions {
        // If incompatible non-file actions are present (e.g. METADATA, PROTOCOL, TXN),
        // do not downgrade the isolation level.
        return false;
    }

    match isolation_level {
        IsolationLevel::Serializable => !data_changed,
        IsolationLevel::WriteSerializable => !data_changed && !operation.changes_data(),
        IsolationLevel::SnapshotIsolation => false, // already at snapshot isolation; no downgrade needed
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
    use crate::spec::{DataType, StructField, StructType, TableFeature};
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
        // Reload with require_files = true so read_snapshot.adds() is populated.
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
        let optimize_op = DeltaOperation::Optimize { predicate: None };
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

        // Metadata action prevents downgrade even when data_change = false.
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

        // Winning commit upgrades minWriterVersion from 2 to 5 -> must conflict!
        let winning = winning_summary(vec![Action::Protocol(Protocol::new(1, 5, None, None))], false);
        let checker = ConflictChecker::new(
            TransactionInfo::new(&snapshot, &current_actions, &scope),
            winning,
            None,
        );
        assert!(matches!(
            checker.check_conflicts(),
            Err(CommitConflictError::ProtocolChanged(_))
        ));

        // Winning commit adds a table feature (v3/v7) -> must conflict!
        let winning_v7 = winning_summary(
            vec![Action::Protocol(Protocol::new(
                3,
                7,
                Some(vec![TableFeature::DeletionVectors]),
                Some(vec![TableFeature::DeletionVectors]),
            ))],
            false,
        );
        let checker_v7 = ConflictChecker::new(
            TransactionInfo::new(&snapshot, &current_actions, &scope),
            winning_v7,
            None,
        );
        assert!(matches!(
            checker_v7.check_conflicts(),
            Err(CommitConflictError::ProtocolChanged(_))
        ));
    }

    #[tokio::test]
    async fn identical_metadata_updates_still_conflict() {
        let snapshot = create_test_snapshot(vec![], IsolationLevel::SnapshotIsolation, vec![]).await;
        let same_metadata = snapshot.metadata().clone();
        let current_actions = vec![
            CommitAction::Metadata(same_metadata.clone()),
            CommitAction::Add(test_add("a.parquet", None, true)),
        ];
        let scope = CommitReadScope::None;
        let winning = winning_summary(vec![Action::Metadata(same_metadata)], false);
        let checker = ConflictChecker::new(
            TransactionInfo::new(&snapshot, &current_actions, &scope),
            winning,
            None,
        );
        assert!(matches!(
            checker.check_conflicts(),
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
        let current_actions = vec![CommitAction::Remove(test_remove("p=1/f1.parquet", Some("1"), true))];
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

            // 1. Disjoint blind append to p=2 -> always OK.
            let win_append_p2 =
                winning_summary(vec![Action::Add(test_add("p=2/new.parquet", Some("2"), true))], true);
            let checker = ConflictChecker::new(
                TransactionInfo::new(&snapshot, &current_actions, &scope),
                win_append_p2,
                Some(&delete_p1),
            );
            assert!(checker.check_conflicts().is_ok(), "isolation={isolation:?}");

            // 2. Overlapping blind append to p=1 -> conflict only under Serializable.
            let win_append_p1 =
                winning_summary(vec![Action::Add(test_add("p=1/new.parquet", Some("1"), true))], true);
            let checker = ConflictChecker::new(
                TransactionInfo::new(&snapshot, &current_actions, &scope),
                win_append_p1,
                Some(&delete_p1),
            );
            match isolation {
                IsolationLevel::Serializable => assert!(matches!(
                    checker.check_conflicts(),
                    Err(CommitConflictError::ConcurrentAppend)
                )),
                IsolationLevel::WriteSerializable | IsolationLevel::SnapshotIsolation => {
                    assert!(checker.check_conflicts().is_ok(), "isolation={isolation:?}");
                }
            }

            // 3. Overlapping non-blind add to p=1 -> conflict under Serializable and WriteSerializable.
            let win_changed_p1 = winning_summary(
                vec![Action::Add(test_add("p=1/rewritten.parquet", Some("1"), true))],
                false,
            );
            let checker = ConflictChecker::new(
                TransactionInfo::new(&snapshot, &current_actions, &scope),
                win_changed_p1,
                Some(&delete_p1),
            );
            match isolation {
                IsolationLevel::Serializable | IsolationLevel::WriteSerializable => {
                    assert!(matches!(
                        checker.check_conflicts(),
                        Err(CommitConflictError::ConcurrentAppend)
                    ));
                }
                IsolationLevel::SnapshotIsolation => {
                    assert!(checker.check_conflicts().is_ok());
                }
            }

            // 4. Disjoint delete on p=2 -> always OK!
            let win_delete_p2 = winning_summary(
                vec![Action::Remove(test_remove("p=2/f2.parquet", Some("2"), true))],
                false,
            );
            let checker = ConflictChecker::new(
                TransactionInfo::new(&snapshot, &current_actions, &scope),
                win_delete_p2,
                Some(&delete_p1),
            );
            assert!(checker.check_conflicts().is_ok(), "isolation={isolation:?}");

            // 5. Overlapping delete on p=1 (same file) -> always conflicts!
            let win_delete_p1 = winning_summary(
                vec![Action::Remove(test_remove("p=1/f1.parquet", Some("1"), true))],
                false,
            );
            let checker = ConflictChecker::new(
                TransactionInfo::new(&snapshot, &current_actions, &scope),
                win_delete_p1,
                Some(&delete_p1),
            );
            assert!(matches!(
                checker.check_conflicts(),
                Err(
                    CommitConflictError::ConcurrentDeleteRead
                        | CommitConflictError::ConcurrentDeleteDelete
                )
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
        let current_actions = vec![CommitAction::Remove(test_remove("p=1/f1.parquet", Some("1"), true))];

        // Conjunction `p = 1 AND id > 5`: extracts `p = 1`, so append to p=2 is disjoint -> OK.
        let conj_scope = CommitReadScope::Predicate("p = 1 AND id > 5".to_string());
        let win_p2 =
            winning_summary(vec![Action::Add(test_add("p=2/new.parquet", Some("2"), true))], true);
        let checker = ConflictChecker::new(
            TransactionInfo::new(&snapshot, &current_actions, &conj_scope),
            win_p2,
            Some(&DeltaOperation::Delete {
                predicate: Some("p = 1 AND id > 5".to_string()),
            }),
        );
        assert!(checker.check_conflicts().is_ok());

        // Disjunction `p = 1 OR id > 5`: cannot be pruned by partition alone -> conflicts with p=2!
        let disj_scope = CommitReadScope::Predicate("p = 1 OR id > 5".to_string());
        let win_p2 =
            winning_summary(vec![Action::Add(test_add("p=2/new.parquet", Some("2"), true))], true);
        let checker = ConflictChecker::new(
            TransactionInfo::new(&snapshot, &current_actions, &disj_scope),
            win_p2,
            Some(&DeltaOperation::Delete {
                predicate: Some("p = 1 OR id > 5".to_string()),
            }),
        );
        assert!(matches!(
            checker.check_conflicts(),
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

        // Concurrent overwrite of p=2 -> OK!
        let win_p2 = winning_summary(
            vec![
                Action::Remove(test_remove("p=2/f2.parquet", Some("2"), true)),
                Action::Add(test_add("p=2/new2.parquet", Some("2"), true)),
            ],
            false,
        );
        let checker = ConflictChecker::new(
            TransactionInfo::new(&snapshot, &current_actions, &scope),
            win_p2,
            Some(&op),
        );
        assert!(checker.check_conflicts().is_ok());

        // Concurrent append to p=1 -> ConcurrentAppend!
        let win_p1 =
            winning_summary(vec![Action::Add(test_add("p=1/other.parquet", Some("1"), true))], true);
        let checker = ConflictChecker::new(
            TransactionInfo::new(&snapshot, &current_actions, &scope),
            win_p1,
            Some(&op),
        );
        assert!(matches!(
            checker.check_conflicts(),
            Err(CommitConflictError::ConcurrentAppend)
        ));
    }
}
