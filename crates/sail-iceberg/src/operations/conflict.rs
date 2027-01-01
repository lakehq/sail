// SPDX-License-Identifier: Apache-2.0

use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::time::{Duration, Instant};

use datafusion_common::{DataFusionError, Result, plan_err};
use sail_common_datafusion::datasource::RowLevelCommand;
use serde::{Deserialize, Serialize};

use crate::datasource::predicate::Predicate;
use crate::io::{StoreContext, load_manifest, load_snapshot_manifest_list};
use crate::operations::SnapshotUpdateKind;
use crate::spec::manifest::ManifestStatus;
use crate::spec::manifest_list::ManifestContentType;
use crate::spec::transform::Transform;
use crate::spec::types::values::{Datum, PrimitiveLiteral};
use crate::spec::{
    DataContentType, DataFile, Literal, Operation, PartitionKey, PartitionSpec,
    Schema as IcebergSchema, Snapshot, StructType, TableMetadata, Type,
};
use crate::table::files::inherit_manifest_entries;

pub(crate) const COMMIT_NUM_RETRIES: &str = "commit.retry.num-retries";
pub(crate) const COMMIT_MIN_RETRY_WAIT_MS: &str = "commit.retry.min-wait-ms";
pub(crate) const COMMIT_MAX_RETRY_WAIT_MS: &str = "commit.retry.max-wait-ms";
pub(crate) const COMMIT_TOTAL_RETRY_TIME_MS: &str = "commit.retry.total-timeout-ms";

pub(crate) const WRITE_DELETE_ISOLATION_LEVEL: &str = "write.delete.isolation-level";
pub(crate) const WRITE_UPDATE_ISOLATION_LEVEL: &str = "write.update.isolation-level";
pub(crate) const WRITE_MERGE_ISOLATION_LEVEL: &str = "write.merge.isolation-level";

/// Field ID of the `file_path` column in Iceberg position delete files (spec v2).
const POSITION_DELETE_FILE_PATH_FIELD_ID: i32 = 2_147_483_546;

/// Apache Iceberg row-level concurrency isolation level (`serializable` vs `snapshot`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum IsolationLevel {
    Serializable,
    Snapshot,
}

impl IsolationLevel {
    pub fn parse(property: &str, value: &str) -> Result<Self> {
        if value.eq_ignore_ascii_case("serializable") {
            Ok(Self::Serializable)
        } else if value.eq_ignore_ascii_case("snapshot") {
            Ok(Self::Snapshot)
        } else {
            plan_err!(
                "Unknown Iceberg isolation level for `{property}`: {value}; expected `serializable` or `snapshot`"
            )
        }
    }

    pub fn property_for_command(command: RowLevelCommand) -> &'static str {
        match command {
            RowLevelCommand::Truncate | RowLevelCommand::Delete => WRITE_DELETE_ISOLATION_LEVEL,
            RowLevelCommand::Update => WRITE_UPDATE_ISOLATION_LEVEL,
            RowLevelCommand::Merge => WRITE_MERGE_ISOLATION_LEVEL,
        }
    }

    /// Resolve the effective isolation level for a row-level command from table properties.
    /// Defaults to `Serializable` per the Apache Iceberg specification.
    pub fn for_command(
        properties: &HashMap<String, String>,
        command: RowLevelCommand,
    ) -> Result<Self> {
        let property = Self::property_for_command(command);
        match properties.get(property) {
            Some(value) => Self::parse(property, value),
            None => Ok(Self::Serializable),
        }
    }
}

/// Configuration for Apache Iceberg row-level concurrency isolation validation.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RowLevelConflictValidation {
    /// Row-level command (`Delete`, `Update`, `Merge`, `Truncate`) used to resolve
    /// `write.<op>.isolation-level` from table properties at commit time.
    pub command: RowLevelCommand,
    /// Optional explicit isolation level override; when `None`, resolved from table properties.
    pub isolation_level: Option<IsolationLevel>,
    /// Conflict detection filter evaluated against concurrently added data files under
    /// `Serializable` isolation (and partition-scoped delete files). `None` means unfiltered
    /// (matches every row/file).
    pub(crate) conflict_detection_filter: Option<Predicate>,
}

impl RowLevelConflictValidation {
    pub(crate) fn new(
        command: RowLevelCommand,
        conflict_detection_filter: Option<Predicate>,
    ) -> Self {
        Self {
            command,
            isolation_level: None,
            conflict_detection_filter,
        }
    }

    pub fn with_isolation_level(mut self, isolation_level: IsolationLevel) -> Self {
        self.isolation_level = Some(isolation_level);
        self
    }

    pub fn resolve_isolation_level(
        &self,
        properties: &HashMap<String, String>,
    ) -> Result<IsolationLevel> {
        match self.isolation_level {
            Some(level) => Ok(level),
            None => IsolationLevel::for_command(properties, self.command),
        }
    }
}

pub(crate) const DEFAULT_COMMIT_NUM_RETRIES: usize = 20;
pub(crate) const DEFAULT_COMMIT_MIN_RETRY_WAIT_MS: u64 = 100;
pub(crate) const DEFAULT_COMMIT_MAX_RETRY_WAIT_MS: u64 = 60_000;
pub(crate) const DEFAULT_COMMIT_TOTAL_RETRY_TIME_MS: u64 = 1_800_000;

/// Retry and exponential-backoff configuration for Iceberg OCC commits.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct CommitRetryPolicy {
    pub num_retries: usize,
    pub min_wait_ms: u64,
    pub max_wait_ms: u64,
    pub total_timeout_ms: u64,
}

impl Default for CommitRetryPolicy {
    fn default() -> Self {
        Self {
            num_retries: DEFAULT_COMMIT_NUM_RETRIES,
            min_wait_ms: DEFAULT_COMMIT_MIN_RETRY_WAIT_MS,
            max_wait_ms: DEFAULT_COMMIT_MAX_RETRY_WAIT_MS,
            total_timeout_ms: DEFAULT_COMMIT_TOTAL_RETRY_TIME_MS,
        }
    }
}

impl CommitRetryPolicy {
    pub(crate) fn from_properties(properties: &HashMap<String, String>) -> Self {
        let defaults = Self::default();
        let num_retries = properties
            .get(COMMIT_NUM_RETRIES)
            .and_then(|v| v.trim().parse::<usize>().ok())
            .unwrap_or(defaults.num_retries);
        let min_wait_ms = properties
            .get(COMMIT_MIN_RETRY_WAIT_MS)
            .and_then(|v| v.trim().parse::<u64>().ok())
            .unwrap_or(defaults.min_wait_ms);
        let max_wait_ms = properties
            .get(COMMIT_MAX_RETRY_WAIT_MS)
            .and_then(|v| v.trim().parse::<u64>().ok())
            .unwrap_or(defaults.max_wait_ms)
            .max(min_wait_ms);
        let total_timeout_ms = properties
            .get(COMMIT_TOTAL_RETRY_TIME_MS)
            .and_then(|v| v.trim().parse::<u64>().ok())
            .unwrap_or(defaults.total_timeout_ms);
        Self {
            num_retries,
            min_wait_ms,
            max_wait_ms,
            total_timeout_ms,
        }
    }

    pub(crate) fn max_attempts(&self) -> usize {
        self.num_retries.saturating_add(1)
    }

    pub(crate) fn remaining_timeout(&self, started: Instant) -> Option<Duration> {
        Duration::from_millis(self.total_timeout_ms)
            .checked_sub(started.elapsed())
            .filter(|remaining| !remaining.is_zero())
    }

    pub(crate) fn backoff_duration(&self, attempt: usize) -> Duration {
        if self.min_wait_ms == 0 || self.max_wait_ms == 0 {
            return Duration::ZERO;
        }
        let exp = 2u64.saturating_pow(attempt.saturating_sub(1).min(20) as u32);
        let cap = self.min_wait_ms.saturating_mul(exp).min(self.max_wait_ms);
        // Full jitter in [0, cap] to spread concurrent writers evenly under contention.
        let bytes = *uuid::Uuid::new_v4().as_bytes();
        let random = u64::from_le_bytes([
            bytes[0], bytes[1], bytes[2], bytes[3], bytes[4], bytes[5], bytes[6], bytes[7],
        ]);
        let delay_ms = cap.checked_add(1).map_or(random, |bound| random % bound);
        Duration::from_millis(delay_ms)
    }

    /// Wait for the retry backoff bounded by the remaining total timeout budget.
    ///
    /// Returns `true` if another attempt is still within both the retry count and total timeout
    /// budget after waiting, or `false` if retrying must stop.
    pub(crate) async fn wait_for_retry(&self, attempt: usize, started: Instant) -> bool {
        if attempt >= self.max_attempts() {
            return false;
        }
        let Some(remaining) = self.remaining_timeout(started) else {
            return false;
        };
        let duration = self.backoff_duration(attempt).min(remaining);
        if !duration.is_zero() {
            if tokio::runtime::Handle::try_current().is_ok() {
                tokio::time::sleep(duration).await;
            } else {
                std::thread::sleep(duration);
            }
        }
        self.remaining_timeout(started).is_some()
    }
}

/// Predicate captured at planning time for predicate overwrites (`OverwriteIf`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct OverwriteFilter {
    pub(crate) predicate: Predicate,
}

impl OverwriteFilter {
    pub(crate) fn new(predicate: Predicate) -> Self {
        Self { predicate }
    }

    pub fn from_json(json: &str) -> Result<Self> {
        serde_json::from_str(json).map_err(|error| {
            DataFusionError::Plan(format!("invalid Iceberg overwrite filter: {error}"))
        })
    }

    pub fn to_json(&self) -> Result<String> {
        serde_json::to_string(self).map_err(|error| {
            DataFusionError::Plan(format!(
                "failed to encode Iceberg overwrite filter: {error}"
            ))
        })
    }

    pub(crate) fn predicate(&self) -> &Predicate {
        &self.predicate
    }

    pub(crate) fn may_match_data_file(
        &self,
        file: &DataFile,
        spec: Option<&PartitionSpec>,
    ) -> bool {
        self.predicate.raw_file_may_match(file, spec, false)
    }

    pub(crate) fn may_match_delete_file(
        &self,
        file: &DataFile,
        spec: Option<&PartitionSpec>,
        removed_data_file_paths: &HashSet<&str>,
    ) -> bool {
        if let Some(referenced) = crate::spec::delete_index::referenced_path(file)
            && removed_data_file_paths.contains(referenced)
        {
            return true;
        }
        match spec {
            Some(spec) => self.predicate.partition(spec, &file.partition).may_match(),
            None => true,
        }
    }
}

pub(crate) fn is_unpartitioned_spec(spec: &PartitionSpec) -> bool {
    spec.fields().is_empty()
        || spec
            .fields()
            .iter()
            .all(|field| matches!(field.transform, Transform::Void))
}

pub(crate) fn canonical_partition_key(
    file: &DataFile,
    partition_type: &StructType,
) -> Result<PartitionKey> {
    let values = file
        .partition
        .iter()
        .zip(partition_type.fields())
        .map(|(value, field)| {
            let Some(Literal::Primitive(value)) = value else {
                return match value {
                    None => Ok(None),
                    Some(_) => Err(DataFusionError::Plan(
                        "Iceberg partition values must be primitive literals".to_string(),
                    )),
                };
            };
            let Type::Primitive(expected_type) = field.field_type.as_ref() else {
                return Err(DataFusionError::Plan(
                    "Iceberg partition fields must have primitive result types".to_string(),
                ));
            };
            let value = expected_type
                .promote_literal(value)
                .ok_or_else(|| {
                    DataFusionError::Plan(format!(
                        "Iceberg partition value {value:?} is incompatible with {expected_type}"
                    ))
                })?
                .into_owned();
            Ok(Some(Literal::Primitive(value)))
        })
        .collect::<Result<Vec<_>>>()?;
    Ok(PartitionKey::new(file.partition_spec_id, &values))
}

/// Return all snapshots strictly after `starting_snapshot_id` along the current branch ancestry.
///
/// Mirrors Apache Iceberg `MergingSnapshotProducer.validationHistory`: if `starting_snapshot_id`
/// is not an ancestor of the current snapshot (e.g. concurrent rollback or expiration), returns
/// a conflict error.
pub(crate) fn snapshots_since<'a>(
    table_meta: &'a TableMetadata,
    target: &crate::wap::SnapshotCommitTarget,
    starting_snapshot_id: Option<i64>,
) -> Result<Vec<&'a Snapshot>> {
    let starting_snapshot_id = starting_snapshot_id.filter(|id| *id >= 0);
    let Some(current) = crate::wap::target_snapshot(table_meta, target)? else {
        return match starting_snapshot_id {
            None => Ok(Vec::new()),
            Some(expected) => plan_err!(
                "Iceberg commit failed: cannot determine history between starting snapshot Some({expected}) and empty table"
            ),
        };
    };

    if Some(current.snapshot_id) == starting_snapshot_id {
        return Ok(Vec::new());
    }

    let mut intervening = Vec::new();
    let mut visited = HashSet::new();
    let mut cursor = Some(current);

    while let Some(snapshot) = cursor {
        if Some(snapshot.snapshot_id) == starting_snapshot_id {
            return Ok(intervening);
        }
        if !visited.insert(snapshot.snapshot_id) {
            return plan_err!(
                "Iceberg commit failed: detected cycle in snapshot ancestry at snapshot {}",
                snapshot.snapshot_id
            );
        }
        intervening.push(snapshot);
        let parent_id = snapshot.parent_snapshot_id;
        if parent_id == starting_snapshot_id {
            return Ok(intervening);
        }
        cursor = parent_id.and_then(|parent_id| {
            table_meta
                .snapshots
                .iter()
                .find(|s| s.snapshot_id == parent_id)
        });
    }

    plan_err!(
        "Iceberg commit failed: cannot determine history between starting snapshot {:?} and the last known ancestor {:?}",
        starting_snapshot_id,
        intervening.last().map(|s| s.snapshot_id)
    )
}

/// Validate that no intervening snapshot since `starting_snapshot_id` added or deleted data files
/// or added delete files in any partition touched by a dynamic partition overwrite.
pub(crate) async fn validate_dynamic_partition_overwrite(
    store_ctx: &StoreContext,
    table_meta: &TableMetadata,
    target: &crate::wap::SnapshotCommitTarget,
    starting_snapshot_id: Option<i64>,
    added_data_files: &[DataFile],
    default_spec: &PartitionSpec,
    schema: &IcebergSchema,
) -> Result<()> {
    if added_data_files.is_empty() {
        return Ok(());
    }
    let intervening = snapshots_since(table_meta, target, starting_snapshot_id)?;
    if intervening.is_empty() {
        return Ok(());
    }

    let default_spec_id = default_spec.spec_id();
    let partition_field_count = default_spec.fields().len();
    if added_data_files.iter().any(|file| {
        file.partition_spec_id != default_spec_id || file.partition.len() != partition_field_count
    }) {
        return plan_err!(
            "dynamic partition overwrite produced files that do not match the default Iceberg partition spec {default_spec_id}"
        );
    }

    let unpartitioned = is_unpartitioned_spec(default_spec);
    let (partition_type, touched_partitions) = if unpartitioned {
        (None, HashSet::new())
    } else {
        let partition_type = default_spec
            .partition_type(schema)
            .map_err(DataFusionError::Plan)?;
        let touched = added_data_files
            .iter()
            .map(|file| canonical_partition_key(file, &partition_type))
            .collect::<Result<HashSet<_>>>()?;
        (Some(partition_type), touched)
    };

    let had_implicit_removal =
        validate_intervening_snapshots(store_ctx, &intervening, |file, kind, snapshot_id| {
            if unpartitioned {
                return plan_err!(
                    "Iceberg commit conflict: found conflicting {kind} file '{}' in unpartitioned table (snapshot {snapshot_id})",
                    file.file_path
                );
            }
            if file.partition_spec_id != default_spec_id
                || file.partition.len() != partition_field_count
            {
                return plan_err!(
                    "Iceberg commit conflict: found conflicting {kind} file '{}' with incomparable partition spec {} (snapshot {snapshot_id})",
                    file.file_path,
                    file.partition_spec_id
                );
            }
            let Some(partition_type) = partition_type.as_ref() else {
                return Ok(());
            };
            let key = canonical_partition_key(file, partition_type)?;
            if touched_partitions.contains(&key) {
                return plan_err!(
                    "Iceberg commit conflict: found conflicting {kind} file '{}' matching overwritten partition {:?} (snapshot {snapshot_id})",
                    file.file_path,
                    file.partition
                );
            }
            Ok(())
        })
        .await?;

    if had_implicit_removal {
        validate_starting_files_live(
            store_ctx,
            table_meta,
            target,
            starting_snapshot_id,
            |file| {
                if unpartitioned {
                    return Ok(true);
                }
                if file.partition_spec_id != default_spec_id
                    || file.partition.len() != partition_field_count
                {
                    return Ok(true);
                }
                let Some(partition_type) = partition_type.as_ref() else {
                    return Ok(false);
                };
                Ok(touched_partitions.contains(&canonical_partition_key(file, partition_type)?))
            },
        )
        .await?;
    }
    Ok(())
}

/// Validate that no intervening snapshot since `starting_snapshot_id` added or deleted data files
/// or added delete files matching a static predicate overwrite (`OverwriteIf`).
pub(crate) async fn validate_predicate_overwrite(
    store_ctx: &StoreContext,
    table_meta: &TableMetadata,
    target: &crate::wap::SnapshotCommitTarget,
    starting_snapshot_id: Option<i64>,
    overwrite_filter: &OverwriteFilter,
    removed_data_file_paths: &[String],
) -> Result<()> {
    let intervening = snapshots_since(table_meta, target, starting_snapshot_id)?;
    if intervening.is_empty() {
        return Ok(());
    }
    let partition_specs: HashMap<i32, &PartitionSpec> = table_meta
        .partition_specs
        .iter()
        .map(|spec| (spec.spec_id(), spec))
        .collect();
    let removed_paths: HashSet<&str> = removed_data_file_paths.iter().map(String::as_str).collect();

    validate_intervening_snapshots(store_ctx, &intervening, |file, kind, snapshot_id| {
        let spec = partition_specs.get(&file.partition_spec_id).copied();
        let conflicts = match kind {
            "added delete" => {
                overwrite_filter.may_match_delete_file(file, spec, &removed_paths)
            }
            "deleted data" => {
                removed_paths.contains(file.file_path.as_str())
                    || overwrite_filter.may_match_data_file(file, spec)
            }
            _ => overwrite_filter.may_match_data_file(file, spec),
        };
        if conflicts {
            return plan_err!(
                "Iceberg commit conflict: found conflicting {kind} file '{}' matching overwrite predicate (snapshot {snapshot_id})",
                file.file_path
            );
        }
        Ok(())
    })
    .await?;

    let has_removal_op = intervening.iter().any(|snapshot| {
        matches!(
            snapshot.summary().operation,
            Operation::Overwrite | Operation::Delete | Operation::Replace
        )
    });
    if has_removal_op {
        validate_touched_data_files_live(store_ctx, table_meta, target, &removed_paths).await?;
        validate_deleted_data_files_for_filter(
            store_ctx,
            table_meta,
            target,
            starting_snapshot_id,
            &intervening,
            &partition_specs,
            Some(overwrite_filter.predicate()),
        )
        .await?;
    }
    Ok(())
}

async fn validate_starting_files_live<F>(
    store_ctx: &StoreContext,
    table_meta: &TableMetadata,
    target: &crate::wap::SnapshotCommitTarget,
    starting_snapshot_id: Option<i64>,
    mut matches: F,
) -> Result<()>
where
    F: FnMut(&DataFile) -> Result<bool>,
{
    let Some(start_id) = starting_snapshot_id.filter(|id| *id >= 0) else {
        return Ok(());
    };
    let Some(start_snapshot) = table_meta
        .snapshots
        .iter()
        .find(|s| s.snapshot_id == start_id)
    else {
        return plan_err!(
            "Iceberg commit conflict: cannot validate deleted files because starting snapshot {start_id} is no longer available"
        );
    };
    if start_snapshot.manifest_list().is_empty() && start_snapshot.manifests().is_none() {
        return Ok(());
    }
    let mut starting_matching_paths = Vec::new();
    let manifest_list = load_snapshot_manifest_list(store_ctx, start_snapshot).await?;
    for manifest_file in manifest_list.into_entries() {
        if manifest_file.content != ManifestContentType::Data {
            continue;
        }
        if manifest_file.added_files_count == Some(0)
            && manifest_file.existing_files_count == Some(0)
        {
            continue;
        }
        let manifest = load_manifest(store_ctx, &manifest_file.manifest_path).await?;
        let format_version = manifest.metadata.format_version;
        let mut entries: Vec<_> = manifest
            .entries
            .into_iter()
            .map(Arc::unwrap_or_clone)
            .collect();
        inherit_manifest_entries(&manifest_file, format_version, &mut entries)?;
        for entry in &entries {
            if entry.status != ManifestStatus::Deleted && matches(&entry.data_file)? {
                starting_matching_paths.push(entry.data_file.file_path.clone());
            }
        }
    }
    if !starting_matching_paths.is_empty() {
        let refs: HashSet<&str> = starting_matching_paths.iter().map(String::as_str).collect();
        validate_touched_data_files_live(store_ctx, table_meta, target, &refs).await?;
    }
    Ok(())
}

async fn validate_intervening_snapshots<F>(
    store_ctx: &StoreContext,
    intervening: &[&Snapshot],
    mut check_file: F,
) -> Result<bool>
where
    F: FnMut(&DataFile, &'static str, i64) -> Result<()>,
{
    let mut had_implicit_removal = false;
    for snapshot in intervening {
        let operation = &snapshot.summary().operation;
        let check_added_data = matches!(operation, Operation::Append | Operation::Overwrite);
        let check_deleted_data = matches!(
            operation,
            Operation::Overwrite | Operation::Replace | Operation::Delete
        );
        let check_added_deletes = matches!(
            operation,
            Operation::Overwrite | Operation::Delete | Operation::Replace
        );
        if !check_added_data && !check_deleted_data && !check_added_deletes {
            continue;
        }

        if snapshot.manifest_list().is_empty() && snapshot.manifests().is_none() {
            if matches!(operation, Operation::Overwrite | Operation::Delete) {
                had_implicit_removal = true;
            }
            continue;
        }
        let manifest_list = load_snapshot_manifest_list(store_ctx, snapshot).await?;
        let mut saw_explicit_delete = false;
        let mut saw_added_delete = false;
        for manifest_file in manifest_list.into_entries() {
            if manifest_file.added_snapshot_id != snapshot.snapshot_id {
                continue;
            }
            match manifest_file.content {
                ManifestContentType::Data if check_added_data || check_deleted_data => {
                    let manifest = load_manifest(store_ctx, &manifest_file.manifest_path).await?;
                    let format_version = manifest.metadata.format_version;
                    let mut entries: Vec<_> = manifest
                        .entries
                        .into_iter()
                        .map(Arc::unwrap_or_clone)
                        .collect();
                    inherit_manifest_entries(&manifest_file, format_version, &mut entries)?;
                    for entry in &entries {
                        if entry.snapshot_id != Some(snapshot.snapshot_id) {
                            continue;
                        }
                        match entry.status {
                            ManifestStatus::Added if check_added_data => {
                                check_file(&entry.data_file, "added data", snapshot.snapshot_id)?;
                            }
                            ManifestStatus::Deleted if check_deleted_data => {
                                saw_explicit_delete = true;
                                check_file(&entry.data_file, "deleted data", snapshot.snapshot_id)?;
                            }
                            _ => {}
                        }
                    }
                }
                ManifestContentType::Deletes if check_added_deletes => {
                    let manifest = load_manifest(store_ctx, &manifest_file.manifest_path).await?;
                    let format_version = manifest.metadata.format_version;
                    let mut entries: Vec<_> = manifest
                        .entries
                        .into_iter()
                        .map(Arc::unwrap_or_clone)
                        .collect();
                    inherit_manifest_entries(&manifest_file, format_version, &mut entries)?;
                    for entry in &entries {
                        if entry.snapshot_id != Some(snapshot.snapshot_id) {
                            continue;
                        }
                        if entry.status == ManifestStatus::Added {
                            saw_added_delete = true;
                            check_file(&entry.data_file, "added delete", snapshot.snapshot_id)?;
                        }
                    }
                }
                _ => {}
            }
        }
        if matches!(operation, Operation::Overwrite | Operation::Delete)
            && !saw_explicit_delete
            && !saw_added_delete
        {
            had_implicit_removal = true;
        }
    }
    Ok(had_implicit_removal)
}

/// Validate a row-level operation (`DELETE`, `UPDATE`, `MERGE`, `TRUNCATE`) against all
/// intervening snapshots committed since `starting_snapshot_id`, according to the table's
/// configured isolation level (`serializable` vs `snapshot`).
///
/// - Under **snapshot** isolation:
///   - Validates that no intervening snapshot deleted any data file removed or referenced by this
///     operation (`validate_deleted_data_files`).
///   - Validates that no intervening snapshot added conflicting delete files (position deletes,
///     deletion vectors, or equality deletes) affecting data files removed or referenced by this
///     operation (`validate_no_conflicting_delete_files`).
///   - Does **not** fail on concurrent appends of new data files.
/// - Under **serializable** isolation:
///   - Performs both checks above, **plus** validates that no intervening snapshot added data
///     files that may match `validation.conflict_detection_filter` (`validate_added_data_files`).
pub(crate) struct RowLevelCommitChanges<'a> {
    pub snapshot_update_kind: SnapshotUpdateKind,
    pub removed_data_file_paths: &'a [String],
    pub referenced_data_file_paths: &'a [String],
    pub added_delete_files: &'a [DataFile],
}

pub(crate) async fn validate_row_level_conflict(
    store_ctx: &StoreContext,
    table_meta: &TableMetadata,
    target: &crate::wap::SnapshotCommitTarget,
    starting_snapshot_id: Option<i64>,
    validation: &RowLevelConflictValidation,
    changes: &RowLevelCommitChanges<'_>,
) -> Result<()> {
    let isolation_level = validation.resolve_isolation_level(&table_meta.properties)?;
    let intervening = snapshots_since(table_meta, target, starting_snapshot_id)?;
    if intervening.is_empty() {
        return Ok(());
    }

    let partition_specs: HashMap<i32, &PartitionSpec> = table_meta
        .partition_specs
        .iter()
        .map(|spec| (spec.spec_id(), spec))
        .collect();
    let touched_data_files: HashSet<&str> = changes
        .removed_data_file_paths
        .iter()
        .chain(changes.referenced_data_file_paths.iter())
        .map(String::as_str)
        .collect();

    let has_removal_op = intervening.iter().any(|snapshot| {
        matches!(
            snapshot.summary().operation,
            Operation::Overwrite | Operation::Delete | Operation::Replace
        )
    });
    validate_deleted_data_files(store_ctx, &intervening, &touched_data_files).await?;
    if has_removal_op {
        validate_touched_data_files_live(store_ctx, table_meta, target, &touched_data_files)
            .await?;
    }

    if changes.snapshot_update_kind == SnapshotUpdateKind::RowDelta {
        // Matches Apache Iceberg SparkPositionDeltaWrite + BaseRowDelta:
        // - UPDATE/MERGE validate no conflicting delete files matching touched files or filter.
        // - DELETE only validates concurrently added deletion vectors (v2 position deletes are
        //   composable across concurrent DELETEs).
        if matches!(
            validation.command,
            RowLevelCommand::Update | RowLevelCommand::Merge
        ) {
            validate_no_conflicting_delete_files(
                store_ctx,
                &intervening,
                &partition_specs,
                &touched_data_files,
                validation.conflict_detection_filter.as_ref(),
                true,
            )
            .await?;
        }
        validate_added_dvs(store_ctx, &intervening, changes.added_delete_files).await?;
    } else {
        // Copy-on-Write (BaseOverwriteFiles): validate no new deletes apply to replaced data files.
        validate_no_conflicting_delete_files(
            store_ctx,
            &intervening,
            &partition_specs,
            &touched_data_files,
            validation.conflict_detection_filter.as_ref(),
            false,
        )
        .await?;
    }

    if isolation_level == IsolationLevel::Serializable {
        validate_added_data_files(
            store_ctx,
            &intervening,
            &partition_specs,
            validation.conflict_detection_filter.as_ref(),
        )
        .await?;
        if validation.command == RowLevelCommand::Merge {
            validate_deleted_data_files_for_filter(
                store_ctx,
                table_meta,
                target,
                starting_snapshot_id,
                &intervening,
                &partition_specs,
                validation.conflict_detection_filter.as_ref(),
            )
            .await?;
        }
    }
    Ok(())
}

/// Under `Serializable` isolation, validate that no intervening `Delete` or `Overwrite` snapshot
/// removed data files matching `conflict_detection_filter` (including full-table overwrites that
/// drop parent manifests without emitting `ManifestStatus::Deleted` entries). This prevents
/// non-serializable outcomes such as an insert-only `MERGE` rebasing over a concurrent `DELETE`.
async fn validate_deleted_data_files_for_filter(
    store_ctx: &StoreContext,
    table_meta: &TableMetadata,
    target: &crate::wap::SnapshotCommitTarget,
    starting_snapshot_id: Option<i64>,
    intervening: &[&Snapshot],
    partition_specs: &HashMap<i32, &PartitionSpec>,
    conflict_detection_filter: Option<&Predicate>,
) -> Result<()> {
    let mut had_overwrite_or_delete_without_explicit_deletes = false;
    for snapshot in intervening {
        if !matches!(
            snapshot.summary().operation,
            Operation::Overwrite | Operation::Delete
        ) {
            continue;
        }
        if snapshot.manifest_list().is_empty() && snapshot.manifests().is_none() {
            had_overwrite_or_delete_without_explicit_deletes = true;
            continue;
        }
        let manifest_list = load_snapshot_manifest_list(store_ctx, snapshot).await?;
        let mut saw_explicit_delete = false;
        for manifest_file in manifest_list.into_entries() {
            if manifest_file.added_snapshot_id != snapshot.snapshot_id
                || manifest_file.content != ManifestContentType::Data
            {
                continue;
            }
            if manifest_file.deleted_files_count == Some(0) {
                continue;
            }
            let manifest = load_manifest(store_ctx, &manifest_file.manifest_path).await?;
            let format_version = manifest.metadata.format_version;
            let mut entries: Vec<_> = manifest
                .entries
                .into_iter()
                .map(Arc::unwrap_or_clone)
                .collect();
            inherit_manifest_entries(&manifest_file, format_version, &mut entries)?;
            for entry in &entries {
                if entry.snapshot_id == Some(snapshot.snapshot_id)
                    && entry.status == ManifestStatus::Deleted
                {
                    saw_explicit_delete = true;
                    let spec = partition_specs
                        .get(&entry.data_file.partition_spec_id)
                        .copied();
                    let matches = match conflict_detection_filter {
                        Some(predicate) => {
                            predicate.raw_file_may_match(&entry.data_file, spec, false)
                        }
                        None => true,
                    };
                    if matches {
                        return plan_err!(
                            "Iceberg commit conflict: found conflicting deleted data file '{}' in snapshot {} under serializable isolation",
                            entry.data_file.file_path,
                            snapshot.snapshot_id
                        );
                    }
                }
            }
        }
        if !saw_explicit_delete {
            had_overwrite_or_delete_without_explicit_deletes = true;
        }
    }

    // If an intervening Overwrite/Delete dropped parent manifests without writing explicit
    // `Deleted` entries (e.g. full-table INSERT OVERWRITE or TRUNCATE), verify that every
    // matching live data file from the starting snapshot is still live in the current snapshot.
    if had_overwrite_or_delete_without_explicit_deletes
        && let Some(start_id) = starting_snapshot_id.filter(|id| *id >= 0)
    {
        let Some(start_snapshot) = table_meta
            .snapshots
            .iter()
            .find(|s| s.snapshot_id == start_id)
        else {
            return plan_err!(
                "Iceberg commit conflict: cannot validate deleted files because starting snapshot {start_id} is no longer available"
            );
        };
        if !start_snapshot.manifest_list().is_empty() || start_snapshot.manifests().is_some() {
            let mut starting_matching_paths = Vec::new();
            let manifest_list = load_snapshot_manifest_list(store_ctx, start_snapshot).await?;
            for manifest_file in manifest_list.into_entries() {
                if manifest_file.content != ManifestContentType::Data {
                    continue;
                }
                if manifest_file.added_files_count == Some(0)
                    && manifest_file.existing_files_count == Some(0)
                {
                    continue;
                }
                let manifest = load_manifest(store_ctx, &manifest_file.manifest_path).await?;
                for entry in &manifest.entries {
                    if entry.status != ManifestStatus::Deleted {
                        let spec = partition_specs
                            .get(&entry.data_file.partition_spec_id)
                            .copied();
                        let matches = match conflict_detection_filter {
                            Some(predicate) => {
                                predicate.raw_file_may_match(&entry.data_file, spec, false)
                            }
                            None => true,
                        };
                        if matches {
                            starting_matching_paths.push(entry.data_file.file_path.clone());
                        }
                    }
                }
            }
            if !starting_matching_paths.is_empty() {
                let refs: HashSet<&str> =
                    starting_matching_paths.iter().map(String::as_str).collect();
                validate_touched_data_files_live(store_ctx, table_meta, target, &refs).await?;
            }
        }
    }

    Ok(())
}

/// Validate that no intervening snapshot deleted any data file that this operation is removing
/// (Copy-on-Write) or referencing with new position deletes / deletion vectors (Merge-on-Read).
pub(crate) async fn validate_deleted_data_files(
    store_ctx: &StoreContext,
    intervening: &[&Snapshot],
    touched_data_files: &HashSet<&str>,
) -> Result<()> {
    if touched_data_files.is_empty() {
        return Ok(());
    }
    for snapshot in intervening {
        if !matches!(
            snapshot.summary().operation,
            Operation::Overwrite | Operation::Delete | Operation::Replace
        ) {
            continue;
        }
        if snapshot.manifest_list().is_empty() && snapshot.manifests().is_none() {
            continue;
        }
        let manifest_list = load_snapshot_manifest_list(store_ctx, snapshot).await?;
        for manifest_file in manifest_list.into_entries() {
            if manifest_file.added_snapshot_id != snapshot.snapshot_id
                || manifest_file.content != ManifestContentType::Data
            {
                continue;
            }
            if manifest_file.deleted_files_count == Some(0) {
                continue;
            }
            let manifest = load_manifest(store_ctx, &manifest_file.manifest_path).await?;
            let format_version = manifest.metadata.format_version;
            let mut entries: Vec<_> = manifest
                .entries
                .into_iter()
                .map(Arc::unwrap_or_clone)
                .collect();
            inherit_manifest_entries(&manifest_file, format_version, &mut entries)?;
            for entry in &entries {
                if entry.snapshot_id == Some(snapshot.snapshot_id)
                    && entry.status == ManifestStatus::Deleted
                    && touched_data_files.contains(entry.data_file.file_path.as_str())
                {
                    return plan_err!(
                        "Iceberg commit conflict: data file '{}' was concurrently deleted in snapshot {}",
                        entry.data_file.file_path,
                        snapshot.snapshot_id
                    );
                }
            }
        }
    }
    Ok(())
}

/// Verify that every data file removed or referenced by this operation is still live in the
/// current target snapshot. This catches concurrent full-table overwrites or truncates that drop
/// parent data manifests without writing `ManifestStatus::Deleted` entries.
async fn validate_touched_data_files_live(
    store_ctx: &StoreContext,
    table_meta: &TableMetadata,
    target: &crate::wap::SnapshotCommitTarget,
    touched_data_files: &HashSet<&str>,
) -> Result<()> {
    if touched_data_files.is_empty() {
        return Ok(());
    }
    let mut remaining: HashSet<&str> = touched_data_files.iter().copied().collect();
    let Some(current) = crate::wap::target_snapshot(table_meta, target)? else {
        let mut missing: Vec<&str> = remaining.into_iter().collect();
        missing.sort_unstable();
        return plan_err!(
            "Iceberg commit conflict: data file '{}' is no longer live in empty table",
            missing[0]
        );
    };
    if !current.manifest_list().is_empty() || current.manifests().is_some() {
        let manifest_list = load_snapshot_manifest_list(store_ctx, current).await?;
        for manifest_file in manifest_list.into_entries() {
            if manifest_file.content != ManifestContentType::Data {
                continue;
            }
            if manifest_file.added_files_count == Some(0)
                && manifest_file.existing_files_count == Some(0)
            {
                continue;
            }
            let manifest = load_manifest(store_ctx, &manifest_file.manifest_path).await?;
            for entry in &manifest.entries {
                if entry.status != ManifestStatus::Deleted {
                    remaining.remove(entry.data_file.file_path.as_str());
                    if remaining.is_empty() {
                        return Ok(());
                    }
                }
            }
        }
    }
    if !remaining.is_empty() {
        let mut missing: Vec<&str> = remaining.into_iter().collect();
        missing.sort_unstable();
        return plan_err!(
            "Iceberg commit conflict: data file '{}' is no longer live in snapshot {}",
            missing[0],
            current.snapshot_id
        );
    }
    Ok(())
}

/// Validate that no intervening snapshot added delete files (position deletes, deletion vectors,
/// or equality deletes) affecting any data file removed or referenced by this operation (and, when
/// `check_filter_wide` is true for MoR UPDATE/MERGE, matching `conflict_detection_filter`).
pub(crate) async fn validate_no_conflicting_delete_files(
    store_ctx: &StoreContext,
    intervening: &[&Snapshot],
    partition_specs: &HashMap<i32, &PartitionSpec>,
    touched_data_files: &HashSet<&str>,
    conflict_detection_filter: Option<&Predicate>,
    check_filter_wide: bool,
) -> Result<()> {
    if !check_filter_wide && touched_data_files.is_empty() {
        return Ok(());
    }
    for snapshot in intervening {
        if !matches!(
            snapshot.summary().operation,
            Operation::Overwrite | Operation::Delete
        ) {
            continue;
        }
        if snapshot.manifest_list().is_empty() && snapshot.manifests().is_none() {
            continue;
        }
        let manifest_list = load_snapshot_manifest_list(store_ctx, snapshot).await?;
        for manifest_file in manifest_list.into_entries() {
            if manifest_file.added_snapshot_id != snapshot.snapshot_id
                || manifest_file.content != ManifestContentType::Deletes
            {
                continue;
            }
            if manifest_file.added_files_count == Some(0) {
                continue;
            }
            let manifest = load_manifest(store_ctx, &manifest_file.manifest_path).await?;
            let format_version = manifest.metadata.format_version;
            let mut entries: Vec<_> = manifest
                .entries
                .into_iter()
                .map(Arc::unwrap_or_clone)
                .collect();
            inherit_manifest_entries(&manifest_file, format_version, &mut entries)?;
            for entry in &entries {
                if entry.snapshot_id == Some(snapshot.snapshot_id)
                    && entry.status == ManifestStatus::Added
                    && delete_file_conflicts(
                        &entry.data_file,
                        touched_data_files,
                        partition_specs,
                        conflict_detection_filter,
                        check_filter_wide,
                    )
                {
                    return plan_err!(
                        "Iceberg commit conflict: found conflicting added delete file '{}' in snapshot {}",
                        entry.data_file.file_path,
                        snapshot.snapshot_id
                    );
                }
            }
        }
    }
    Ok(())
}

/// Validate that no intervening snapshot added a v3 deletion vector for a data file that this
/// operation is also adding a deletion vector for (each data file may have at most one live DV).
pub(crate) async fn validate_added_dvs(
    store_ctx: &StoreContext,
    intervening: &[&Snapshot],
    added_delete_files: &[DataFile],
) -> Result<()> {
    let added_dv_targets: HashSet<&str> = added_delete_files
        .iter()
        .filter(|file| file.is_deletion_vector())
        .filter_map(|file| file.referenced_data_file.as_deref())
        .collect();
    if added_dv_targets.is_empty() {
        return Ok(());
    }
    for snapshot in intervening {
        if !matches!(
            snapshot.summary().operation,
            Operation::Overwrite | Operation::Delete | Operation::Replace
        ) {
            continue;
        }
        if snapshot.manifest_list().is_empty() && snapshot.manifests().is_none() {
            continue;
        }
        let manifest_list = load_snapshot_manifest_list(store_ctx, snapshot).await?;
        for manifest_file in manifest_list.into_entries() {
            if manifest_file.added_snapshot_id != snapshot.snapshot_id
                || manifest_file.content != ManifestContentType::Deletes
            {
                continue;
            }
            if manifest_file.added_files_count == Some(0) {
                continue;
            }
            let manifest = load_manifest(store_ctx, &manifest_file.manifest_path).await?;
            let format_version = manifest.metadata.format_version;
            let mut entries: Vec<_> = manifest
                .entries
                .into_iter()
                .map(Arc::unwrap_or_clone)
                .collect();
            inherit_manifest_entries(&manifest_file, format_version, &mut entries)?;
            for entry in &entries {
                if entry.snapshot_id == Some(snapshot.snapshot_id)
                    && entry.status == ManifestStatus::Added
                    && entry.data_file.is_deletion_vector()
                    && let Some(referenced) = entry.data_file.referenced_data_file.as_deref()
                    && added_dv_targets.contains(referenced)
                {
                    return plan_err!(
                        "Iceberg commit conflict: found concurrently added deletion vector for '{}' in snapshot {}",
                        referenced,
                        snapshot.snapshot_id
                    );
                }
            }
        }
    }
    Ok(())
}

fn delete_file_conflicts(
    delete_file: &DataFile,
    touched_data_files: &HashSet<&str>,
    partition_specs: &HashMap<i32, &PartitionSpec>,
    conflict_detection_filter: Option<&Predicate>,
    check_filter_wide: bool,
) -> bool {
    if let Some(referenced) = delete_file.referenced_data_file.as_deref() {
        if touched_data_files.contains(referenced) {
            return true;
        }
        if !check_filter_wide {
            return false;
        }
    }

    if !check_filter_wide
        && delete_file.content == DataContentType::PositionDeletes
        && let (
            Some(Datum {
                literal: PrimitiveLiteral::String(lower),
                ..
            }),
            Some(Datum {
                literal: PrimitiveLiteral::String(upper),
                ..
            }),
        ) = (
            delete_file
                .lower_bounds
                .get(&POSITION_DELETE_FILE_PATH_FIELD_ID),
            delete_file
                .upper_bounds
                .get(&POSITION_DELETE_FILE_PATH_FIELD_ID),
        )
        && !touched_data_files
            .iter()
            .any(|path| *path >= lower.as_str() && *path <= upper.as_str())
    {
        return false;
    }

    if let Some(filter) = conflict_detection_filter
        && let Some(spec) = partition_specs.get(&delete_file.partition_spec_id)
        && !filter.partition(spec, &delete_file.partition).may_match()
    {
        return false;
    }

    true
}

/// Validate that no intervening snapshot added data files that may match
/// `conflict_detection_filter` (used under `Serializable` isolation).
pub(crate) async fn validate_added_data_files(
    store_ctx: &StoreContext,
    intervening: &[&Snapshot],
    partition_specs: &HashMap<i32, &PartitionSpec>,
    conflict_detection_filter: Option<&Predicate>,
) -> Result<()> {
    for snapshot in intervening {
        if !matches!(
            snapshot.summary().operation,
            Operation::Append | Operation::Overwrite
        ) {
            continue;
        }
        if snapshot.manifest_list().is_empty() && snapshot.manifests().is_none() {
            continue;
        }
        let manifest_list = load_snapshot_manifest_list(store_ctx, snapshot).await?;
        for manifest_file in manifest_list.into_entries() {
            if manifest_file.added_snapshot_id != snapshot.snapshot_id
                || manifest_file.content != ManifestContentType::Data
            {
                continue;
            }
            if manifest_file.added_files_count == Some(0) {
                continue;
            }
            if let Some(filter) = conflict_detection_filter
                && let Some(spec) = partition_specs.get(&manifest_file.partition_spec_id)
                && let Some(summaries) = manifest_file.partitions.as_ref()
                && !filter.manifest(spec, summaries).may_match()
            {
                continue;
            }
            let manifest = load_manifest(store_ctx, &manifest_file.manifest_path).await?;
            let format_version = manifest.metadata.format_version;
            let mut entries: Vec<_> = manifest
                .entries
                .into_iter()
                .map(Arc::unwrap_or_clone)
                .collect();
            inherit_manifest_entries(&manifest_file, format_version, &mut entries)?;
            for entry in &entries {
                if entry.snapshot_id != Some(snapshot.snapshot_id)
                    || entry.status != ManifestStatus::Added
                {
                    continue;
                }
                let may_match = match conflict_detection_filter {
                    Some(filter) => {
                        let spec = partition_specs
                            .get(&entry.data_file.partition_spec_id)
                            .copied();
                        filter.raw_file_may_match(&entry.data_file, spec, false)
                    }
                    None => true,
                };
                if may_match {
                    return plan_err!(
                        "Iceberg commit conflict: found conflicting added data file '{}' in snapshot {} under serializable isolation",
                        entry.data_file.file_path,
                        snapshot.snapshot_id
                    );
                }
            }
        }
    }
    Ok(())
}

#[cfg(test)]
#[expect(clippy::expect_used)]
mod tests {
    use datafusion::datasource::memory::MemorySourceConfig;
    use datafusion::physical_plan::ExecutionPlan;
    use datafusion::prelude::SessionContext;
    use datafusion_expr::{col, lit};
    use futures::TryStreamExt;
    use object_store::ObjectStore;
    use sail_catalog::manager::{CatalogManager, CatalogManagerOptions};
    use sail_catalog::provider::{CatalogProvider, CreateTableMode, CreateTableOptions, Namespace};
    use sail_catalog_memory::MemoryCatalogProvider;
    use sail_common_datafusion::catalog::{
        CatalogProviderId, CatalogTableIdentity, CommitAuthority, LakehouseAuthority,
        LakehouseExecutionContext, LakehouseFormat, LakehouseOperation, MetadataPointerAuthority,
        ScanAuthority,
    };
    use url::Url;

    use super::*;
    use crate::operations::SnapshotUpdateKind;
    use crate::operations::bootstrap::{NewTableMetadataStyle, bootstrap_empty_table_metadata};
    use crate::physical_plan::IcebergCommitExec;
    use crate::physical_plan::action_schema::{
        CommitMeta, encode_add_data_files, encode_commit_meta, encode_delete_data_files,
        iceberg_action_schema,
    };
    use crate::spec::types::values::PrimitiveLiteral;
    use crate::spec::types::{NestedField, PrimitiveType};
    use crate::spec::{DataContentType, DataFileFormat, Schema as IcebergSchema};
    use crate::table::files::collect_live_files;
    use crate::table::metadata_loader::{find_latest_metadata_file, load_metadata_file_bytes};

    fn test_schema() -> IcebergSchema {
        IcebergSchema::builder()
            .with_schema_id(0)
            .with_fields([
                Arc::new(NestedField::required(
                    1,
                    "id",
                    Type::Primitive(PrimitiveType::Long),
                )),
                Arc::new(NestedField::optional(
                    2,
                    "part",
                    Type::Primitive(PrimitiveType::String),
                )),
            ])
            .build()
            .expect("schema")
    }

    fn partitioned_spec() -> PartitionSpec {
        PartitionSpec::builder()
            .with_spec_id(0)
            .add_field(2, "part", Transform::Identity)
            .build()
    }

    fn void_partitioned_spec() -> PartitionSpec {
        PartitionSpec::builder()
            .with_spec_id(0)
            .add_field(2, "part", Transform::Void)
            .build()
    }

    fn make_data_file(
        table_url: &Url,
        name: &str,
        part: Option<&str>,
        spec_id: i32,
        include_partition: bool,
    ) -> DataFile {
        DataFile {
            content: DataContentType::Data,
            file_path: format!("{table_url}data/{name}"),
            file_format: DataFileFormat::Parquet,
            partition: if include_partition {
                vec![part.map(|v| Literal::Primitive(PrimitiveLiteral::String(v.to_string())))]
            } else {
                vec![]
            },
            record_count: 10,
            file_size_in_bytes: 128,
            column_sizes: HashMap::new(),
            value_counts: HashMap::new(),
            null_value_counts: HashMap::new(),
            nan_value_counts: HashMap::new(),
            lower_bounds: HashMap::new(),
            upper_bounds: HashMap::new(),
            block_size_in_bytes: None,
            key_metadata: None,
            split_offsets: Vec::new(),
            equality_ids: Vec::new(),
            sort_order_id: None,
            first_row_id: None,
            partition_spec_id: spec_id,
            referenced_data_file: None,
            content_offset: None,
            content_size_in_bytes: None,
        }
    }

    fn make_position_delete_file(table_url: &Url, name: &str, part: Option<&str>) -> DataFile {
        let mut df = make_data_file(table_url, name, part, 0, true);
        df.content = DataContentType::PositionDeletes;
        df.record_count = 1;
        df
    }

    fn make_part_eq_filter(value: &str) -> OverwriteFilter {
        OverwriteFilter::new(Predicate::new(&test_schema(), &col("part").eq(lit(value))))
    }

    async fn setup_table(
        name: &str,
        spec: PartitionSpec,
        extra_props: Vec<(String, String)>,
    ) -> (Url, Arc<object_store::memory::InMemory>, SessionContext) {
        let table_url = Url::parse(&format!("memory://bucket/{name}/")).expect("table URL");
        let memory = Arc::new(object_store::memory::InMemory::new());
        let store: Arc<dyn ObjectStore> = memory.clone();
        let store_ctx = StoreContext::new(store, &table_url).expect("store context");
        let mut props = vec![
            ("format-version".to_string(), "2".to_string()),
            (COMMIT_MIN_RETRY_WAIT_MS.to_string(), "5".to_string()),
            (COMMIT_MAX_RETRY_WAIT_MS.to_string(), "50".to_string()),
        ];
        props.extend(extra_props);
        bootstrap_empty_table_metadata(
            &table_url,
            &store_ctx,
            test_schema(),
            spec,
            &props,
            NewTableMetadataStyle::Hadoop,
        )
        .await
        .expect("bootstrap empty table");
        let ctx = SessionContext::new();
        ctx.runtime_env().register_object_store(
            &Url::parse("memory://bucket/").expect("store URL"),
            memory.clone(),
        );
        (table_url, memory, ctx)
    }

    async fn load_latest_meta(
        memory: &Arc<object_store::memory::InMemory>,
        table_url: &Url,
    ) -> TableMetadata {
        let store: Arc<dyn ObjectStore> = memory.clone();
        let path = find_latest_metadata_file(&store, table_url)
            .await
            .expect("latest metadata");
        let bytes = load_metadata_file_bytes(&store, &path)
            .await
            .expect("metadata bytes");
        TableMetadata::from_json(&bytes).expect("parse metadata")
    }

    async fn live_data_paths(
        memory: &Arc<object_store::memory::InMemory>,
        table_url: &Url,
    ) -> Vec<String> {
        let store: Arc<dyn ObjectStore> = memory.clone();
        let store_ctx = StoreContext::new(store, table_url).expect("store context");
        let meta = load_latest_meta(memory, table_url).await;
        let mut files: Vec<String> = collect_live_files(&store_ctx, &meta, 1, |f| {
            Ok((f.content == DataContentType::Data).then_some(f.file_path))
        })
        .await
        .expect("live files");
        files.sort();
        files
    }

    #[expect(clippy::too_many_arguments)]
    async fn run_commit(
        ctx: &SessionContext,
        table_url: &Url,
        kind: SnapshotUpdateKind,
        data_files: Vec<DataFile>,
        delete_files: Vec<DataFile>,
        removed_paths: Vec<String>,
        expected_snapshot_id: Option<Option<i64>>,
        dynamic_overwrite: bool,
        overwrite_filter: Option<OverwriteFilter>,
        lakehouse_table: Option<LakehouseExecutionContext>,
    ) -> Result<()> {
        let action_schema = iceberg_action_schema()?;
        let mut batches = Vec::new();
        if !data_files.is_empty() {
            batches.push(encode_add_data_files(data_files)?);
        }
        if !delete_files.is_empty() {
            batches.push(encode_delete_data_files(delete_files)?);
        }
        batches.push(encode_commit_meta(CommitMeta {
            table_uri: table_url.to_string(),
            row_count: 10,
            lakehouse_table: lakehouse_table.clone(),
            ..Default::default()
        })?);
        let input = MemorySourceConfig::try_new_exec(&[batches], action_schema, None)?;
        let commit = IcebergCommitExec::new(input, table_url.clone(), lakehouse_table, kind)
            .with_expected_snapshot_id(expected_snapshot_id)
            .with_removed_data_file_paths(removed_paths)
            .with_dynamic_partition_overwrite(dynamic_overwrite)
            .with_overwrite_filter(overwrite_filter);
        let _ = commit
            .execute(0, ctx.task_ctx())?
            .try_collect::<Vec<_>>()
            .await?;
        Ok(())
    }

    #[test]
    fn retry_policy_parses_table_properties() {
        let defaults = CommitRetryPolicy::from_properties(&HashMap::new());
        assert_eq!(defaults.num_retries, DEFAULT_COMMIT_NUM_RETRIES);
        assert_eq!(defaults.max_attempts(), DEFAULT_COMMIT_NUM_RETRIES + 1);
        assert_eq!(defaults.min_wait_ms, DEFAULT_COMMIT_MIN_RETRY_WAIT_MS);
        assert_eq!(defaults.max_wait_ms, DEFAULT_COMMIT_MAX_RETRY_WAIT_MS);
        assert_eq!(
            defaults.total_timeout_ms,
            DEFAULT_COMMIT_TOTAL_RETRY_TIME_MS
        );

        let custom = CommitRetryPolicy::from_properties(&HashMap::from([
            (COMMIT_NUM_RETRIES.to_string(), "12".to_string()),
            (COMMIT_MIN_RETRY_WAIT_MS.to_string(), "25".to_string()),
            (COMMIT_MAX_RETRY_WAIT_MS.to_string(), "500".to_string()),
            (COMMIT_TOTAL_RETRY_TIME_MS.to_string(), "5000".to_string()),
        ]));
        assert_eq!(custom.num_retries, 12);
        assert_eq!(custom.max_attempts(), 13);
        assert_eq!(custom.min_wait_ms, 25);
        assert_eq!(custom.max_wait_ms, 500);
        assert_eq!(custom.total_timeout_ms, 5000);
        for attempt in 1..=10 {
            assert!(custom.backoff_duration(attempt) <= Duration::from_millis(500));
        }
    }

    #[test]
    fn retry_policy_zero_wait_returns_zero_duration() {
        let policy = CommitRetryPolicy {
            num_retries: 3,
            min_wait_ms: 0,
            max_wait_ms: 0,
            total_timeout_ms: 1000,
        };
        assert_eq!(policy.backoff_duration(1), Duration::ZERO);
        assert_eq!(policy.backoff_duration(5), Duration::ZERO);
    }

    #[tokio::test]
    async fn retry_policy_bounds_backoff_by_remaining_timeout_and_stops_when_expired() {
        let policy = CommitRetryPolicy {
            num_retries: 5,
            min_wait_ms: 5_000,
            max_wait_ms: 5_000,
            total_timeout_ms: 40,
        };
        let started = Instant::now();
        // Even if backoff is large, wait_for_retry must not sleep past total_timeout_ms
        // and must return false once the budget is exhausted.
        let mut allowed = true;
        for attempt in 1..=policy.num_retries {
            if !policy.wait_for_retry(attempt, started).await {
                allowed = false;
                break;
            }
        }
        assert!(!allowed, "retry must stop once total_timeout_ms expires");
        assert!(
            started.elapsed() < Duration::from_secs(1),
            "sleep was not bounded by remaining timeout: {:?}",
            started.elapsed()
        );

        // Zero timeout immediately denies retry without sleeping.
        let expired = CommitRetryPolicy {
            num_retries: 5,
            min_wait_ms: 1_000,
            max_wait_ms: 1_000,
            total_timeout_ms: 0,
        };
        let now = Instant::now();
        assert!(!expired.wait_for_retry(1, now).await);
        assert!(now.elapsed() < Duration::from_millis(100));
    }

    #[tokio::test]
    async fn dynamic_overwrite_disjoint_partitions_rebases_and_same_partition_conflicts() {
        let (url, memory, ctx) = setup_table("dyn_disjoint", partitioned_spec(), vec![]).await;
        // Seed p1 and p2
        run_commit(
            &ctx,
            &url,
            SnapshotUpdateKind::FastAppend,
            vec![
                make_data_file(&url, "seed-p1.parquet", Some("p1"), 0, true),
                make_data_file(&url, "seed-p2.parquet", Some("p2"), 0, true),
            ],
            vec![],
            vec![],
            None,
            false,
            None,
            None,
        )
        .await
        .expect("seed append");
        let base_snap = load_latest_meta(&memory, &url).await.current_snapshot_id;

        // Writer A overwrites p1 from base_snap
        run_commit(
            &ctx,
            &url,
            SnapshotUpdateKind::CopyOnWrite,
            vec![make_data_file(&url, "a-p1.parquet", Some("p1"), 0, true)],
            vec![],
            vec![],
            Some(base_snap),
            true,
            None,
            None,
        )
        .await
        .expect("writer A p1");
        let snap_after_a = load_latest_meta(&memory, &url).await.current_snapshot_id;

        // Writer B overwrites p2 from stale base_snap -> must succeed and rebase onto snap_after_a
        run_commit(
            &ctx,
            &url,
            SnapshotUpdateKind::CopyOnWrite,
            vec![make_data_file(&url, "b-p2.parquet", Some("p2"), 0, true)],
            vec![],
            vec![],
            Some(base_snap),
            true,
            None,
            None,
        )
        .await
        .expect("writer B p2 must rebase");
        let meta_after_b = load_latest_meta(&memory, &url).await;
        assert_eq!(
            meta_after_b
                .current_snapshot()
                .expect("snap B")
                .parent_snapshot_id,
            snap_after_a
        );
        assert_eq!(
            live_data_paths(&memory, &url).await,
            vec![
                format!("{url}data/a-p1.parquet"),
                format!("{url}data/b-p2.parquet"),
            ]
        );

        // Writer C overwrites p1 from stale base_snap -> must fail with conflict
        let err = run_commit(
            &ctx,
            &url,
            SnapshotUpdateKind::CopyOnWrite,
            vec![make_data_file(&url, "c-p1.parquet", Some("p1"), 0, true)],
            vec![],
            vec![],
            Some(base_snap),
            true,
            None,
            None,
        )
        .await
        .expect_err("writer C p1 must conflict");
        assert!(err.to_string().contains("conflict"), "got: {err}");
    }

    #[tokio::test]
    async fn dynamic_overwrite_concurrent_append_conflict_and_disjoint() {
        let (url, memory, ctx) = setup_table("dyn_vs_append", partitioned_spec(), vec![]).await;
        run_commit(
            &ctx,
            &url,
            SnapshotUpdateKind::FastAppend,
            vec![make_data_file(&url, "seed-p1.parquet", Some("p1"), 0, true)],
            vec![],
            vec![],
            None,
            false,
            None,
            None,
        )
        .await
        .expect("seed");
        let base_snap = load_latest_meta(&memory, &url).await.current_snapshot_id;

        // Concurrent append to p2
        run_commit(
            &ctx,
            &url,
            SnapshotUpdateKind::FastAppend,
            vec![make_data_file(
                &url,
                "append-p2.parquet",
                Some("p2"),
                0,
                true,
            )],
            vec![],
            vec![],
            None,
            false,
            None,
            None,
        )
        .await
        .expect("append p2");

        // Dynamic overwrite of p1 from base_snap -> disjoint from append p2 -> succeeds!
        run_commit(
            &ctx,
            &url,
            SnapshotUpdateKind::CopyOnWrite,
            vec![make_data_file(&url, "ow-p1.parquet", Some("p1"), 0, true)],
            vec![],
            vec![],
            Some(base_snap),
            true,
            None,
            None,
        )
        .await
        .expect("dynamic overwrite p1 succeeds against append p2");

        // Dynamic overwrite of p2 from base_snap -> conflicts with append p2!
        let err = run_commit(
            &ctx,
            &url,
            SnapshotUpdateKind::CopyOnWrite,
            vec![make_data_file(&url, "ow-p2.parquet", Some("p2"), 0, true)],
            vec![],
            vec![],
            Some(base_snap),
            true,
            None,
            None,
        )
        .await
        .expect_err("dynamic overwrite p2 must conflict with append p2");
        assert!(err.to_string().contains("conflict"), "got: {err}");
    }

    #[tokio::test]
    async fn dynamic_overwrite_concurrent_delete_conflict_and_disjoint() {
        let (url, memory, ctx) = setup_table("dyn_vs_delete", partitioned_spec(), vec![]).await;
        run_commit(
            &ctx,
            &url,
            SnapshotUpdateKind::FastAppend,
            vec![
                make_data_file(&url, "seed-p1.parquet", Some("p1"), 0, true),
                make_data_file(&url, "seed-p2.parquet", Some("p2"), 0, true),
            ],
            vec![],
            vec![],
            None,
            false,
            None,
            None,
        )
        .await
        .expect("seed");
        let base_snap = load_latest_meta(&memory, &url).await.current_snapshot_id;

        // Concurrent CoW delete of p1's data file
        run_commit(
            &ctx,
            &url,
            SnapshotUpdateKind::RowLevelRewrite,
            vec![],
            vec![],
            vec![format!("{url}data/seed-p1.parquet")],
            Some(base_snap),
            false,
            None,
            None,
        )
        .await
        .expect("delete p1");

        // Dynamic overwrite of p2 from base_snap -> disjoint -> succeeds!
        run_commit(
            &ctx,
            &url,
            SnapshotUpdateKind::CopyOnWrite,
            vec![make_data_file(&url, "ow-p2.parquet", Some("p2"), 0, true)],
            vec![],
            vec![],
            Some(base_snap),
            true,
            None,
            None,
        )
        .await
        .expect("dynamic overwrite p2 succeeds against delete p1");

        // Dynamic overwrite of p1 from base_snap -> conflicts with deleted data file in p1!
        let err = run_commit(
            &ctx,
            &url,
            SnapshotUpdateKind::CopyOnWrite,
            vec![make_data_file(&url, "ow-p1.parquet", Some("p1"), 0, true)],
            vec![],
            vec![],
            Some(base_snap),
            true,
            None,
            None,
        )
        .await
        .expect_err("dynamic overwrite p1 must conflict with delete p1");
        assert!(err.to_string().contains("conflict"), "got: {err}");

        // Also validate position delete file addition on p2 conflicts with dynamic overwrite of p2
        let snap_before_mor = load_latest_meta(&memory, &url).await.current_snapshot_id;
        run_commit(
            &ctx,
            &url,
            SnapshotUpdateKind::RowDelta,
            vec![],
            vec![make_position_delete_file(
                &url,
                "del-p2.parquet",
                Some("p2"),
            )],
            vec![],
            Some(snap_before_mor),
            false,
            None,
            None,
        )
        .await
        .expect("mor delete p2");
        let err = run_commit(
            &ctx,
            &url,
            SnapshotUpdateKind::CopyOnWrite,
            vec![make_data_file(&url, "ow2-p2.parquet", Some("p2"), 0, true)],
            vec![],
            vec![],
            Some(snap_before_mor),
            true,
            None,
            None,
        )
        .await
        .expect_err("dynamic overwrite p2 must conflict with mor delete p2");
        assert!(err.to_string().contains("added delete"), "got: {err}");
    }

    #[tokio::test]
    async fn dynamic_overwrite_unpartitioned_and_void_spec_always_conflict() {
        for (name, spec, include_part) in [
            ("unpart", PartitionSpec::unpartitioned_spec(), false),
            ("void_spec", void_partitioned_spec(), true),
        ] {
            let (url, memory, ctx) = setup_table(name, spec, vec![]).await;
            run_commit(
                &ctx,
                &url,
                SnapshotUpdateKind::FastAppend,
                vec![make_data_file(&url, "seed.parquet", None, 0, include_part)],
                vec![],
                vec![],
                None,
                false,
                None,
                None,
            )
            .await
            .expect("seed");
            let base_snap = load_latest_meta(&memory, &url).await.current_snapshot_id;

            // Concurrent append
            run_commit(
                &ctx,
                &url,
                SnapshotUpdateKind::FastAppend,
                vec![make_data_file(
                    &url,
                    "concurrent.parquet",
                    None,
                    0,
                    include_part,
                )],
                vec![],
                vec![],
                None,
                false,
                None,
                None,
            )
            .await
            .expect("concurrent append");

            // Dynamic overwrite from base_snap must conflict on unpartitioned / void-spec table
            let err = run_commit(
                &ctx,
                &url,
                SnapshotUpdateKind::CopyOnWrite,
                vec![make_data_file(&url, "ow.parquet", None, 0, include_part)],
                vec![],
                vec![],
                Some(base_snap),
                true,
                None,
                None,
            )
            .await
            .expect_err("unpartitioned dynamic overwrite must conflict");
            assert!(err.to_string().contains("unpartitioned"), "got: {err}");
        }
    }

    #[tokio::test]
    async fn dynamic_overwrite_null_partition_validation() {
        let (url, memory, ctx) = setup_table("dyn_null_part", partitioned_spec(), vec![]).await;
        run_commit(
            &ctx,
            &url,
            SnapshotUpdateKind::FastAppend,
            vec![make_data_file(&url, "seed.parquet", Some("p1"), 0, true)],
            vec![],
            vec![],
            None,
            false,
            None,
            None,
        )
        .await
        .expect("seed");
        let base_snap = load_latest_meta(&memory, &url).await.current_snapshot_id;

        // Concurrent write to NULL partition
        run_commit(
            &ctx,
            &url,
            SnapshotUpdateKind::CopyOnWrite,
            vec![make_data_file(&url, "a-null.parquet", None, 0, true)],
            vec![],
            vec![],
            Some(base_snap),
            true,
            None,
            None,
        )
        .await
        .expect("write null partition");

        // Dynamic overwrite of p2 from base_snap -> disjoint from NULL -> succeeds!
        run_commit(
            &ctx,
            &url,
            SnapshotUpdateKind::CopyOnWrite,
            vec![make_data_file(&url, "b-p2.parquet", Some("p2"), 0, true)],
            vec![],
            vec![],
            Some(base_snap),
            true,
            None,
            None,
        )
        .await
        .expect("non-null partition succeeds");

        // Dynamic overwrite of NULL partition from base_snap -> conflicts!
        let err = run_commit(
            &ctx,
            &url,
            SnapshotUpdateKind::CopyOnWrite,
            vec![make_data_file(&url, "c-null.parquet", None, 0, true)],
            vec![],
            vec![],
            Some(base_snap),
            true,
            None,
            None,
        )
        .await
        .expect_err("null partition must conflict with null partition");
        assert!(err.to_string().contains("conflict"), "got: {err}");
    }

    #[tokio::test]
    async fn dynamic_overwrite_from_empty_table_and_broken_ancestry() {
        let (url, memory, ctx) = setup_table("dyn_empty", partitioned_spec(), vec![]).await;

        // Both writers start from empty table (starting_snapshot_id = None)
        run_commit(
            &ctx,
            &url,
            SnapshotUpdateKind::CopyOnWrite,
            vec![make_data_file(&url, "a-p1.parquet", Some("p1"), 0, true)],
            vec![],
            vec![],
            Some(None),
            true,
            None,
            None,
        )
        .await
        .expect("first writer p1");

        // Second writer from empty table to p2 -> succeeds!
        run_commit(
            &ctx,
            &url,
            SnapshotUpdateKind::CopyOnWrite,
            vec![make_data_file(&url, "b-p2.parquet", Some("p2"), 0, true)],
            vec![],
            vec![],
            Some(None),
            true,
            None,
            None,
        )
        .await
        .expect("second writer p2");

        // Third writer from empty table to p1 -> conflicts!
        let err = run_commit(
            &ctx,
            &url,
            SnapshotUpdateKind::CopyOnWrite,
            vec![make_data_file(&url, "c-p1.parquet", Some("p1"), 0, true)],
            vec![],
            vec![],
            Some(None),
            true,
            None,
            None,
        )
        .await
        .expect_err("third writer p1 must conflict");
        assert!(err.to_string().contains("conflict"), "got: {err}");

        // Broken ancestry (non-existent starting snapshot ID) -> fails!
        let err = run_commit(
            &ctx,
            &url,
            SnapshotUpdateKind::CopyOnWrite,
            vec![make_data_file(&url, "d-p3.parquet", Some("p3"), 0, true)],
            vec![],
            vec![],
            Some(Some(999_999)),
            true,
            None,
            None,
        )
        .await
        .expect_err("broken ancestry must fail");
        assert!(
            err.to_string().contains("cannot determine history"),
            "got: {err}"
        );
        assert_eq!(live_data_paths(&memory, &url).await.len(), 2);
    }

    #[tokio::test]
    async fn predicate_overwrite_disjoint_succeeds_and_same_partition_conflicts() {
        let (url, memory, ctx) = setup_table("pred_ow", partitioned_spec(), vec![]).await;
        run_commit(
            &ctx,
            &url,
            SnapshotUpdateKind::FastAppend,
            vec![
                make_data_file(&url, "seed-p1.parquet", Some("p1"), 0, true),
                make_data_file(&url, "seed-p2.parquet", Some("p2"), 0, true),
            ],
            vec![],
            vec![],
            None,
            false,
            None,
            None,
        )
        .await
        .expect("seed");
        let base_snap = load_latest_meta(&memory, &url).await.current_snapshot_id;

        // Writer A overwrites part='p1'
        run_commit(
            &ctx,
            &url,
            SnapshotUpdateKind::CopyOnWrite,
            vec![make_data_file(&url, "a-p1.parquet", Some("p1"), 0, true)],
            vec![],
            vec![format!("{url}data/seed-p1.parquet")],
            Some(base_snap),
            false,
            Some(make_part_eq_filter("p1")),
            None,
        )
        .await
        .expect("writer A part=p1");

        // Writer B overwrites part='p2' from stale base_snap -> succeeds!
        run_commit(
            &ctx,
            &url,
            SnapshotUpdateKind::CopyOnWrite,
            vec![make_data_file(&url, "b-p2.parquet", Some("p2"), 0, true)],
            vec![],
            vec![format!("{url}data/seed-p2.parquet")],
            Some(base_snap),
            false,
            Some(make_part_eq_filter("p2")),
            None,
        )
        .await
        .expect("writer B part=p2");
        assert_eq!(
            live_data_paths(&memory, &url).await,
            vec![
                format!("{url}data/a-p1.parquet"),
                format!("{url}data/b-p2.parquet"),
            ]
        );

        // Writer C overwrites part='p1' from stale base_snap -> conflicts!
        let err = run_commit(
            &ctx,
            &url,
            SnapshotUpdateKind::CopyOnWrite,
            vec![make_data_file(&url, "c-p1.parquet", Some("p1"), 0, true)],
            vec![],
            vec![format!("{url}data/seed-p1.parquet")],
            Some(base_snap),
            false,
            Some(make_part_eq_filter("p1")),
            None,
        )
        .await
        .expect_err("writer C part=p1 must conflict");
        assert!(err.to_string().contains("conflict"), "got: {err}");
    }

    #[tokio::test]
    async fn predicate_overwrite_transformed_partition_disjoint_and_conflicting() {
        let trunc_spec = PartitionSpec::builder()
            .with_spec_id(0)
            .add_field_with_id(1, 1000, "id_trunc", Transform::Truncate(3))
            .build();
        let (url, memory, ctx) = setup_table("pred_ow_trunc", trunc_spec, vec![]).await;
        let mut f_p0 = make_data_file(&url, "seed-p0.parquet", None, 0, false);
        f_p0.partition = vec![Some(Literal::Primitive(PrimitiveLiteral::Long(0)))];
        f_p0.lower_bounds.insert(
            1,
            Datum::new(PrimitiveType::Long, PrimitiveLiteral::Long(1)),
        );
        f_p0.upper_bounds.insert(
            1,
            Datum::new(PrimitiveType::Long, PrimitiveLiteral::Long(2)),
        );
        let mut f_p3 = make_data_file(&url, "seed-p3.parquet", None, 0, false);
        f_p3.partition = vec![Some(Literal::Primitive(PrimitiveLiteral::Long(3)))];
        f_p3.lower_bounds.insert(
            1,
            Datum::new(PrimitiveType::Long, PrimitiveLiteral::Long(3)),
        );
        f_p3.upper_bounds.insert(
            1,
            Datum::new(PrimitiveType::Long, PrimitiveLiteral::Long(5)),
        );

        run_commit(
            &ctx,
            &url,
            SnapshotUpdateKind::FastAppend,
            vec![f_p0, f_p3],
            vec![],
            vec![],
            None,
            false,
            None,
            None,
        )
        .await
        .expect("seed");
        let base_snap = load_latest_meta(&memory, &url).await.current_snapshot_id;

        // Concurrent append to partition 3 (id = 4)
        let mut f_p3_new = make_data_file(&url, "append-p3.parquet", None, 0, false);
        f_p3_new.partition = vec![Some(Literal::Primitive(PrimitiveLiteral::Long(3)))];
        f_p3_new.lower_bounds.insert(
            1,
            Datum::new(PrimitiveType::Long, PrimitiveLiteral::Long(4)),
        );
        f_p3_new.upper_bounds.insert(
            1,
            Datum::new(PrimitiveType::Long, PrimitiveLiteral::Long(4)),
        );
        run_commit(
            &ctx,
            &url,
            SnapshotUpdateKind::FastAppend,
            vec![f_p3_new],
            vec![],
            vec![],
            None,
            false,
            None,
            None,
        )
        .await
        .expect("concurrent append p3");

        // Overwrite id < 3 from stale base_snap is disjoint from partition 3 -> succeeds!
        let filter_lt3 =
            OverwriteFilter::new(Predicate::new(&test_schema(), &col("id").lt(lit(3i64))));
        let mut repl_p0 = make_data_file(&url, "repl-p0.parquet", None, 0, false);
        repl_p0.partition = vec![Some(Literal::Primitive(PrimitiveLiteral::Long(0)))];
        run_commit(
            &ctx,
            &url,
            SnapshotUpdateKind::CopyOnWrite,
            vec![repl_p0],
            vec![],
            vec![format!("{url}data/seed-p0.parquet")],
            Some(base_snap),
            false,
            Some(filter_lt3.clone()),
            None,
        )
        .await
        .expect("disjoint truncate overwrite must rebase");

        // Second overwrite of id < 3 from stale base_snap conflicts with repl-p0.parquet!
        let mut repl_p0_2 = make_data_file(&url, "repl-p0-2.parquet", None, 0, false);
        repl_p0_2.partition = vec![Some(Literal::Primitive(PrimitiveLiteral::Long(0)))];
        let err = run_commit(
            &ctx,
            &url,
            SnapshotUpdateKind::CopyOnWrite,
            vec![repl_p0_2],
            vec![],
            vec![format!("{url}data/seed-p0.parquet")],
            Some(base_snap),
            false,
            Some(filter_lt3),
            None,
        )
        .await
        .expect_err("overlapping truncate overwrite must conflict");
        assert!(err.to_string().contains("conflict"), "got: {err}");
    }

    #[tokio::test]
    async fn predicate_overwrite_unpartitioned_data_bounds_and_full_overwrite_conflicts() {
        let (url, memory, ctx) = setup_table(
            "pred_ow_unpart",
            PartitionSpec::unpartitioned_spec(),
            vec![],
        )
        .await;
        let mut f_low = make_data_file(&url, "low.parquet", None, 0, false);
        f_low.lower_bounds.insert(
            1,
            Datum::new(PrimitiveType::Long, PrimitiveLiteral::Long(1)),
        );
        f_low.upper_bounds.insert(
            1,
            Datum::new(PrimitiveType::Long, PrimitiveLiteral::Long(3)),
        );
        f_low.null_value_counts.insert(1, 0);
        run_commit(
            &ctx,
            &url,
            SnapshotUpdateKind::FastAppend,
            vec![f_low],
            vec![],
            vec![],
            None,
            false,
            None,
            None,
        )
        .await
        .expect("seed");
        let base_snap = load_latest_meta(&memory, &url).await.current_snapshot_id;

        // Concurrent append with disjoint id range [10, 20].
        let mut f_high = make_data_file(&url, "high.parquet", None, 0, false);
        f_high.lower_bounds.insert(
            1,
            Datum::new(PrimitiveType::Long, PrimitiveLiteral::Long(10)),
        );
        f_high.upper_bounds.insert(
            1,
            Datum::new(PrimitiveType::Long, PrimitiveLiteral::Long(20)),
        );
        f_high.null_value_counts.insert(1, 0);
        run_commit(
            &ctx,
            &url,
            SnapshotUpdateKind::FastAppend,
            vec![f_high],
            vec![],
            vec![],
            None,
            false,
            None,
            None,
        )
        .await
        .expect("append high");

        // Predicate overwrite id <= 3 from stale base_snap rebases cleanly over [10, 20].
        let filter_le3 =
            OverwriteFilter::new(Predicate::new(&test_schema(), &col("id").lt_eq(lit(3i64))));
        let mut f_repl = make_data_file(&url, "repl.parquet", None, 0, false);
        f_repl.lower_bounds.insert(
            1,
            Datum::new(PrimitiveType::Long, PrimitiveLiteral::Long(2)),
        );
        f_repl.upper_bounds.insert(
            1,
            Datum::new(PrimitiveType::Long, PrimitiveLiteral::Long(2)),
        );
        f_repl.null_value_counts.insert(1, 0);
        run_commit(
            &ctx,
            &url,
            SnapshotUpdateKind::CopyOnWrite,
            vec![f_repl],
            vec![],
            vec![format!("{url}data/low.parquet")],
            Some(base_snap),
            false,
            Some(filter_le3.clone()),
            None,
        )
        .await
        .expect("disjoint unpartitioned bounds must rebase");

        let snap_before_full = load_latest_meta(&memory, &url).await.current_snapshot_id;
        // Concurrent full overwrite drops all parent manifests without explicit Deleted entries.
        let mut f_full = make_data_file(&url, "full.parquet", None, 0, false);
        f_full.lower_bounds.insert(
            1,
            Datum::new(PrimitiveType::Long, PrimitiveLiteral::Long(100)),
        );
        f_full.upper_bounds.insert(
            1,
            Datum::new(PrimitiveType::Long, PrimitiveLiteral::Long(200)),
        );
        f_full.null_value_counts.insert(1, 0);
        run_commit(
            &ctx,
            &url,
            SnapshotUpdateKind::FullOverwrite,
            vec![f_full],
            vec![],
            vec![],
            None,
            false,
            None,
            None,
        )
        .await
        .expect("full overwrite");

        // Predicate overwrite from snap_before_full must conflict because repl.parquet is no longer live.
        let err = run_commit(
            &ctx,
            &url,
            SnapshotUpdateKind::CopyOnWrite,
            vec![make_data_file(&url, "late.parquet", None, 0, false)],
            vec![],
            vec![format!("{url}data/repl.parquet")],
            Some(snap_before_full),
            false,
            Some(filter_le3),
            None,
        )
        .await
        .expect_err("predicate overwrite must conflict with concurrent full overwrite");
        assert!(err.to_string().contains("conflict"), "got: {err}");
    }

    #[tokio::test]
    async fn predicate_overwrite_delete_file_disjoint_vs_matching_partition() {
        let (url, memory, ctx) = setup_table("pred_ow_del", partitioned_spec(), vec![]).await;
        run_commit(
            &ctx,
            &url,
            SnapshotUpdateKind::FastAppend,
            vec![
                make_data_file(&url, "seed-p1.parquet", Some("p1"), 0, true),
                make_data_file(&url, "seed-p2.parquet", Some("p2"), 0, true),
            ],
            vec![],
            vec![],
            None,
            false,
            None,
            None,
        )
        .await
        .expect("seed");
        let base_snap = load_latest_meta(&memory, &url).await.current_snapshot_id;

        // Intervening position delete in partition p2.
        run_commit(
            &ctx,
            &url,
            SnapshotUpdateKind::RowDelta,
            vec![],
            vec![make_position_delete_file(
                &url,
                "del-p2.parquet",
                Some("p2"),
            )],
            vec![],
            Some(base_snap),
            false,
            None,
            None,
        )
        .await
        .expect("mor delete p2");

        // Predicate overwrite of p1 is disjoint from delete in p2 -> succeeds.
        run_commit(
            &ctx,
            &url,
            SnapshotUpdateKind::CopyOnWrite,
            vec![make_data_file(&url, "ow-p1.parquet", Some("p1"), 0, true)],
            vec![],
            vec![format!("{url}data/seed-p1.parquet")],
            Some(base_snap),
            false,
            Some(make_part_eq_filter("p1")),
            None,
        )
        .await
        .expect("disjoint delete file must not conflict");

        // Predicate overwrite of p2 conflicts with delete in p2.
        let err = run_commit(
            &ctx,
            &url,
            SnapshotUpdateKind::CopyOnWrite,
            vec![make_data_file(&url, "ow-p2.parquet", Some("p2"), 0, true)],
            vec![],
            vec![format!("{url}data/seed-p2.parquet")],
            Some(base_snap),
            false,
            Some(make_part_eq_filter("p2")),
            None,
        )
        .await
        .expect_err("matching delete file must conflict");
        assert!(err.to_string().contains("added delete"), "got: {err}");
    }

    #[tokio::test]
    async fn concurrent_eight_writers_dynamic_overwrite_filesystem_all_succeed() {
        let (url, memory, ctx) = setup_table("concurrent_fs_8", partitioned_spec(), vec![]).await;
        let base_snap = load_latest_meta(&memory, &url).await.current_snapshot_id;
        let barrier = Arc::new(tokio::sync::Barrier::new(8));
        let mut handles = Vec::new();
        for i in 0..8 {
            let ctx = ctx.clone();
            let url = url.clone();
            let barrier = Arc::clone(&barrier);
            handles.push(tokio::spawn(async move {
                let part = format!("p{i}");
                barrier.wait().await;
                run_commit(
                    &ctx,
                    &url,
                    SnapshotUpdateKind::CopyOnWrite,
                    vec![make_data_file(
                        &url,
                        &format!("w-{i}.parquet"),
                        Some(&part),
                        0,
                        true,
                    )],
                    vec![],
                    vec![],
                    Some(base_snap),
                    true,
                    None,
                    None,
                )
                .await
            }));
        }
        for handle in handles {
            handle.await.expect("join").expect("concurrent fs commit");
        }
        let paths = live_data_paths(&memory, &url).await;
        assert_eq!(paths.len(), 8, "all 8 partitions must be live: {paths:?}");
    }

    #[tokio::test]
    async fn concurrent_eight_writers_dynamic_overwrite_memory_cas_catalog_all_succeed() {
        let table_url = Url::parse("memory://bucket/concurrent_cas_8/").expect("table URL");
        let memory = Arc::new(object_store::memory::InMemory::new());
        let store: Arc<dyn ObjectStore> = memory.clone();
        let store_ctx = StoreContext::new(store.clone(), &table_url).expect("store context");
        let props = vec![
            ("format-version".to_string(), "2".to_string()),
            (COMMIT_MIN_RETRY_WAIT_MS.to_string(), "5".to_string()),
            (COMMIT_MAX_RETRY_WAIT_MS.to_string(), "50".to_string()),
        ];
        let bootstrap = bootstrap_empty_table_metadata(
            &table_url,
            &store_ctx,
            test_schema(),
            partitioned_spec(),
            &props,
            NewTableMetadataStyle::Uuid,
        )
        .await
        .expect("bootstrap uuid table");
        let initial_location = table_url
            .join(&bootstrap.metadata_file)
            .expect("metadata url")
            .to_string();

        let default_ns = Namespace::try_from(vec!["default".to_string()]).expect("namespace");
        let catalog = Arc::new(MemoryCatalogProvider::new(
            "mem".to_string(),
            default_ns.clone(),
            None,
        ));
        catalog
            .create_table(
                &default_ns,
                "events",
                CreateTableOptions {
                    columns: vec![],
                    comment: None,
                    constraints: vec![],
                    location: Some(table_url.to_string()),
                    format: "iceberg".to_string(),
                    partition_by: vec![],
                    sort_by: vec![],
                    bucket_by: None,
                    cluster_by: None,
                    mode: CreateTableMode::default(),
                    is_external: false,
                    is_write_precondition: false,
                    properties: vec![
                        ("table_type".to_string(), "ICEBERG".to_string()),
                        ("metadata_location".to_string(), initial_location.clone()),
                    ],
                },
            )
            .await
            .expect("create catalog table");
        let manager = Arc::new(
            CatalogManager::try_new(CatalogManagerOptions {
                catalogs: HashMap::from([("mem".to_string(), catalog.clone() as _)]),
                default_catalog: "mem".to_string(),
                default_database: vec!["default".to_string()],
                global_temporary_database: vec!["global_temp".to_string()],
            })
            .expect("catalog manager"),
        );

        let ctx = SessionContext::new();
        ctx.runtime_env().register_object_store(
            &Url::parse("memory://bucket/").expect("store URL"),
            memory.clone(),
        );
        ctx.state_ref()
            .write()
            .config_mut()
            .set_extension(manager.clone());

        let mut lakehouse = LakehouseExecutionContext::catalog_table_context(
            CatalogProviderId("mem".to_string()),
            vec![
                "mem".to_string(),
                "default".to_string(),
                "events".to_string(),
            ],
            CatalogTableIdentity {
                table_id: Some("events".to_string()),
                table_uri: Some(table_url.to_string()),
            },
            LakehouseOperation::Write,
            LakehouseFormat::Iceberg,
            LakehouseAuthority::PathManaged,
            ScanAuthority::ClientLakeSource,
        );
        lakehouse.pointer = MetadataPointerAuthority::CatalogPropertyCas;
        lakehouse.commit = CommitAuthority::IcebergMetadataLocationCas;

        let barrier = Arc::new(tokio::sync::Barrier::new(8));
        let mut handles = Vec::new();
        for i in 0..8 {
            let ctx = ctx.clone();
            let table_url = table_url.clone();
            let lakehouse = lakehouse.clone();
            let barrier = Arc::clone(&barrier);
            handles.push(tokio::spawn(async move {
                let part = format!("p{i}");
                barrier.wait().await;
                run_commit(
                    &ctx,
                    &table_url,
                    SnapshotUpdateKind::CopyOnWrite,
                    vec![make_data_file(
                        &table_url,
                        &format!("cas-{i}.parquet"),
                        Some(&part),
                        0,
                        true,
                    )],
                    vec![],
                    vec![],
                    Some(None),
                    true,
                    None,
                    Some(lakehouse),
                )
                .await
            }));
        }
        for handle in handles {
            handle.await.expect("join").expect("concurrent cas commit");
        }

        // Verify the catalog pointer points to the final metadata containing all 8 partitions
        let status = manager
            .get_table(&["mem", "default", "events"])
            .await
            .expect("get table");
        let final_loc = match status.kind {
            sail_common_datafusion::catalog::TableKind::Table { properties, .. } => {
                crate::lake_source::metadata_location_from_properties(&properties)
            }
            _ => None,
        }
        .expect("metadata_location");
        let path =
            crate::table::metadata_loader::metadata_location_to_object_path_string(&final_loc)
                .expect("object path");
        let bytes = load_metadata_file_bytes(&store, &path)
            .await
            .expect("final metadata bytes");
        let final_meta = TableMetadata::from_json(&bytes).expect("final metadata");
        let files: Vec<String> = collect_live_files(&store_ctx, &final_meta, 1, |f| {
            Ok((f.content == DataContentType::Data).then_some(f.file_path))
        })
        .await
        .expect("live files");
        assert_eq!(
            files.len(),
            8,
            "all 8 CAS partitions must be live: {files:?}"
        );
    }

    #[expect(clippy::too_many_arguments)]
    async fn run_row_level_commit(
        ctx: &SessionContext,
        table_url: &Url,
        kind: SnapshotUpdateKind,
        data_files: Vec<DataFile>,
        delete_files: Vec<DataFile>,
        removed_paths: Vec<String>,
        referenced_paths: Vec<String>,
        expected_snapshot_id: Option<Option<i64>>,
        row_level_conflict: RowLevelConflictValidation,
    ) -> Result<()> {
        let action_schema = iceberg_action_schema()?;
        let mut batches = Vec::new();
        if !data_files.is_empty() {
            batches.push(encode_add_data_files(data_files)?);
        }
        if !delete_files.is_empty() {
            batches.push(encode_delete_data_files(delete_files)?);
        }
        batches.push(encode_commit_meta(CommitMeta {
            table_uri: table_url.to_string(),
            row_count: 10,
            referenced_data_file_paths: referenced_paths,
            ..Default::default()
        })?);
        let input = MemorySourceConfig::try_new_exec(&[batches], action_schema, None)?;
        let commit = IcebergCommitExec::new(input, table_url.clone(), None, kind)
            .with_expected_snapshot_id(expected_snapshot_id)
            .with_removed_data_file_paths(removed_paths)
            .with_row_level_conflict(Some(row_level_conflict));
        let _ = commit
            .execute(0, ctx.task_ctx())?
            .try_collect::<Vec<_>>()
            .await?;
        Ok(())
    }

    fn make_data_file_with_id_bounds(
        table_url: &Url,
        name: &str,
        part: Option<&str>,
        include_partition: bool,
        min_id: i64,
        max_id: i64,
    ) -> DataFile {
        let mut df = make_data_file(table_url, name, part, 0, include_partition);
        df.lower_bounds.insert(
            1,
            Datum::new(PrimitiveType::Long, PrimitiveLiteral::Long(min_id)),
        );
        df.upper_bounds.insert(
            1,
            Datum::new(PrimitiveType::Long, PrimitiveLiteral::Long(max_id)),
        );
        df
    }

    fn make_scoped_position_delete_file(
        table_url: &Url,
        name: &str,
        part: Option<&str>,
        referenced_data_file: Option<String>,
        bounds: Option<(String, String)>,
    ) -> DataFile {
        let mut df = make_position_delete_file(table_url, name, part);
        df.referenced_data_file = referenced_data_file;
        if let Some((lower, upper)) = bounds {
            df.lower_bounds.insert(
                POSITION_DELETE_FILE_PATH_FIELD_ID,
                Datum::new(PrimitiveType::String, PrimitiveLiteral::String(lower)),
            );
            df.upper_bounds.insert(
                POSITION_DELETE_FILE_PATH_FIELD_ID,
                Datum::new(PrimitiveType::String, PrimitiveLiteral::String(upper)),
            );
        }
        df
    }

    fn part_eq_predicate(value: &str) -> Predicate {
        use datafusion_expr::{col, lit};
        Predicate::new(&test_schema(), &col("part").eq(lit(value)))
    }

    fn id_eq_predicate(value: i64) -> Predicate {
        use datafusion_expr::{col, lit};
        Predicate::new(&test_schema(), &col("id").eq(lit(value)))
    }

    #[test]
    fn imported_bounds_cannot_rule_out_conflicts_without_a_verified_mapping() {
        let url = Url::parse("memory:///table/").expect("table url");
        let mut file = make_data_file_with_id_bounds(&url, "old.parquet", Some("x"), true, 40, 40);
        file.column_sizes.insert(1, 64);
        let spec = partitioned_spec();
        let id = id_eq_predicate(41);
        assert!(!id.raw_file_may_match(&file, Some(&spec), true));
        assert!(OverwriteFilter::new(id).may_match_data_file(&file, Some(&spec)));
        assert!(
            !OverwriteFilter::new(part_eq_predicate("y")).may_match_data_file(&file, Some(&spec))
        );
    }

    #[test]
    fn isolation_level_table_properties_and_defaults() {
        let empty = HashMap::new();
        for cmd in [
            RowLevelCommand::Delete,
            RowLevelCommand::Truncate,
            RowLevelCommand::Update,
            RowLevelCommand::Merge,
        ] {
            assert_eq!(
                IsolationLevel::for_command(&empty, cmd).expect("default isolation"),
                IsolationLevel::Serializable
            );
        }

        let props = HashMap::from([
            (
                WRITE_DELETE_ISOLATION_LEVEL.to_string(),
                "snapshot".to_string(),
            ),
            (
                WRITE_UPDATE_ISOLATION_LEVEL.to_string(),
                "SNAPSHOT".to_string(),
            ),
            (
                WRITE_MERGE_ISOLATION_LEVEL.to_string(),
                "Serializable".to_string(),
            ),
        ]);
        assert_eq!(
            IsolationLevel::for_command(&props, RowLevelCommand::Delete).expect("delete"),
            IsolationLevel::Snapshot
        );
        assert_eq!(
            IsolationLevel::for_command(&props, RowLevelCommand::Update).expect("update"),
            IsolationLevel::Snapshot
        );
        assert_eq!(
            IsolationLevel::for_command(&props, RowLevelCommand::Merge).expect("merge"),
            IsolationLevel::Serializable
        );

        let invalid = HashMap::from([(
            WRITE_DELETE_ISOLATION_LEVEL.to_string(),
            "read-uncommitted".to_string(),
        )]);
        let err = IsolationLevel::for_command(&invalid, RowLevelCommand::Delete)
            .expect_err("invalid isolation level");
        assert!(
            err.to_string().contains("Unknown Iceberg isolation level"),
            "got: {err}"
        );
    }

    #[tokio::test]
    async fn concurrent_insert_and_row_level_snapshot_isolation_rebases() {
        let props = vec![
            (
                WRITE_DELETE_ISOLATION_LEVEL.to_string(),
                "snapshot".to_string(),
            ),
            (
                WRITE_UPDATE_ISOLATION_LEVEL.to_string(),
                "snapshot".to_string(),
            ),
            (
                WRITE_MERGE_ISOLATION_LEVEL.to_string(),
                "snapshot".to_string(),
            ),
        ];
        let (url, memory, ctx) = setup_table("rl_snap_vs_ins", partitioned_spec(), props).await;
        // Seed p1 and p2
        run_commit(
            &ctx,
            &url,
            SnapshotUpdateKind::FastAppend,
            vec![
                make_data_file(&url, "seed-p1.parquet", Some("p1"), 0, true),
                make_data_file(&url, "seed-p2.parquet", Some("p2"), 0, true),
            ],
            vec![],
            vec![],
            None,
            false,
            None,
            None,
        )
        .await
        .expect("seed");
        let base_snap = load_latest_meta(&memory, &url).await.current_snapshot_id;

        // Concurrent scheduled INSERT into p1 (same partition as UPDATE/DELETE/MERGE!)
        run_commit(
            &ctx,
            &url,
            SnapshotUpdateKind::FastAppend,
            vec![make_data_file(&url, "ins-p1.parquet", Some("p1"), 0, true)],
            vec![],
            vec![],
            None,
            false,
            None,
            None,
        )
        .await
        .expect("concurrent insert p1");
        let snap_after_insert = load_latest_meta(&memory, &url).await.current_snapshot_id;

        // CoW UPDATE on p1 from stale base_snap under snapshot isolation -> succeeds via rebase!
        run_row_level_commit(
            &ctx,
            &url,
            SnapshotUpdateKind::RowLevelRewrite,
            vec![make_data_file(&url, "upd-p1.parquet", Some("p1"), 0, true)],
            vec![],
            vec![format!("{url}data/seed-p1.parquet")],
            vec![],
            Some(base_snap),
            RowLevelConflictValidation::new(RowLevelCommand::Update, Some(part_eq_predicate("p1"))),
        )
        .await
        .expect("CoW update under snapshot isolation must rebase over concurrent insert");

        let meta_after_update = load_latest_meta(&memory, &url).await;
        assert_eq!(
            meta_after_update
                .current_snapshot()
                .expect("update snap")
                .parent_snapshot_id,
            snap_after_insert
        );

        // MoR DELETE on seed-p2 from stale base_snap under snapshot isolation -> succeeds via rebase!
        run_row_level_commit(
            &ctx,
            &url,
            SnapshotUpdateKind::RowDelta,
            vec![],
            vec![make_scoped_position_delete_file(
                &url,
                "del-p2.parquet",
                Some("p2"),
                Some(format!("{url}data/seed-p2.parquet")),
                None,
            )],
            vec![],
            vec![format!("{url}data/seed-p2.parquet")],
            Some(base_snap),
            RowLevelConflictValidation::new(RowLevelCommand::Delete, Some(part_eq_predicate("p2"))),
        )
        .await
        .expect("MoR delete under snapshot isolation must rebase over concurrent insert + update");

        // Unfiltered MERGE insert-only from stale base_snap under snapshot isolation -> succeeds!
        run_row_level_commit(
            &ctx,
            &url,
            SnapshotUpdateKind::FastAppend,
            vec![make_data_file(
                &url,
                "merge-p1.parquet",
                Some("p1"),
                0,
                true,
            )],
            vec![],
            vec![],
            vec![],
            Some(base_snap),
            RowLevelConflictValidation::new(RowLevelCommand::Merge, None),
        )
        .await
        .expect("MERGE under snapshot isolation must rebase over concurrent inserts");

        assert_eq!(
            live_data_paths(&memory, &url).await,
            vec![
                format!("{url}data/ins-p1.parquet"),
                format!("{url}data/merge-p1.parquet"),
                format!("{url}data/seed-p2.parquet"),
                format!("{url}data/upd-p1.parquet"),
            ]
        );
    }

    #[tokio::test]
    async fn concurrent_insert_matching_filter_serializable_conflicts() {
        // No isolation-level properties set -> defaults to serializable!
        let (url, memory, ctx) = setup_table("rl_ser_conflict", partitioned_spec(), vec![]).await;
        run_commit(
            &ctx,
            &url,
            SnapshotUpdateKind::FastAppend,
            vec![make_data_file(&url, "seed-p1.parquet", Some("p1"), 0, true)],
            vec![],
            vec![],
            None,
            false,
            None,
            None,
        )
        .await
        .expect("seed");
        let base_snap = load_latest_meta(&memory, &url).await.current_snapshot_id;

        // Concurrent INSERT into p1 (matches filter part='p1')
        run_commit(
            &ctx,
            &url,
            SnapshotUpdateKind::FastAppend,
            vec![make_data_file(&url, "ins-p1.parquet", Some("p1"), 0, true)],
            vec![],
            vec![],
            None,
            false,
            None,
            None,
        )
        .await
        .expect("concurrent insert p1");

        // CoW DELETE with filter part='p1' -> conflicts under default serializable isolation
        let err = run_row_level_commit(
            &ctx,
            &url,
            SnapshotUpdateKind::RowLevelRewrite,
            vec![],
            vec![],
            vec![format!("{url}data/seed-p1.parquet")],
            vec![],
            Some(base_snap),
            RowLevelConflictValidation::new(RowLevelCommand::Delete, Some(part_eq_predicate("p1"))),
        )
        .await
        .expect_err("DELETE matching concurrent insert must conflict under serializable");
        assert!(
            err.to_string().contains("serializable isolation"),
            "got: {err}"
        );

        // MoR UPDATE with filter part='p1' -> conflicts under serializable isolation
        let err = run_row_level_commit(
            &ctx,
            &url,
            SnapshotUpdateKind::RowDelta,
            vec![make_data_file(&url, "upd-p1.parquet", Some("p1"), 0, true)],
            vec![make_scoped_position_delete_file(
                &url,
                "del-p1.parquet",
                Some("p1"),
                Some(format!("{url}data/seed-p1.parquet")),
                None,
            )],
            vec![],
            vec![format!("{url}data/seed-p1.parquet")],
            Some(base_snap),
            RowLevelConflictValidation::new(RowLevelCommand::Update, Some(part_eq_predicate("p1"))),
        )
        .await
        .expect_err("MoR UPDATE matching concurrent insert must conflict under serializable");
        assert!(
            err.to_string().contains("serializable isolation"),
            "got: {err}"
        );

        // Unfiltered MERGE -> conflicts with any concurrent insert under serializable isolation
        let err = run_row_level_commit(
            &ctx,
            &url,
            SnapshotUpdateKind::RowLevelRewrite,
            vec![make_data_file(
                &url,
                "merge-p1.parquet",
                Some("p1"),
                0,
                true,
            )],
            vec![],
            vec![format!("{url}data/seed-p1.parquet")],
            vec![],
            Some(base_snap),
            RowLevelConflictValidation::new(RowLevelCommand::Merge, None),
        )
        .await
        .expect_err("Unfiltered MERGE must conflict under serializable");
        assert!(
            err.to_string().contains("serializable isolation"),
            "got: {err}"
        );
    }

    #[tokio::test]
    async fn concurrent_insert_disjoint_partition_and_bounds_serializable_rebases() {
        let (url, memory, ctx) = setup_table("rl_ser_disjoint", partitioned_spec(), vec![]).await;
        run_commit(
            &ctx,
            &url,
            SnapshotUpdateKind::FastAppend,
            vec![
                make_data_file_with_id_bounds(&url, "seed-p1.parquet", Some("p1"), true, 1, 10),
                make_data_file_with_id_bounds(&url, "seed-p2.parquet", Some("p2"), true, 1, 10),
            ],
            vec![],
            vec![],
            None,
            false,
            None,
            None,
        )
        .await
        .expect("seed");
        let base_snap = load_latest_meta(&memory, &url).await.current_snapshot_id;

        // Concurrent INSERT into partition p2 with id in [100, 200]
        run_commit(
            &ctx,
            &url,
            SnapshotUpdateKind::FastAppend,
            vec![make_data_file_with_id_bounds(
                &url,
                "ins-p2.parquet",
                Some("p2"),
                true,
                100,
                200,
            )],
            vec![],
            vec![],
            None,
            false,
            None,
            None,
        )
        .await
        .expect("concurrent insert p2");

        // 1. Disjoint partition: DELETE WHERE part='p1' under serializable -> succeeds via rebase!
        run_row_level_commit(
            &ctx,
            &url,
            SnapshotUpdateKind::RowLevelRewrite,
            vec![],
            vec![],
            vec![format!("{url}data/seed-p1.parquet")],
            vec![],
            Some(base_snap),
            RowLevelConflictValidation::new(RowLevelCommand::Delete, Some(part_eq_predicate("p1"))),
        )
        .await
        .expect("disjoint partition DELETE under serializable must rebase");

        // 2. Disjoint column bounds: UPDATE WHERE id = 5 (touching seed-p2) under serializable ->
        //    ins-p2 has id in [100, 200], so id=5 cannot match -> succeeds via rebase!
        run_row_level_commit(
            &ctx,
            &url,
            SnapshotUpdateKind::RowLevelRewrite,
            vec![make_data_file_with_id_bounds(
                &url,
                "upd-p2.parquet",
                Some("p2"),
                true,
                1,
                10,
            )],
            vec![],
            vec![format!("{url}data/seed-p2.parquet")],
            vec![],
            Some(base_snap),
            RowLevelConflictValidation::new(RowLevelCommand::Update, Some(id_eq_predicate(5))),
        )
        .await
        .expect("disjoint column-bounds UPDATE under serializable must rebase");

        assert_eq!(
            live_data_paths(&memory, &url).await,
            vec![
                format!("{url}data/ins-p2.parquet"),
                format!("{url}data/upd-p2.parquet"),
            ]
        );
    }

    #[tokio::test]
    async fn concurrent_delete_update_same_file_conflicts_under_both_isolations() {
        for (name, isolation) in [
            ("same_file_snap", IsolationLevel::Snapshot),
            ("same_file_ser", IsolationLevel::Serializable),
        ] {
            let iso_str = match isolation {
                IsolationLevel::Snapshot => "snapshot",
                IsolationLevel::Serializable => "serializable",
            };
            let props = vec![
                (
                    WRITE_DELETE_ISOLATION_LEVEL.to_string(),
                    iso_str.to_string(),
                ),
                (
                    WRITE_UPDATE_ISOLATION_LEVEL.to_string(),
                    iso_str.to_string(),
                ),
            ];
            let (url, memory, ctx) = setup_table(name, partitioned_spec(), props).await;
            run_commit(
                &ctx,
                &url,
                SnapshotUpdateKind::FastAppend,
                vec![
                    make_data_file(&url, "f1.parquet", Some("p1"), 0, true),
                    make_data_file(&url, "f2.parquet", Some("p1"), 0, true),
                ],
                vec![],
                vec![],
                None,
                false,
                None,
                None,
            )
            .await
            .expect("seed");
            let base_snap = load_latest_meta(&memory, &url).await.current_snapshot_id;

            // Writer A (CoW DELETE) deletes f1.parquet
            run_row_level_commit(
                &ctx,
                &url,
                SnapshotUpdateKind::RowLevelRewrite,
                vec![],
                vec![],
                vec![format!("{url}data/f1.parquet")],
                vec![],
                Some(base_snap),
                RowLevelConflictValidation::new(
                    RowLevelCommand::Delete,
                    Some(part_eq_predicate("p1")),
                ),
            )
            .await
            .expect("writer A delete f1");

            // Writer B (CoW UPDATE) also tries to rewrite f1.parquet from base_snap -> MUST CONFLICT
            let err = run_row_level_commit(
                &ctx,
                &url,
                SnapshotUpdateKind::RowLevelRewrite,
                vec![make_data_file(&url, "f1-upd.parquet", Some("p1"), 0, true)],
                vec![],
                vec![format!("{url}data/f1.parquet")],
                vec![],
                Some(base_snap),
                RowLevelConflictValidation::new(
                    RowLevelCommand::Update,
                    Some(part_eq_predicate("p1")),
                ),
            )
            .await
            .expect_err("CoW touching same deleted data file must conflict");
            assert!(
                err.to_string().contains("concurrently deleted"),
                "got: {err}"
            );

            // Writer C (MoR DELETE) tries to add position delete referencing f1.parquet -> MUST CONFLICT
            let err = run_row_level_commit(
                &ctx,
                &url,
                SnapshotUpdateKind::RowDelta,
                vec![],
                vec![make_scoped_position_delete_file(
                    &url,
                    "del-f1.parquet",
                    Some("p1"),
                    Some(format!("{url}data/f1.parquet")),
                    None,
                )],
                vec![],
                vec![format!("{url}data/f1.parquet")],
                Some(base_snap),
                RowLevelConflictValidation::new(
                    RowLevelCommand::Delete,
                    Some(part_eq_predicate("p1")),
                ),
            )
            .await
            .expect_err("MoR referencing concurrently deleted data file must conflict");
            assert!(
                err.to_string().contains("concurrently deleted"),
                "got: {err}"
            );

            // Now Writer D (MoR DELETE) adds a position delete on f2.parquet
            let snap_before_mor = load_latest_meta(&memory, &url).await.current_snapshot_id;
            run_row_level_commit(
                &ctx,
                &url,
                SnapshotUpdateKind::RowDelta,
                vec![],
                vec![make_scoped_position_delete_file(
                    &url,
                    "del-f2.parquet",
                    Some("p1"),
                    Some(format!("{url}data/f2.parquet")),
                    None,
                )],
                vec![],
                vec![format!("{url}data/f2.parquet")],
                Some(snap_before_mor),
                RowLevelConflictValidation::new(
                    RowLevelCommand::Delete,
                    Some(part_eq_predicate("p1")),
                ),
            )
            .await
            .expect("writer D mor delete f2");

            // Writer E (CoW UPDATE) tries to rewrite f2.parquet from snap_before_mor -> MUST CONFLICT
            let err = run_row_level_commit(
                &ctx,
                &url,
                SnapshotUpdateKind::RowLevelRewrite,
                vec![make_data_file(&url, "f2-upd.parquet", Some("p1"), 0, true)],
                vec![],
                vec![format!("{url}data/f2.parquet")],
                vec![],
                Some(snap_before_mor),
                RowLevelConflictValidation::new(
                    RowLevelCommand::Update,
                    Some(part_eq_predicate("p1")),
                ),
            )
            .await
            .expect_err("CoW rewriting file with concurrent delete file must conflict");
            assert!(
                err.to_string().contains("conflicting added delete file"),
                "got: {err}"
            );

            // Writer F (MoR UPDATE) tries to add position delete on f2.parquet from snap_before_mor -> MUST CONFLICT
            let err = run_row_level_commit(
                &ctx,
                &url,
                SnapshotUpdateKind::RowDelta,
                vec![],
                vec![make_scoped_position_delete_file(
                    &url,
                    "del-f2-2.parquet",
                    Some("p1"),
                    Some(format!("{url}data/f2.parquet")),
                    None,
                )],
                vec![],
                vec![format!("{url}data/f2.parquet")],
                Some(snap_before_mor),
                RowLevelConflictValidation::new(
                    RowLevelCommand::Update,
                    Some(part_eq_predicate("p1")),
                ),
            )
            .await
            .expect_err("MoR touching same file with concurrent delete file must conflict");
            assert!(
                err.to_string().contains("conflicting added delete file"),
                "got: {err}"
            );
        }
    }

    #[tokio::test]
    async fn concurrent_delete_update_disjoint_files_and_partitions_rebases() {
        for (name, isolation) in [
            ("disjoint_snap", "snapshot"),
            ("disjoint_ser", "serializable"),
        ] {
            let props = vec![
                (
                    WRITE_DELETE_ISOLATION_LEVEL.to_string(),
                    isolation.to_string(),
                ),
                (
                    WRITE_UPDATE_ISOLATION_LEVEL.to_string(),
                    isolation.to_string(),
                ),
            ];
            let (url, memory, ctx) = setup_table(name, partitioned_spec(), props).await;
            run_commit(
                &ctx,
                &url,
                SnapshotUpdateKind::FastAppend,
                vec![
                    make_data_file(&url, "f-p1.parquet", Some("p1"), 0, true),
                    make_data_file(&url, "f-p2.parquet", Some("p2"), 0, true),
                    make_data_file(&url, "f-p3.parquet", Some("p3"), 0, true),
                ],
                vec![],
                vec![],
                None,
                false,
                None,
                None,
            )
            .await
            .expect("seed");
            let base_snap = load_latest_meta(&memory, &url).await.current_snapshot_id;

            // Writer A: CoW UPDATE on p1
            run_row_level_commit(
                &ctx,
                &url,
                SnapshotUpdateKind::RowLevelRewrite,
                vec![make_data_file(
                    &url,
                    "f-p1-new.parquet",
                    Some("p1"),
                    0,
                    true,
                )],
                vec![],
                vec![format!("{url}data/f-p1.parquet")],
                vec![],
                Some(base_snap),
                RowLevelConflictValidation::new(
                    RowLevelCommand::Update,
                    Some(part_eq_predicate("p1")),
                ),
            )
            .await
            .expect("writer A update p1");

            // Writer B: CoW DELETE on p2 from stale base_snap -> disjoint -> succeeds via rebase!
            run_row_level_commit(
                &ctx,
                &url,
                SnapshotUpdateKind::RowLevelRewrite,
                vec![],
                vec![],
                vec![format!("{url}data/f-p2.parquet")],
                vec![],
                Some(base_snap),
                RowLevelConflictValidation::new(
                    RowLevelCommand::Delete,
                    Some(part_eq_predicate("p2")),
                ),
            )
            .await
            .expect("writer B delete p2 must rebase");

            // Writer C: MoR DELETE on p3 (partition-scoped position delete with file_path bounds)
            // from stale base_snap -> disjoint -> succeeds via rebase!
            let f_p3 = format!("{url}data/f-p3.parquet");
            run_row_level_commit(
                &ctx,
                &url,
                SnapshotUpdateKind::RowDelta,
                vec![],
                vec![make_scoped_position_delete_file(
                    &url,
                    "del-p3.parquet",
                    Some("p3"),
                    None,
                    Some((f_p3.clone(), f_p3.clone())),
                )],
                vec![],
                vec![f_p3],
                Some(base_snap),
                RowLevelConflictValidation::new(
                    RowLevelCommand::Delete,
                    Some(part_eq_predicate("p3")),
                ),
            )
            .await
            .expect("writer C mor delete p3 must rebase");

            assert_eq!(
                live_data_paths(&memory, &url).await,
                vec![
                    format!("{url}data/f-p1-new.parquet"),
                    format!("{url}data/f-p3.parquet"),
                ]
            );
        }
    }

    #[tokio::test]
    async fn concurrent_insert_plus_insert_all_succeed_via_rebase() {
        let (url, memory, ctx) =
            setup_table("concurrent_inserts", partitioned_spec(), vec![]).await;
        let barrier = Arc::new(tokio::sync::Barrier::new(8));
        let mut handles = Vec::new();
        for i in 0..8 {
            let ctx = ctx.clone();
            let url = url.clone();
            let barrier = Arc::clone(&barrier);
            handles.push(tokio::spawn(async move {
                barrier.wait().await;
                run_commit(
                    &ctx,
                    &url,
                    SnapshotUpdateKind::FastAppend,
                    vec![make_data_file(
                        &url,
                        &format!("ins-{i}.parquet"),
                        Some("p1"),
                        0,
                        true,
                    )],
                    vec![],
                    vec![],
                    None,
                    false,
                    None,
                    None,
                )
                .await
            }));
        }
        for handle in handles {
            handle.await.expect("join").expect("concurrent insert");
        }
        let paths = live_data_paths(&memory, &url).await;
        assert_eq!(paths.len(), 8, "all 8 inserts must be live: {paths:?}");
    }

    #[tokio::test]
    async fn concurrent_scheduled_inserts_and_row_level_updates_snapshot_isolation() {
        let props = vec![
            (
                WRITE_DELETE_ISOLATION_LEVEL.to_string(),
                "snapshot".to_string(),
            ),
            (
                WRITE_UPDATE_ISOLATION_LEVEL.to_string(),
                "snapshot".to_string(),
            ),
        ];
        let (url, memory, ctx) =
            setup_table("concurrent_ins_upd_del", partitioned_spec(), props).await;
        // Seed 4 files to be updated/deleted concurrently while 4 INSERTs also race
        run_commit(
            &ctx,
            &url,
            SnapshotUpdateKind::FastAppend,
            vec![
                make_data_file(&url, "seed-0.parquet", Some("p1"), 0, true),
                make_data_file(&url, "seed-1.parquet", Some("p1"), 0, true),
                make_data_file(&url, "seed-2.parquet", Some("p1"), 0, true),
                make_data_file(&url, "seed-3.parquet", Some("p1"), 0, true),
            ],
            vec![],
            vec![],
            None,
            false,
            None,
            None,
        )
        .await
        .expect("seed");
        let base_snap = load_latest_meta(&memory, &url).await.current_snapshot_id;

        let barrier = Arc::new(tokio::sync::Barrier::new(8));
        let mut handles = Vec::new();
        // 4 concurrent INSERTs into the same partition p1
        for i in 0..4 {
            let ctx = ctx.clone();
            let url = url.clone();
            let barrier = Arc::clone(&barrier);
            handles.push(tokio::spawn(async move {
                barrier.wait().await;
                run_commit(
                    &ctx,
                    &url,
                    SnapshotUpdateKind::FastAppend,
                    vec![make_data_file(
                        &url,
                        &format!("sched-ins-{i}.parquet"),
                        Some("p1"),
                        0,
                        true,
                    )],
                    vec![],
                    vec![],
                    None,
                    false,
                    None,
                    None,
                )
                .await
            }));
        }
        // 2 concurrent CoW UPDATEs + 2 concurrent CoW DELETEs on disjoint seed files in p1
        for i in 0..4 {
            let ctx = ctx.clone();
            let url = url.clone();
            let barrier = Arc::clone(&barrier);
            handles.push(tokio::spawn(async move {
                barrier.wait().await;
                let (cmd, added) = if i < 2 {
                    (
                        RowLevelCommand::Update,
                        vec![make_data_file(
                            &url,
                            &format!("upd-{i}.parquet"),
                            Some("p1"),
                            0,
                            true,
                        )],
                    )
                } else {
                    (RowLevelCommand::Delete, vec![])
                };
                run_row_level_commit(
                    &ctx,
                    &url,
                    SnapshotUpdateKind::RowLevelRewrite,
                    added,
                    vec![],
                    vec![format!("{url}data/seed-{i}.parquet")],
                    vec![],
                    Some(base_snap),
                    RowLevelConflictValidation::new(cmd, Some(part_eq_predicate("p1"))),
                )
                .await
            }));
        }
        for handle in handles {
            handle
                .await
                .expect("join")
                .expect("concurrent snapshot-isolation commit must succeed");
        }
        // 4 scheduled inserts + 2 updated files = 6 live files (all 4 seed files removed)
        let paths = live_data_paths(&memory, &url).await;
        assert_eq!(
            paths,
            vec![
                format!("{url}data/sched-ins-0.parquet"),
                format!("{url}data/sched-ins-1.parquet"),
                format!("{url}data/sched-ins-2.parquet"),
                format!("{url}data/sched-ins-3.parquet"),
                format!("{url}data/upd-0.parquet"),
                format!("{url}data/upd-1.parquet"),
            ]
        );
    }

    #[tokio::test]
    async fn mor_v2_concurrent_deletes_compose_while_v3_dvs_and_mor_updates_conflict() {
        // 1. V2: Two concurrent MoR DELETEs (position deletes) on the SAME data file succeed
        //    via rebase (matches Apache Iceberg SparkPositionDeltaWrite).
        let (url, memory, ctx) = setup_table(
            "mor_v2_del_compose",
            partitioned_spec(),
            vec![(
                WRITE_DELETE_ISOLATION_LEVEL.to_string(),
                "snapshot".to_string(),
            )],
        )
        .await;
        run_commit(
            &ctx,
            &url,
            SnapshotUpdateKind::FastAppend,
            vec![make_data_file(&url, "f1.parquet", Some("p1"), 0, true)],
            vec![],
            vec![],
            None,
            false,
            None,
            None,
        )
        .await
        .expect("seed");
        let base_snap = load_latest_meta(&memory, &url).await.current_snapshot_id;
        let f1_path = format!("{url}data/f1.parquet");

        run_row_level_commit(
            &ctx,
            &url,
            SnapshotUpdateKind::RowDelta,
            vec![],
            vec![make_scoped_position_delete_file(
                &url,
                "del-1.parquet",
                Some("p1"),
                Some(f1_path.clone()),
                None,
            )],
            vec![],
            vec![f1_path.clone()],
            Some(base_snap),
            RowLevelConflictValidation::new(RowLevelCommand::Delete, Some(part_eq_predicate("p1"))),
        )
        .await
        .expect("first v2 MoR delete");

        run_row_level_commit(
            &ctx,
            &url,
            SnapshotUpdateKind::RowDelta,
            vec![],
            vec![make_scoped_position_delete_file(
                &url,
                "del-2.parquet",
                Some("p1"),
                Some(f1_path.clone()),
                None,
            )],
            vec![],
            vec![f1_path.clone()],
            Some(base_snap),
            RowLevelConflictValidation::new(RowLevelCommand::Delete, Some(part_eq_predicate("p1"))),
        )
        .await
        .expect("second concurrent v2 MoR delete on same file must compose via rebase");

        // 2. V3: Two concurrent MoR DELETEs adding deletion vectors for the SAME data file
        //    MUST conflict via validate_added_dvs.
        let (v3_url, v3_memory, v3_ctx) = setup_table(
            "mor_v3_dv_conflict",
            partitioned_spec(),
            vec![
                ("format-version".to_string(), "3".to_string()),
                (
                    WRITE_DELETE_ISOLATION_LEVEL.to_string(),
                    "snapshot".to_string(),
                ),
            ],
        )
        .await;
        run_commit(
            &v3_ctx,
            &v3_url,
            SnapshotUpdateKind::FastAppend,
            vec![make_data_file(&v3_url, "f1.parquet", Some("p1"), 0, true)],
            vec![],
            vec![],
            None,
            false,
            None,
            None,
        )
        .await
        .expect("seed v3");
        let v3_base_snap = load_latest_meta(&v3_memory, &v3_url)
            .await
            .current_snapshot_id;
        let v3_f1_path = format!("{v3_url}data/f1.parquet");

        let make_dv = |name: &str| {
            let mut dv = make_scoped_position_delete_file(
                &v3_url,
                name,
                Some("p1"),
                Some(v3_f1_path.clone()),
                None,
            );
            dv.file_format = DataFileFormat::Puffin;
            dv.content_offset = Some(4);
            dv.content_size_in_bytes = Some(64);
            dv
        };

        run_row_level_commit(
            &v3_ctx,
            &v3_url,
            SnapshotUpdateKind::RowDelta,
            vec![],
            vec![make_dv("dv-1.puffin")],
            vec![],
            vec![v3_f1_path.clone()],
            Some(v3_base_snap),
            RowLevelConflictValidation::new(RowLevelCommand::Delete, Some(part_eq_predicate("p1"))),
        )
        .await
        .expect("first v3 DV delete");

        let err = run_row_level_commit(
            &v3_ctx,
            &v3_url,
            SnapshotUpdateKind::RowDelta,
            vec![],
            vec![make_dv("dv-2.puffin")],
            vec![],
            vec![v3_f1_path.clone()],
            Some(v3_base_snap),
            RowLevelConflictValidation::new(RowLevelCommand::Delete, Some(part_eq_predicate("p1"))),
        )
        .await
        .expect_err("concurrent v3 DV for same data file must conflict");
        assert!(
            err.to_string()
                .contains("concurrently added deletion vector"),
            "got: {err}"
        );
    }

    async fn live_delete_paths(
        memory: &Arc<object_store::memory::InMemory>,
        table_url: &Url,
    ) -> Vec<String> {
        let store: Arc<dyn ObjectStore> = memory.clone();
        let store_ctx = StoreContext::new(store, table_url).expect("store context");
        let meta = load_latest_meta(memory, table_url).await;
        let mut files: Vec<String> = collect_live_files(&store_ctx, &meta, 1, |f| {
            Ok((f.content != DataContentType::Data).then_some(f.file_path))
        })
        .await
        .expect("live delete files");
        files.sort();
        files
    }

    fn make_equality_delete_file(table_url: &Url, name: &str, part: Option<&str>) -> DataFile {
        let mut df = make_data_file(table_url, name, part, 0, true);
        df.content = DataContentType::EqualityDeletes;
        df.equality_ids = vec![1];
        df.record_count = 2;
        df
    }

    #[tokio::test]
    async fn scoped_overwrite_with_active_deletes_rebases_disjoint_and_conflicts_overlap() {
        let (url, memory, ctx) = setup_table("ow_active_deletes", partitioned_spec(), vec![]).await;
        // Seed p1 and p2 data files
        run_commit(
            &ctx,
            &url,
            SnapshotUpdateKind::FastAppend,
            vec![
                make_data_file(&url, "seed-p1.parquet", Some("p1"), 0, true),
                make_data_file(&url, "seed-p2.parquet", Some("p2"), 0, true),
            ],
            vec![],
            vec![],
            None,
            false,
            None,
            None,
        )
        .await
        .expect("seed data");

        // Add active equality delete on p1 and partition-scoped position delete on p2
        run_commit(
            &ctx,
            &url,
            SnapshotUpdateKind::RowDelta,
            vec![],
            vec![
                make_equality_delete_file(&url, "eq-p1.parquet", Some("p1")),
                make_position_delete_file(&url, "pos-p2.parquet", Some("p2")),
            ],
            vec![],
            None,
            false,
            None,
            None,
        )
        .await
        .expect("seed deletes");
        let base_snap = load_latest_meta(&memory, &url).await.current_snapshot_id;

        // Concurrent RowDelta adds another delete file on disjoint partition p2
        run_commit(
            &ctx,
            &url,
            SnapshotUpdateKind::RowDelta,
            vec![],
            vec![make_position_delete_file(
                &url,
                "pos-p2-concurrent.parquet",
                Some("p2"),
            )],
            vec![],
            None,
            false,
            None,
            None,
        )
        .await
        .expect("concurrent delete on p2");

        // Dynamic overwrite of p1 from stale base_snap must rebase onto the concurrent p2 delete:
        // removes seed-p1 + eq-p1 while keeping BOTH p2 delete files intact.
        run_commit(
            &ctx,
            &url,
            SnapshotUpdateKind::CopyOnWrite,
            vec![make_data_file(&url, "ow-p1.parquet", Some("p1"), 0, true)],
            vec![],
            vec![],
            Some(base_snap),
            true,
            None,
            None,
        )
        .await
        .expect("disjoint dynamic overwrite p1 must rebase and drop p1 deletes");

        assert_eq!(
            live_data_paths(&memory, &url).await,
            vec![
                format!("{url}data/ow-p1.parquet"),
                format!("{url}data/seed-p2.parquet"),
            ]
        );
        assert_eq!(
            live_delete_paths(&memory, &url).await,
            vec![
                format!("{url}data/pos-p2-concurrent.parquet"),
                format!("{url}data/pos-p2.parquet"),
            ]
        );
        // Verify snapshot summary does not emit removed-position-deletes when only equality deletes were removed
        let meta = load_latest_meta(&memory, &url).await;
        let summary = &meta
            .current_snapshot()
            .expect("snap")
            .summary()
            .additional_properties;
        assert_eq!(
            summary.get("removed-delete-files").map(String::as_str),
            Some("1")
        );
        assert_eq!(
            summary
                .get("removed-equality-delete-files")
                .map(String::as_str),
            Some("1")
        );
        assert_eq!(
            summary.get("removed-equality-deletes").map(String::as_str),
            Some("2")
        );
        assert!(!summary.contains_key("removed-position-deletes"));
        assert_eq!(
            summary.get("total-delete-files").map(String::as_str),
            Some("2")
        );
        assert_eq!(
            summary.get("total-equality-deletes").map(String::as_str),
            Some("0")
        );
        assert_eq!(
            summary.get("total-position-deletes").map(String::as_str),
            Some("2")
        );

        // Predicate overwrite of p2 from stale base_snap MUST conflict with concurrent delete on p2
        let err = run_commit(
            &ctx,
            &url,
            SnapshotUpdateKind::CopyOnWrite,
            vec![make_data_file(&url, "ow-p2.parquet", Some("p2"), 0, true)],
            vec![],
            vec![format!("{url}data/seed-p2.parquet")],
            Some(base_snap),
            false,
            Some(make_part_eq_filter("p2")),
            None,
        )
        .await
        .expect_err("predicate overwrite p2 must conflict with concurrent delete on p2");
        assert!(err.to_string().contains("added delete"), "got: {err}");

        // Now predicate overwrite of p2 from current snapshot with concurrent disjoint append on p1
        let snap_before_pred = load_latest_meta(&memory, &url).await.current_snapshot_id;
        run_commit(
            &ctx,
            &url,
            SnapshotUpdateKind::FastAppend,
            vec![make_data_file(
                &url,
                "append-p1.parquet",
                Some("p1"),
                0,
                true,
            )],
            vec![],
            vec![],
            None,
            false,
            None,
            None,
        )
        .await
        .expect("disjoint append p1");
        run_commit(
            &ctx,
            &url,
            SnapshotUpdateKind::CopyOnWrite,
            vec![make_data_file(&url, "pred-p2.parquet", Some("p2"), 0, true)],
            vec![],
            vec![format!("{url}data/seed-p2.parquet")],
            Some(snap_before_pred),
            false,
            Some(make_part_eq_filter("p2")),
            None,
        )
        .await
        .expect("predicate overwrite p2 must rebase and drop both p2 deletes");
        assert_eq!(
            live_data_paths(&memory, &url).await,
            vec![
                format!("{url}data/append-p1.parquet"),
                format!("{url}data/ow-p1.parquet"),
                format!("{url}data/pred-p2.parquet"),
            ]
        );
        assert!(live_delete_paths(&memory, &url).await.is_empty());
        let meta = load_latest_meta(&memory, &url).await;
        let summary = &meta
            .current_snapshot()
            .expect("snap")
            .summary()
            .additional_properties;
        assert_eq!(
            summary.get("removed-delete-files").map(String::as_str),
            Some("2")
        );
        assert_eq!(
            summary
                .get("removed-position-delete-files")
                .map(String::as_str),
            Some("2")
        );
        assert_eq!(
            summary.get("removed-position-deletes").map(String::as_str),
            Some("2")
        );
        assert_eq!(
            summary.get("total-delete-files").map(String::as_str),
            Some("0")
        );
        assert_eq!(
            summary.get("total-position-deletes").map(String::as_str),
            Some("0")
        );
    }

    #[tokio::test]
    async fn dynamic_overwrite_conflicts_with_concurrent_full_overwrite_dropping_partition() {
        let (url, memory, ctx) = setup_table("dyn_vs_full_ow", partitioned_spec(), vec![]).await;
        run_commit(
            &ctx,
            &url,
            SnapshotUpdateKind::FastAppend,
            vec![
                make_data_file(&url, "seed-p1.parquet", Some("p1"), 0, true),
                make_data_file(&url, "seed-p2.parquet", Some("p2"), 0, true),
            ],
            vec![],
            vec![],
            None,
            false,
            None,
            None,
        )
        .await
        .expect("seed");
        let base_snap = load_latest_meta(&memory, &url).await.current_snapshot_id;

        // Concurrent full overwrite replaces entire table with only p2 (dropping p1 without explicit Deleted entries)
        run_commit(
            &ctx,
            &url,
            SnapshotUpdateKind::FullOverwrite,
            vec![make_data_file(&url, "full-p2.parquet", Some("p2"), 0, true)],
            vec![],
            vec![],
            None,
            false,
            None,
            None,
        )
        .await
        .expect("full overwrite");

        let err = run_commit(
            &ctx,
            &url,
            SnapshotUpdateKind::CopyOnWrite,
            vec![make_data_file(&url, "dyn-p1.parquet", Some("p1"), 0, true)],
            vec![],
            vec![],
            Some(base_snap),
            true,
            None,
            None,
        )
        .await
        .expect_err("dynamic overwrite p1 must conflict when concurrent FullOverwrite dropped p1");
        assert!(err.to_string().contains("conflict"), "got: {err}");
    }
}
