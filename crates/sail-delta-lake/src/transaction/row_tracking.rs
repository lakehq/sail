// SPDX-License-Identifier: Apache-2.0

//! Writer support for the Delta `rowTracking` table feature.
//!
//! See <https://github.com/delta-io/delta/blob/fddd2ed2da1c79a857ec24f0c3038706280f346d/PROTOCOL.md#writer-requirements-for-row-tracking>.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use sail_common::utils::string::spark_case_insensitive_name_eq;

use crate::spec::{
    Add, ColumnMappingMode, CommitAction, DeltaError, DeltaOperation, DeltaResult,
    ENABLE_ROW_TRACKING_KEY, LogicalFileKey, MATERIALIZED_ROW_COMMIT_VERSION_COLUMN_NAME_KEY,
    MATERIALIZED_ROW_ID_COLUMN_NAME_KEY, MISSING_ROW_ID_HIGH_WATER_MARK, Metadata, Protocol,
    ROW_TRACKING_DOMAIN_NAME, ROW_TRACKING_PRESERVED_TAG, ROW_TRACKING_SUSPENDED_KEY,
    RowTrackingDomain, StructType, TableFeature, TransactionError, logical_file_key,
    row_tracking_enabled, row_tracking_suspended,
};
use crate::table::DeltaSnapshot;

fn supports_row_tracking(protocol: &Protocol) -> bool {
    protocol.supports_writer_feature(&TableFeature::RowTracking)
}

/// Compare feature sets, including implicit legacy features. The order of
/// features in a protocol action differs between Delta writers.
pub(super) fn is_backfill_upgrade(before: &Protocol, after: &Protocol) -> bool {
    if supports_row_tracking(before)
        || before.min_reader_version() != after.min_reader_version()
        || after.min_writer_version() != 7
    {
        return false;
    }
    let (readers, writers) = before.table_features_for_upgrade();
    let (new_readers, new_writers) = after.table_features_for_upgrade();
    let mut expected: HashSet<_> = writers.into_iter().collect();
    expected.extend([TableFeature::RowTracking, TableFeature::DomainMetadata]);
    expected == new_writers.into_iter().collect()
        && readers.into_iter().collect::<HashSet<_>>() == new_readers.into_iter().collect()
}

/// Only the enablement flag and previously unset materialized column names
/// may change. Compare the full metadata so e.g. a concurrent schema change
/// still conflicts, regardless of commit tags.
pub(super) fn is_enablement_only(before: &Metadata, after: &Metadata) -> bool {
    if row_tracking_enabled(before.configuration()) || !row_tracking_enabled(after.configuration())
    {
        return false;
    }
    let mut expected = before.configuration().clone();
    for key in [
        ENABLE_ROW_TRACKING_KEY,
        MATERIALIZED_ROW_ID_COLUMN_NAME_KEY,
        MATERIALIZED_ROW_COMMIT_VERSION_COLUMN_NAME_KEY,
    ] {
        let Some(value) = after.configuration().get(key) else {
            return false;
        };
        if key == ENABLE_ROW_TRACKING_KEY || !expected.contains_key(key) {
            expected.insert(key.to_string(), value.clone());
        }
    }
    &before.clone().with_configuration(expected) == after
}

/// Carries the row tracking configuration of a table that is replaced to the configuration
/// of the new table, as Delta Spark does (`OptimisticTransaction.scala:1033-1037`).
///
/// If the replaced table supports row tracking, the new table keeps the names of its materialized
/// row tracking columns, and retains `delta.enableRowTracking` unless the new configuration
/// explicitly sets `delta.enableRowTracking` (so replacing an enabled table with
/// `delta.rowTrackingSuspended = 'true'` without setting `delta.enableRowTracking = 'false'`
/// surfaces `DELTA_ROW_TRACKING_ILLEGAL_PROPERTY_COMBINATION`).
pub(crate) fn retain_for_replace(
    existing_protocol: &Protocol,
    existing_configuration: &HashMap<String, String>,
    configuration: &mut HashMap<String, String>,
) {
    if !supports_row_tracking(existing_protocol) {
        return;
    }
    for key in [
        MATERIALIZED_ROW_ID_COLUMN_NAME_KEY,
        MATERIALIZED_ROW_COMMIT_VERSION_COLUMN_NAME_KEY,
    ] {
        if !configuration
            .keys()
            .any(|existing_key| existing_key.eq_ignore_ascii_case(key))
            && let Some(name) = existing_configuration.get(key)
        {
            configuration.insert(key.to_string(), name.clone());
        }
    }
    if !configuration
        .keys()
        .any(|key| key.eq_ignore_ascii_case(ENABLE_ROW_TRACKING_KEY))
        && let Some(value) = existing_configuration.get(ENABLE_ROW_TRACKING_KEY)
    {
        configuration.insert(ENABLE_ROW_TRACKING_KEY.to_string(), value.clone());
    }
}

fn num_records(add: &Add) -> DeltaResult<i64> {
    add.num_records()
        .ok()
        .flatten()
        .filter(|count| *count >= 0)
        .ok_or_else(|| {
            DeltaError::generic(format!(
                "Cannot assign row IDs to Add action `{}` without stats.numRecords",
                add.path
            ))
        })
}

pub(super) fn validate_no_manual_row_tracking_domain(actions: &[CommitAction]) -> DeltaResult<()> {
    if actions.iter().any(|action| {
        matches!(
            action,
            CommitAction::DomainMetadata(domain) if domain.domain == ROW_TRACKING_DOMAIN_NAME
        )
    }) {
        return Err(DeltaError::generic(format!(
            "Manually setting the {ROW_TRACKING_DOMAIN_NAME} domain metadata is not allowed"
        )));
    }
    Ok(())
}

pub(crate) fn untracked_files(snapshot: &DeltaSnapshot) -> impl Iterator<Item = &Add> {
    snapshot
        .adds()
        .iter()
        .filter(|add| add.base_row_id.is_none() || add.default_row_commit_version.is_none())
}

/// Select backfill candidates from this attempt's snapshot. Other operations
/// that enable tracking must already replace or remove those files.
fn prepare_untracked_files(
    snapshot: &DeltaSnapshot,
    actions: &mut Vec<CommitAction>,
    operation: &DeltaOperation,
) -> DeltaResult<()> {
    if !snapshot.load_config().require_files || !snapshot.has_loaded_files() {
        return Err(DeltaError::Unsupported(
            "Enabling Delta row tracking on an existing table requires loaded active files"
                .to_string(),
        ));
    }
    if let DeltaOperation::RowTrackingBackfill { max_files, .. }
    | DeltaOperation::EnableRowTracking { max_files, .. } = operation
    {
        let mut files = untracked_files(snapshot);
        actions.extend(files.by_ref().take(*max_files).cloned().map(|mut add| {
            add.data_change = false;
            CommitAction::Add(add)
        }));
        // An append may have pushed a single-commit ALTER above the limit.
        // Retry as a batched ALTER instead of exposing a partially tracked table.
        if matches!(operation, DeltaOperation::EnableRowTracking { .. }) && files.next().is_some() {
            return Err(TransactionError::CommitConflict(
                crate::spec::CommitConflictError::ConcurrentAppend,
            )
            .into());
        }
        return Ok(());
    }

    let replaced_keys: HashSet<LogicalFileKey> = actions
        .iter()
        .filter_map(|action| match action {
            CommitAction::Remove(remove) => Some(logical_file_key(
                &remove.path,
                remove.deletion_vector.as_ref(),
            )),
            CommitAction::Add(add)
                if add.base_row_id.is_some() && add.default_row_commit_version.is_some() =>
            {
                Some(logical_file_key(&add.path, add.deletion_vector.as_ref()))
            }
            _ => None,
        })
        .collect();
    if untracked_files(snapshot).any(|add| {
        !replaced_keys.contains(&logical_file_key(&add.path, add.deletion_vector.as_ref()))
    }) {
        return Err(DeltaError::Unsupported(
            "Cannot enable Delta row tracking while active files without row tracking remain"
                .to_string(),
        ));
    }
    Ok(())
}

/// Assigns fresh row IDs and row commit versions to the files that the commit adds to a
/// table that supports row tracking, and records the new row ID high-water mark.
///
/// This runs for each commit attempt on the latest snapshot of the table, so that a commit
/// that is retried after another writer won gets row IDs above the ones of the winner.
/// Files that already carry row tracking information, such as a file that is committed
/// again with a new deletion vector, keep it.
pub(super) fn assign_row_tracking(
    actions: &mut Vec<CommitAction>,
    read_snapshot: Option<&Arc<DeltaSnapshot>>,
    protocol: &Protocol,
    metadata: &Metadata,
    version: i64,
    operation: &DeltaOperation,
) -> DeltaResult<()> {
    if !supports_row_tracking(protocol) {
        return Ok(());
    }
    validate_no_manual_row_tracking_domain(actions)?;
    if row_tracking_suspended(metadata.configuration()) {
        for action in actions.iter_mut() {
            if let CommitAction::Add(add) = action {
                add.base_row_id = None;
                add.default_row_commit_version = None;
            }
        }
        return Ok(());
    }
    let enabled = row_tracking_enabled(metadata.configuration());
    // Adding just the writer feature via ALTER tracks future writes. Existing
    // files can wait until delta.enableRowTracking is set.
    let feature_only = !enabled && matches!(operation, DeltaOperation::SetTableProperties { .. });
    if let Some(snapshot) = read_snapshot
        && (matches!(operation, DeltaOperation::RowTrackingBackfill { .. })
            || (!feature_only && !supports_row_tracking(snapshot.protocol()))
            || (enabled && !row_tracking_enabled(snapshot.metadata().configuration())))
    {
        prepare_untracked_files(snapshot, actions, operation)?;
    }

    // A table that did not support row tracking before this commit has no row IDs yet.
    let committed_high_water_mark = read_snapshot
        .filter(|snapshot| supports_row_tracking(snapshot.protocol()))
        .map(|snapshot| snapshot.row_tracking_high_water_mark())
        .transpose()?
        .flatten()
        .unwrap_or(MISSING_ROW_ID_HIGH_WATER_MARK);
    RowTrackingDomain::try_new(committed_high_water_mark)?;

    // Dropping row tracking removes its domain. RESTORE may bring back files
    // with IDs already assigned, including ranges above the current watermark.
    let mut high_water_mark = match operation {
        DeltaOperation::Restore {
            row_id_high_water_mark: Some(restored),
            ..
        } => committed_high_water_mark.max(*restored),
        _ => committed_high_water_mark,
    };
    let mut adds_new_rows = false;
    for action in actions.iter_mut() {
        let CommitAction::Add(add) = action else {
            continue;
        };
        if add.base_row_id.is_none() {
            let count = num_records(add)?;
            let base_row_id = high_water_mark
                .checked_add(1)
                .ok_or_else(|| DeltaError::generic("Row ID high-water mark overflow"))?;
            let next_high_water_mark = high_water_mark
                .checked_add(count)
                .ok_or_else(|| DeltaError::generic("Row ID high-water mark overflow"))?;
            add.base_row_id = Some(base_row_id);
            high_water_mark = next_high_water_mark;
            adds_new_rows = true;
        }
        if add.default_row_commit_version.is_none() {
            add.default_row_commit_version = Some(version);
        }
    }

    if high_water_mark > committed_high_water_mark {
        let domain = RowTrackingDomain::try_new(high_water_mark)?.to_domain_metadata()?;
        actions.push(CommitAction::DomainMetadata(domain));
    }

    if enabled {
        // DML materializes the existing IDs of surviving rows, even when
        // the containing file receives a fresh range of default IDs.
        let copies_rows = adds_new_rows
            && actions
                .iter()
                .any(|action| matches!(action, CommitAction::Remove(_)))
            && !(operation.is_table_replace()
                || operation.is_unconditional_overwrite()
                || matches!(
                    operation,
                    DeltaOperation::DynamicPartitionOverwrite { .. }
                        | DeltaOperation::Reorg { .. }
                        | DeltaOperation::Optimize { .. }
                        | DeltaOperation::Update { .. }
                        | DeltaOperation::Delete { .. }
                        | DeltaOperation::Merge { .. }
                        | DeltaOperation::Write {
                            overwrite_scope: Some(
                                crate::spec::WriteOverwriteScope::Partial
                                    | crate::spec::WriteOverwriteScope::ReplaceUsing { .. }
                                    | crate::spec::WriteOverwriteScope::ReplaceOn { .. }
                            ),
                            ..
                        }
                ));
        if let Some(info) = actions.iter_mut().find_map(|action| match action {
            CommitAction::CommitInfo(info) => Some(info),
            _ => None,
        }) {
            let tags = info.tags.get_or_insert_with(HashMap::new);
            tags.insert(
                ROW_TRACKING_PRESERVED_TAG.to_string(),
                (!copies_rows).to_string(),
            );
            if matches!(operation, DeltaOperation::EnableRowTracking { properties, .. }
                if properties.len() == 1 && row_tracking_enabled(properties))
                && read_snapshot.is_some_and(|s| is_enablement_only(s.metadata(), metadata))
            {
                // Delta Spark uses this tag to rebase concurrent writers.
                tags.insert("rowTrackingEnablementOnly".to_string(), "true".to_string());
            }
        }
    }
    Ok(())
}

/// Validates the row tracking state of the table that a commit or planned write results in.
pub(crate) fn validate_row_tracking(
    read_snapshot: Option<&Arc<DeltaSnapshot>>,
    protocol: &Protocol,
    metadata: &Metadata,
    schema: &StructType,
    operation: &DeltaOperation,
) -> DeltaResult<()> {
    let configuration = metadata.configuration();
    let supported = supports_row_tracking(protocol);
    let enabled = row_tracking_enabled(configuration);
    let suspended = row_tracking_suspended(configuration);
    if enabled && suspended {
        return Err(DeltaError::generic(format!(
            "[DELTA_ROW_TRACKING_ILLEGAL_PROPERTY_COMBINATION] Table properties \
             {ENABLE_ROW_TRACKING_KEY} and {ROW_TRACKING_SUSPENDED_KEY} cannot both be true"
        )));
    }
    if supported {
        // Readers take the values of the materialized row tracking columns as row IDs and
        // row commit versions, so the columns must be non-empty, distinct, and not table columns.
        for key in [
            MATERIALIZED_ROW_ID_COLUMN_NAME_KEY,
            MATERIALIZED_ROW_COMMIT_VERSION_COLUMN_NAME_KEY,
        ] {
            if let Some(name) = configuration.get(key) {
                if name.trim().is_empty() {
                    return Err(DeltaError::generic(format!(
                        "The materialized row tracking column name in {key} must not be empty"
                    )));
                }
                if schema.fields().any(|field| {
                    spark_case_insensitive_name_eq(field.name(), name)
                        || spark_case_insensitive_name_eq(
                            field.physical_name(ColumnMappingMode::Name),
                            name,
                        )
                }) {
                    return Err(DeltaError::generic(format!(
                        "The materialized row tracking column name `{name}` in {key} conflicts with a table column"
                    )));
                }
            }
        }
        if let (Some(row_id_name), Some(commit_version_name)) = (
            configuration.get(MATERIALIZED_ROW_ID_COLUMN_NAME_KEY),
            configuration.get(MATERIALIZED_ROW_COMMIT_VERSION_COLUMN_NAME_KEY),
        ) && spark_case_insensitive_name_eq(row_id_name, commit_version_name)
        {
            return Err(DeltaError::generic(format!(
                "Table properties {MATERIALIZED_ROW_ID_COLUMN_NAME_KEY} and \
                 {MATERIALIZED_ROW_COMMIT_VERSION_COLUMN_NAME_KEY} must not have the same column name `{row_id_name}`"
            )));
        }
    }
    if let Some(snapshot) = read_snapshot
        && supports_row_tracking(snapshot.protocol())
        && !matches!(
            operation,
            DeltaOperation::DropFeature {
                feature: TableFeature::RowTracking,
                ..
            }
        )
    {
        for key in [
            MATERIALIZED_ROW_ID_COLUMN_NAME_KEY,
            MATERIALIZED_ROW_COMMIT_VERSION_COLUMN_NAME_KEY,
        ] {
            if let Some(existing_name) = snapshot.metadata().configuration().get(key)
                && configuration.get(key) != Some(existing_name)
            {
                return Err(DeltaError::generic(format!(
                    "Cannot modify table property '{key}'"
                )));
            }
        }
    }
    if enabled && !supported {
        return Err(TransactionError::TableFeaturesRequired(TableFeature::RowTracking).into());
    }
    if supported && !protocol.supports_domain_metadata() {
        return Err(TransactionError::TableFeaturesRequired(TableFeature::DomainMetadata).into());
    }
    // Only ALTER can backfill in place. Replacement and RESTORE operations
    // account for surviving files explicitly at commit time.
    if let Some(snapshot) = read_snapshot
        && supported
        && (!supports_row_tracking(snapshot.protocol())
            || (enabled && !row_tracking_enabled(snapshot.metadata().configuration())))
        && !operation.is_table_replace()
        && !operation.is_unconditional_overwrite()
        && !matches!(
            operation,
            DeltaOperation::SetTableProperties { .. }
                | DeltaOperation::EnableRowTracking { .. }
                | DeltaOperation::RowTrackingBackfill { .. }
                | DeltaOperation::Clone { .. }
                | DeltaOperation::Restore { .. }
        )
    {
        return Err(DeltaError::Unsupported(
            "Use ALTER TABLE SET TBLPROPERTIES to enable Delta row tracking".to_string(),
        ));
    }
    if enabled {
        for key in [
            MATERIALIZED_ROW_ID_COLUMN_NAME_KEY,
            MATERIALIZED_ROW_COMMIT_VERSION_COLUMN_NAME_KEY,
        ] {
            if !configuration.contains_key(key) {
                return Err(DeltaError::generic(format!(
                    "Table property {key} is required when {ENABLE_ROW_TRACKING_KEY} is true"
                )));
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use super::*;
    use crate::spec::{CommitInfo, DataType, DomainMetadata, SaveMode, StructField};

    fn row_tracking_protocol() -> Protocol {
        Protocol::new(
            1,
            7,
            None,
            Some(vec![
                TableFeature::RowTracking,
                TableFeature::DomainMetadata,
            ]),
        )
    }

    fn test_schema() -> DeltaResult<StructType> {
        StructType::try_new([StructField::nullable("id", DataType::LONG)])
    }

    fn test_metadata(configuration: &[(&str, &str)]) -> DeltaResult<Metadata> {
        let config = configuration
            .iter()
            .map(|(k, v)| ((*k).to_string(), (*v).to_string()))
            .collect::<HashMap<_, _>>();
        Metadata::try_new(None, None, test_schema()?, vec![], 0, config)
    }

    fn add_file(path: &str, num_records: i64) -> Add {
        Add {
            path: path.to_string(),
            size: 100,
            modification_time: 0,
            data_change: true,
            stats: Some(format!(r#"{{"numRecords":{num_records}}}"#)),
            ..Default::default()
        }
    }

    fn preserved_tag(actions: &[CommitAction]) -> Option<String> {
        actions.iter().find_map(|action| match action {
            CommitAction::CommitInfo(info) => info
                .tags
                .as_ref()
                .and_then(|tags| tags.get(ROW_TRACKING_PRESERVED_TAG))
                .cloned(),
            _ => None,
        })
    }

    #[test]
    fn manual_row_tracking_domain_metadata_is_rejected() -> DeltaResult<()> {
        let protocol = row_tracking_protocol();
        for config in [
            vec![
                (ENABLE_ROW_TRACKING_KEY, "true"),
                (MATERIALIZED_ROW_ID_COLUMN_NAME_KEY, "_rid"),
                (MATERIALIZED_ROW_COMMIT_VERSION_COLUMN_NAME_KEY, "_rcv"),
            ],
            vec![(ROW_TRACKING_SUSPENDED_KEY, "true")],
        ] {
            let metadata = test_metadata(&config)?;
            let mut actions = vec![
                CommitAction::Protocol(protocol.clone()),
                CommitAction::Metadata(metadata.clone()),
                CommitAction::DomainMetadata(DomainMetadata {
                    domain: ROW_TRACKING_DOMAIN_NAME.to_string(),
                    configuration: r#"{"rowIdHighWaterMark":99}"#.to_string(),
                    removed: false,
                }),
            ];
            let err = assign_row_tracking(
                &mut actions,
                None,
                &protocol,
                &metadata,
                1,
                &DeltaOperation::Write {
                    mode: SaveMode::Append,
                    partition_by: None,
                    predicate: None,
                    overwrite_scope: None,
                },
            )
            .err()
            .ok_or_else(|| DeltaError::generic("expected manual domain metadata error"))?;
            assert!(err.to_string().contains("Manually setting"), "{err}");
        }
        Ok(())
    }

    #[test]
    fn commit_info_not_at_index_zero_still_receives_preserved_tag() -> DeltaResult<()> {
        let protocol = row_tracking_protocol();
        let metadata = test_metadata(&[
            (ENABLE_ROW_TRACKING_KEY, "true"),
            (MATERIALIZED_ROW_ID_COLUMN_NAME_KEY, "_rid"),
            (MATERIALIZED_ROW_COMMIT_VERSION_COLUMN_NAME_KEY, "_rcv"),
        ])?;
        // Place CommitInfo after Protocol, Metadata, Remove, and Add (not at index 0).
        let mut actions = vec![
            CommitAction::Protocol(protocol.clone()),
            CommitAction::Metadata(metadata.clone()),
            CommitAction::Remove(add_file("old.parquet", 4).into_remove(0)),
            CommitAction::Add(add_file("new.parquet", 6)),
            CommitAction::CommitInfo(CommitInfo::default()),
        ];
        assign_row_tracking(
            &mut actions,
            None,
            &protocol,
            &metadata,
            2,
            &DeltaOperation::Update { predicate: None },
        )?;
        assert_eq!(preserved_tag(&actions).as_deref(), Some("true"));
        Ok(())
    }

    #[test]
    fn optimize_marks_row_tracking_as_preserved() -> DeltaResult<()> {
        let protocol = row_tracking_protocol();
        let metadata = test_metadata(&[
            (ENABLE_ROW_TRACKING_KEY, "true"),
            (MATERIALIZED_ROW_ID_COLUMN_NAME_KEY, "_rid"),
            (MATERIALIZED_ROW_COMMIT_VERSION_COLUMN_NAME_KEY, "_rcv"),
        ])?;
        let mut actions = vec![
            CommitAction::CommitInfo(CommitInfo::default()),
            CommitAction::Remove(add_file("old1.parquet", 3).into_remove(0)),
            CommitAction::Remove(add_file("old2.parquet", 2).into_remove(0)),
            CommitAction::Add(add_file("compacted.parquet", 5)),
        ];
        assign_row_tracking(
            &mut actions,
            None,
            &protocol,
            &metadata,
            3,
            &DeltaOperation::Optimize {
                predicate: None,
                z_order_by: vec!["id".to_string()],
                cluster_by: vec![],
            },
        )?;
        assert_eq!(preserved_tag(&actions).as_deref(), Some("true"));
        Ok(())
    }

    #[tokio::test]
    async fn suspended_row_tracking_skips_backfill() -> DeltaResult<()> {
        use object_store::memory::InMemory;
        use url::Url;

        use crate::delta_log::{StorageConfig, default_logstore};
        use crate::snapshot::DeltaSnapshotConfig;
        use crate::transaction::CommitBuilder;

        let store = Arc::new(InMemory::new());
        let url =
            Url::parse("memory:///rt_suspended_validate/").map_err(DeltaError::generic_err)?;
        let log_store = default_logstore(store.clone(), store, &url, &StorageConfig);
        let plain_protocol = Protocol::new(1, 2, None, None);
        let plain_metadata = test_metadata(&[])?;

        CommitBuilder::default()
            .with_actions(vec![
                CommitAction::Protocol(plain_protocol.clone()),
                CommitAction::Metadata(plain_metadata.clone()),
                CommitAction::Add(add_file("shared.parquet", 3)),
            ])
            .build(
                None,
                log_store.clone(),
                DeltaOperation::Create {
                    mode: SaveMode::ErrorIfExists,
                    location: url.to_string(),
                    protocol: Box::new(plain_protocol),
                    metadata: Box::new(plain_metadata),
                },
            )
            .await?;

        let snapshot = Arc::new(
            DeltaSnapshot::try_new(
                log_store.as_ref(),
                DeltaSnapshotConfig::default(),
                None,
                None,
            )
            .await?,
        );
        let rt_protocol = row_tracking_protocol();
        let suspended_metadata = test_metadata(&[
            (ENABLE_ROW_TRACKING_KEY, "false"),
            (ROW_TRACKING_SUSPENDED_KEY, "true"),
            (MATERIALIZED_ROW_ID_COLUMN_NAME_KEY, "_rid"),
            (MATERIALIZED_ROW_COMMIT_VERSION_COLUMN_NAME_KEY, "_rcv"),
        ])?;
        let operation = DeltaOperation::EnableRowTracking {
            max_files: 1,
            properties: HashMap::new(),
        };
        let mut actions = vec![];
        assign_row_tracking(
            &mut actions,
            Some(&snapshot),
            &rt_protocol,
            &suspended_metadata,
            1,
            &operation,
        )?;
        assert!(actions.is_empty());

        let active_metadata = test_metadata(&[
            (ENABLE_ROW_TRACKING_KEY, "true"),
            (MATERIALIZED_ROW_ID_COLUMN_NAME_KEY, "_rid"),
            (MATERIALIZED_ROW_COMMIT_VERSION_COLUMN_NAME_KEY, "_rcv"),
        ])?;
        assign_row_tracking(
            &mut actions,
            Some(&snapshot),
            &rt_protocol,
            &active_metadata,
            1,
            &operation,
        )?;
        let mut expected = snapshot.adds()[0].clone();
        expected.data_change = false;
        expected.base_row_id = Some(0);
        expected.default_row_commit_version = Some(1);
        assert!(matches!(actions.first(), Some(CommitAction::Add(add)) if add == &expected));
        Ok(())
    }
}
