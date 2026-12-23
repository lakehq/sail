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

/// Verifies at commit time that enabling row tracking removes or replaces every active
/// untracked file from `read_snapshot` (requiring `require_files` to be loaded so the check
/// cannot silently pass against an unloaded file list).
pub(super) fn validate_untracked_files_replaced(
    read_snapshot: Option<&Arc<DeltaSnapshot>>,
    actions: &[CommitAction],
    protocol: &Protocol,
    metadata: &Metadata,
) -> DeltaResult<()> {
    let Some(snapshot) = read_snapshot else {
        return Ok(());
    };
    let supported = supports_row_tracking(protocol);
    let enabled = row_tracking_enabled(metadata.configuration());
    let suspended = row_tracking_suspended(metadata.configuration());
    let enabling_row_tracking = supported
        && !suspended
        && (!supports_row_tracking(snapshot.protocol())
            || (enabled && !row_tracking_enabled(snapshot.metadata().configuration())));
    if !enabling_row_tracking {
        return Ok(());
    }
    if !snapshot.load_config().require_files {
        return Err(DeltaError::Unsupported(
            "Enabling Delta row tracking on an existing table requires loaded active files"
                .to_string(),
        ));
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
    let has_remaining_untracked_file = snapshot.adds().iter().any(|add| {
        (add.base_row_id.is_none() || add.default_row_commit_version.is_none())
            && !replaced_keys.contains(&logical_file_key(&add.path, add.deletion_vector.as_ref()))
    });
    if has_remaining_untracked_file {
        return Err(DeltaError::Unsupported(
            "Enabling Delta row tracking on an existing table is not supported when active files without row tracking remain"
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
            info.tags.get_or_insert_with(HashMap::new).insert(
                ROW_TRACKING_PRESERVED_TAG.to_string(),
                (!copies_rows).to_string(),
            );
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
    // The files of an existing table need row IDs before the table can track rows. A table
    // that is replaced, or overwritten as a whole, removes all of its files.
    let replaces_or_overwrites_table = operation.is_table_replace()
        || operation.is_unconditional_overwrite()
        || matches!(operation, DeltaOperation::Clone { .. });
    if let Some(snapshot) = read_snapshot
        && !replaces_or_overwrites_table
        // RESTORE can re-enable tracking. validate_untracked_files_replaced still
        // verifies every file that survives the restore has tracking metadata
        // unless row tracking is suspended.
        && !matches!(operation, DeltaOperation::Restore { .. })
        && supported
        && (!supports_row_tracking(snapshot.protocol())
            || (enabled && !row_tracking_enabled(snapshot.metadata().configuration())))
    {
        return Err(DeltaError::Unsupported(
            "Enabling Delta row tracking on an existing table is not supported".to_string(),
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
    async fn validate_untracked_files_replaced_allows_suspended_row_tracking() -> DeltaResult<()> {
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
        validate_untracked_files_replaced(Some(&snapshot), &[], &rt_protocol, &suspended_metadata)?;

        let active_metadata = test_metadata(&[
            (ENABLE_ROW_TRACKING_KEY, "true"),
            (MATERIALIZED_ROW_ID_COLUMN_NAME_KEY, "_rid"),
            (MATERIALIZED_ROW_COMMIT_VERSION_COLUMN_NAME_KEY, "_rcv"),
        ])?;
        let err =
            validate_untracked_files_replaced(Some(&snapshot), &[], &rt_protocol, &active_metadata)
                .err()
                .ok_or_else(|| DeltaError::generic("expected untracked files error"))?;
        assert!(
            err.to_string()
                .contains("active files without row tracking remain"),
            "{err}"
        );
        Ok(())
    }
}
