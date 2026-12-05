// SPDX-License-Identifier: Apache-2.0

//! Writer support for the Delta `rowTracking` table feature.
//!
//! See <https://github.com/delta-io/delta/blob/fddd2ed2da1c79a857ec24f0c3038706280f346d/PROTOCOL.md#writer-requirements-for-row-tracking>.

use std::collections::HashMap;
use std::sync::Arc;

use serde::Serialize;
use serde_json::Value;

use super::conflict_checker::WinningCommitSummary;
use super::{effective_protocol_and_metadata_for_commit, table_property_enabled};
use crate::spec::{
    Add, ColumnMappingMode, CommitAction, CommitConflictError, DeltaError, DeltaOperation,
    DeltaResult, DomainMetadata, Metadata, Protocol, StructType, TableFeature, TransactionError,
};
use crate::table::DeltaSnapshot;

pub(crate) const ROW_TRACKING_DOMAIN: &str = "delta.rowTracking";
pub(crate) const ENABLE_ROW_TRACKING: &str = "delta.enableRowTracking";
pub(crate) const ROW_TRACKING_SUSPENDED: &str = "delta.rowTrackingSuspended";
pub(crate) const MATERIALIZED_ROW_ID_COLUMN_NAME: &str =
    "delta.rowTracking.materializedRowIdColumnName";
pub(crate) const MATERIALIZED_ROW_COMMIT_VERSION_COLUMN_NAME: &str =
    "delta.rowTracking.materializedRowCommitVersionColumnName";
const PRESERVED_TAG: &str = "delta.rowTracking.preserved";

/// The configuration of the `delta.rowTracking` metadata domain.
#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct RowTrackingDomain {
    row_id_high_water_mark: i64,
}

/// Parses `rowIdHighWaterMark` from the configuration JSON of the `delta.rowTracking` metadata
/// domain, accepting both JSON numbers and integer strings.
pub(crate) fn parse_row_id_high_water_mark(configuration: &str) -> DeltaResult<i64> {
    let configuration: Value = serde_json::from_str(configuration)?;
    let value = configuration
        .as_object()
        .and_then(|object| object.get("rowIdHighWaterMark"))
        .ok_or_else(|| {
            DeltaError::generic("delta.rowTracking domain metadata is missing rowIdHighWaterMark")
        })?;
    match value {
        Value::Number(number) => number.as_i64().ok_or_else(|| {
            DeltaError::generic("delta.rowTracking rowIdHighWaterMark must be representable as i64")
        }),
        Value::String(string) => string.parse::<i64>().map_err(|_| {
            DeltaError::generic("delta.rowTracking rowIdHighWaterMark must be an integer string")
        }),
        _ => Err(DeltaError::generic(
            "delta.rowTracking rowIdHighWaterMark must be a JSON number or string",
        )),
    }
}

fn supports_row_tracking(protocol: &Protocol) -> bool {
    protocol.supports_writer_feature(&TableFeature::RowTracking)
}

/// Whether the table configuration enables row tracking.
pub(crate) fn row_tracking_enabled(configuration: &HashMap<String, String>) -> bool {
    table_property_enabled(configuration, ENABLE_ROW_TRACKING)
}

fn is_row_tracking_enabled(protocol: &Protocol, metadata: &Metadata) -> bool {
    let configuration = metadata.configuration();
    supports_row_tracking(protocol)
        && row_tracking_enabled(configuration)
        && !table_property_enabled(configuration, ROW_TRACKING_SUSPENDED)
}

/// Adds the names of the materialized row tracking columns to the configuration of a new
/// table that enables row tracking. The names follow the ones that Delta Spark generates.
pub(crate) fn add_materialized_column_names(configuration: &mut HashMap<String, String>) {
    if !row_tracking_enabled(configuration) {
        return;
    }
    for (key, prefix) in [
        (MATERIALIZED_ROW_ID_COLUMN_NAME, "_row-id-col-"),
        (
            MATERIALIZED_ROW_COMMIT_VERSION_COLUMN_NAME,
            "_row-commit-version-col-",
        ),
    ] {
        configuration
            .entry(key.to_string())
            .or_insert_with(|| format!("{prefix}{}", uuid::Uuid::new_v4()));
    }
}

/// Carries the row tracking configuration of a table that is replaced to the configuration
/// of the new table, as Delta Spark does. If the replaced table supports row tracking, the
/// new table keeps the names of its materialized row tracking columns, and keeps row
/// tracking enabled unless the new configuration sets `delta.enableRowTracking`.
pub(crate) fn retain_for_replace(
    existing_protocol: &Protocol,
    existing_configuration: &HashMap<String, String>,
    configuration: &mut HashMap<String, String>,
) {
    if !supports_row_tracking(existing_protocol) {
        return;
    }
    for key in [
        MATERIALIZED_ROW_ID_COLUMN_NAME,
        MATERIALIZED_ROW_COMMIT_VERSION_COLUMN_NAME,
    ] {
        if let Some(name) = existing_configuration.get(key) {
            configuration.insert(key.to_string(), name.clone());
        }
    }
    if !configuration.contains_key(ENABLE_ROW_TRACKING)
        && let Some(value) = existing_configuration.get(ENABLE_ROW_TRACKING)
    {
        configuration.insert(ENABLE_ROW_TRACKING.to_string(), value.clone());
    }
}

fn is_generated_materialized_column_key(key: &str) -> bool {
    matches!(
        key,
        MATERIALIZED_ROW_ID_COLUMN_NAME | MATERIALIZED_ROW_COMMIT_VERSION_COLUMN_NAME
    )
}

/// Whether two table configurations are the same, except for the generated names of the
/// materialized row tracking columns.
pub(crate) fn same_configuration_for_create(
    left: &HashMap<String, String>,
    right: &HashMap<String, String>,
) -> bool {
    let mut left_count = 0usize;
    for (key, value) in left {
        if is_generated_materialized_column_key(key) {
            continue;
        }
        if right.get(key) != Some(value) {
            return false;
        }
        left_count += 1;
    }
    let right_count = right
        .keys()
        .filter(|key| !is_generated_materialized_column_key(key))
        .count();
    left_count == right_count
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
    if actions.iter().any(|action| {
        matches!(
            action,
            CommitAction::DomainMetadata(domain) if domain.domain == ROW_TRACKING_DOMAIN
        )
    }) {
        return Err(DeltaError::generic(
            "Manually setting the delta.rowTracking domain metadata is not allowed",
        ));
    }
    if table_property_enabled(metadata.configuration(), ROW_TRACKING_SUSPENDED) {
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
        .unwrap_or(-1);

    let mut high_water_mark = committed_high_water_mark;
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
        actions.push(CommitAction::DomainMetadata(DomainMetadata {
            domain: ROW_TRACKING_DOMAIN.to_string(),
            configuration: serde_json::to_string(&RowTrackingDomain {
                row_id_high_water_mark: high_water_mark,
            })?,
            removed: false,
        }));
    }

    if enabled {
        // Rows that an operation copies to a new file get fresh row IDs, since the
        // materialized row tracking columns are not written. An overwrite with a
        // predicate, such as `replaceWhere`, may copy the rows of the removed files that
        // do not match the predicate. Operations that drop all old rows without copying
        // (such as `REPLACE TABLE` and full/dynamic overwrites without predicates) preserve
        // row tracking.
        let copies_rows = adds_new_rows
            && actions
                .iter()
                .any(|action| matches!(action, CommitAction::Remove(_)))
            && !(operation.is_table_replace()
                || operation.is_unconditional_overwrite()
                || matches!(operation, DeltaOperation::DynamicPartitionOverwrite { .. }));
        if let Some(info) = actions.iter_mut().find_map(|action| match action {
            CommitAction::CommitInfo(info) => Some(info),
            _ => None,
        }) {
            let tags = info
                .info
                .entry("tags".to_string())
                .or_insert_with(|| Value::Object(Default::default()));
            if let Value::Object(tags) = tags {
                tags.insert(
                    PRESERVED_TAG.to_string(),
                    Value::String((!copies_rows).to_string()),
                );
            }
        }
    }
    Ok(())
}

/// Fails if a winning commit added files while this commit transitions row tracking from
/// inactive (unsupported, suspended, or disabled) to enabled. Such a commit assigns row IDs
/// to the files that it adds and removes the files of the table that it read, so a file that
/// the winning commit added could stay in the table without row IDs.
pub(super) fn check_files_added_concurrently(
    read_snapshot: &DeltaSnapshot,
    actions: &[CommitAction],
    winning_commit: &WinningCommitSummary,
) -> Result<(), CommitConflictError> {
    if is_row_tracking_enabled(read_snapshot.protocol(), read_snapshot.metadata()) {
        return Ok(());
    }
    let Some((protocol, metadata)) =
        effective_protocol_and_metadata_for_commit(actions, Some(read_snapshot))
    else {
        return Ok(());
    };
    if is_row_tracking_enabled(protocol, metadata) && !winning_commit.added_files().is_empty() {
        return Err(CommitConflictError::ConcurrentAppend);
    }
    Ok(())
}

/// Validates the row tracking state of the table that a commit results in.
pub(super) fn validate_row_tracking(
    read_snapshot: Option<&Arc<DeltaSnapshot>>,
    protocol: &Protocol,
    metadata: &Metadata,
    schema: &StructType,
    operation: &DeltaOperation,
) -> DeltaResult<()> {
    let configuration = metadata.configuration();
    let supported = supports_row_tracking(protocol);
    let enabled = row_tracking_enabled(configuration);
    let suspended = table_property_enabled(configuration, ROW_TRACKING_SUSPENDED);
    if enabled && suspended {
        return Err(DeltaError::generic(format!(
            "Table properties {ENABLE_ROW_TRACKING} and {ROW_TRACKING_SUSPENDED} cannot both be true"
        )));
    }
    if supported {
        // Readers take the values of the materialized row tracking columns as row IDs and
        // row commit versions, so the columns must be non-empty, distinct, and not table columns.
        for key in [
            MATERIALIZED_ROW_ID_COLUMN_NAME,
            MATERIALIZED_ROW_COMMIT_VERSION_COLUMN_NAME,
        ] {
            if let Some(name) = configuration.get(key) {
                if name.trim().is_empty() {
                    return Err(DeltaError::generic(format!(
                        "The materialized row tracking column name in {key} must not be empty"
                    )));
                }
                if schema.fields().any(|field| {
                    field.name() == name || field.physical_name(ColumnMappingMode::Name) == name
                }) {
                    return Err(DeltaError::generic(format!(
                        "The materialized row tracking column name `{name}` in {key} conflicts with a table column"
                    )));
                }
            }
        }
        if let (Some(row_id_name), Some(commit_version_name)) = (
            configuration.get(MATERIALIZED_ROW_ID_COLUMN_NAME),
            configuration.get(MATERIALIZED_ROW_COMMIT_VERSION_COLUMN_NAME),
        ) && row_id_name == commit_version_name
        {
            return Err(DeltaError::generic(format!(
                "Table properties {MATERIALIZED_ROW_ID_COLUMN_NAME} and \
                 {MATERIALIZED_ROW_COMMIT_VERSION_COLUMN_NAME} must not have the same column name `{row_id_name}`"
            )));
        }
    }
    if let Some(snapshot) = read_snapshot
        && supports_row_tracking(snapshot.protocol())
    {
        for key in [
            MATERIALIZED_ROW_ID_COLUMN_NAME,
            MATERIALIZED_ROW_COMMIT_VERSION_COLUMN_NAME,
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
    if supported && !protocol.supports_writer_feature(&TableFeature::DomainMetadata) {
        return Err(TransactionError::TableFeaturesRequired(TableFeature::DomainMetadata).into());
    }
    // The files of an existing table need row IDs before the table can track rows. A table
    // that is replaced, or overwritten as a whole, removes all of its files.
    let replaces_or_overwrites_table =
        operation.is_table_replace() || operation.is_unconditional_overwrite();
    if let Some(snapshot) = read_snapshot
        && !replaces_or_overwrites_table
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
            MATERIALIZED_ROW_ID_COLUMN_NAME,
            MATERIALIZED_ROW_COMMIT_VERSION_COLUMN_NAME,
        ] {
            if !configuration.contains_key(key) {
                return Err(DeltaError::generic(format!(
                    "Table property {key} is required when {ENABLE_ROW_TRACKING} is true"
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
    use crate::spec::{CommitInfo, DataType, SaveMode, StructField};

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

    fn create_op(mode: SaveMode, protocol: &Protocol, metadata: &Metadata) -> DeltaOperation {
        DeltaOperation::Create {
            mode,
            location: "memory:///".to_string(),
            protocol: Box::new(protocol.clone()),
            metadata: Box::new(metadata.clone()),
        }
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
                .info
                .get("tags")
                .and_then(|tags| tags.get(PRESERVED_TAG))
                .and_then(|value| value.as_str())
                .map(ToString::to_string),
            _ => None,
        })
    }

    #[test]
    fn validate_rejects_empty_and_whitespace_materialized_column_names() -> DeltaResult<()> {
        let protocol = row_tracking_protocol();
        let schema = test_schema()?;
        let cases = [
            vec![
                (ENABLE_ROW_TRACKING, "true"),
                (MATERIALIZED_ROW_ID_COLUMN_NAME, ""),
                (MATERIALIZED_ROW_COMMIT_VERSION_COLUMN_NAME, "_rcv"),
            ],
            vec![
                (ENABLE_ROW_TRACKING, "true"),
                (MATERIALIZED_ROW_ID_COLUMN_NAME, "   "),
                (MATERIALIZED_ROW_COMMIT_VERSION_COLUMN_NAME, "_rcv"),
            ],
            vec![
                (ENABLE_ROW_TRACKING, "true"),
                (MATERIALIZED_ROW_ID_COLUMN_NAME, "_rid"),
                (MATERIALIZED_ROW_COMMIT_VERSION_COLUMN_NAME, ""),
            ],
            vec![
                (ENABLE_ROW_TRACKING, "true"),
                (MATERIALIZED_ROW_ID_COLUMN_NAME, "_rid"),
                (MATERIALIZED_ROW_COMMIT_VERSION_COLUMN_NAME, "\t\n"),
            ],
            vec![(MATERIALIZED_ROW_ID_COLUMN_NAME, "")],
            vec![(MATERIALIZED_ROW_COMMIT_VERSION_COLUMN_NAME, "  ")],
        ];

        for configuration in cases {
            let metadata = test_metadata(&configuration)?;
            let op = create_op(SaveMode::ErrorIfExists, &protocol, &metadata);
            let err = validate_row_tracking(None, &protocol, &metadata, &schema, &op)
                .err()
                .ok_or_else(|| DeltaError::generic("expected empty materialized name error"))?;
            assert!(
                err.to_string().contains("must not be empty"),
                "{configuration:?}: {err}"
            );
        }
        Ok(())
    }

    #[test]
    fn validate_rejects_identical_materialized_column_names() -> DeltaResult<()> {
        let protocol = row_tracking_protocol();
        let schema = test_schema()?;
        for configuration in [
            vec![
                (ENABLE_ROW_TRACKING, "true"),
                (MATERIALIZED_ROW_ID_COLUMN_NAME, "_same"),
                (MATERIALIZED_ROW_COMMIT_VERSION_COLUMN_NAME, "_same"),
            ],
            vec![
                (MATERIALIZED_ROW_ID_COLUMN_NAME, "_same"),
                (MATERIALIZED_ROW_COMMIT_VERSION_COLUMN_NAME, "_same"),
            ],
        ] {
            let metadata = test_metadata(&configuration)?;
            let op = create_op(SaveMode::ErrorIfExists, &protocol, &metadata);
            let err = validate_row_tracking(None, &protocol, &metadata, &schema, &op)
                .err()
                .ok_or_else(|| DeltaError::generic("expected duplicate materialized name error"))?;
            assert!(
                err.to_string()
                    .contains("must not have the same column name"),
                "{configuration:?}: {err}"
            );
        }
        Ok(())
    }

    #[test]
    fn validate_requires_materialized_column_names_when_enabled() -> DeltaResult<()> {
        let protocol = row_tracking_protocol();
        let schema = test_schema()?;

        // Missing both, missing row ID, and missing commit version must all be rejected when enabled.
        for (configuration, expected_missing) in [
            (
                vec![(ENABLE_ROW_TRACKING, "true")],
                MATERIALIZED_ROW_ID_COLUMN_NAME,
            ),
            (
                vec![
                    (ENABLE_ROW_TRACKING, "true"),
                    (MATERIALIZED_ROW_COMMIT_VERSION_COLUMN_NAME, "_rcv"),
                ],
                MATERIALIZED_ROW_ID_COLUMN_NAME,
            ),
            (
                vec![
                    (ENABLE_ROW_TRACKING, "true"),
                    (MATERIALIZED_ROW_ID_COLUMN_NAME, "_rid"),
                ],
                MATERIALIZED_ROW_COMMIT_VERSION_COLUMN_NAME,
            ),
        ] {
            let metadata = test_metadata(&configuration)?;
            let op = create_op(SaveMode::ErrorIfExists, &protocol, &metadata);
            let err = validate_row_tracking(None, &protocol, &metadata, &schema, &op)
                .err()
                .ok_or_else(|| DeltaError::generic("expected missing materialized name error"))?;
            assert!(
                err.to_string().contains(expected_missing) && err.to_string().contains("required"),
                "{configuration:?}: {err}"
            );
        }

        // Valid when both distinct non-empty materialized column names are present.
        let valid_metadata = test_metadata(&[
            (ENABLE_ROW_TRACKING, "true"),
            (MATERIALIZED_ROW_ID_COLUMN_NAME, "_rid"),
            (MATERIALIZED_ROW_COMMIT_VERSION_COLUMN_NAME, "_rcv"),
        ])?;
        let op = create_op(SaveMode::ErrorIfExists, &protocol, &valid_metadata);
        validate_row_tracking(None, &protocol, &valid_metadata, &schema, &op)?;

        // Supported without enableRowTracking = true does not require materialized names.
        let supported_only = test_metadata(&[])?;
        let op = create_op(SaveMode::ErrorIfExists, &protocol, &supported_only);
        validate_row_tracking(None, &protocol, &supported_only, &schema, &op)?;
        Ok(())
    }

    #[test]
    fn suspended_row_tracking_strips_row_ids_and_commit_versions_from_adds() -> DeltaResult<()> {
        let protocol = row_tracking_protocol();
        let metadata = test_metadata(&[(ROW_TRACKING_SUSPENDED, "true")])?;
        let recommitted = Add {
            base_row_id: Some(10),
            default_row_commit_version: Some(2),
            ..add_file("recommitted.parquet", 5)
        };
        let fresh = add_file("fresh.parquet", 3);
        let mut actions = vec![
            CommitAction::Protocol(protocol.clone()),
            CommitAction::Metadata(metadata.clone()),
            CommitAction::Add(recommitted),
            CommitAction::Add(fresh),
        ];
        assign_row_tracking(
            &mut actions,
            None,
            &protocol,
            &metadata,
            4,
            &DeltaOperation::Delete { predicate: None },
        )?;

        let adds: Vec<_> = actions
            .iter()
            .filter_map(|action| match action {
                CommitAction::Add(add) => Some((
                    add.path.as_str(),
                    add.base_row_id,
                    add.default_row_commit_version,
                )),
                _ => None,
            })
            .collect();
        assert_eq!(
            adds,
            vec![
                ("recommitted.parquet", None, None),
                ("fresh.parquet", None, None),
            ]
        );
        assert!(
            !actions.iter().any(|action| matches!(
                action,
                CommitAction::DomainMetadata(d) if d.domain == ROW_TRACKING_DOMAIN
            )),
            "suspended row tracking must not emit delta.rowTracking domain metadata"
        );
        Ok(())
    }

    #[test]
    fn manual_row_tracking_domain_metadata_is_rejected() -> DeltaResult<()> {
        let protocol = row_tracking_protocol();
        for config in [
            vec![
                (ENABLE_ROW_TRACKING, "true"),
                (MATERIALIZED_ROW_ID_COLUMN_NAME, "_rid"),
                (MATERIALIZED_ROW_COMMIT_VERSION_COLUMN_NAME, "_rcv"),
            ],
            vec![(ROW_TRACKING_SUSPENDED, "true")],
        ] {
            let metadata = test_metadata(&config)?;
            let mut actions = vec![
                CommitAction::Protocol(protocol.clone()),
                CommitAction::Metadata(metadata.clone()),
                CommitAction::DomainMetadata(DomainMetadata {
                    domain: ROW_TRACKING_DOMAIN.to_string(),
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
                },
            )
            .err()
            .ok_or_else(|| DeltaError::generic("expected manual domain metadata error"))?;
            assert!(err.to_string().contains("Manually setting"), "{err}");
        }
        Ok(())
    }

    #[test]
    fn replace_table_as_select_emits_row_tracking_preserved_true() -> DeltaResult<()> {
        let protocol = row_tracking_protocol();
        let metadata = test_metadata(&[
            (ENABLE_ROW_TRACKING, "true"),
            (MATERIALIZED_ROW_ID_COLUMN_NAME, "_rid"),
            (MATERIALIZED_ROW_COMMIT_VERSION_COLUMN_NAME, "_rcv"),
        ])?;
        let mut actions = vec![
            CommitAction::CommitInfo(CommitInfo::default()),
            CommitAction::Protocol(protocol.clone()),
            CommitAction::Metadata(metadata.clone()),
            CommitAction::Remove(add_file("old.parquet", 4).into_remove(0)),
            CommitAction::Add(add_file("new.parquet", 6)),
        ];
        assign_row_tracking(
            &mut actions,
            None,
            &protocol,
            &metadata,
            1,
            &create_op(SaveMode::Overwrite, &protocol, &metadata),
        )?;
        assert_eq!(preserved_tag(&actions).as_deref(), Some("true"));
        Ok(())
    }

    #[test]
    fn commit_info_not_at_index_zero_still_receives_preserved_tag() -> DeltaResult<()> {
        let protocol = row_tracking_protocol();
        let metadata = test_metadata(&[
            (ENABLE_ROW_TRACKING, "true"),
            (MATERIALIZED_ROW_ID_COLUMN_NAME, "_rid"),
            (MATERIALIZED_ROW_COMMIT_VERSION_COLUMN_NAME, "_rcv"),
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
        assert_eq!(preserved_tag(&actions).as_deref(), Some("false"));
        Ok(())
    }

    #[test]
    fn validate_enforces_row_tracking_and_domain_metadata_features() -> DeltaResult<()> {
        let schema = test_schema()?;

        // Suspended alone does not require the RowTracking writer feature (matching Delta Spark).
        let plain_protocol = Protocol::new(1, 2, None, None);
        let suspended_metadata = test_metadata(&[(ROW_TRACKING_SUSPENDED, "true")])?;
        let op = create_op(
            SaveMode::ErrorIfExists,
            &plain_protocol,
            &suspended_metadata,
        );
        validate_row_tracking(None, &plain_protocol, &suspended_metadata, &schema, &op)?;

        // Enabled without RowTracking writer feature must be rejected.
        let enabled_metadata = test_metadata(&[
            (ENABLE_ROW_TRACKING, "true"),
            (MATERIALIZED_ROW_ID_COLUMN_NAME, "_rid"),
            (MATERIALIZED_ROW_COMMIT_VERSION_COLUMN_NAME, "_rcv"),
        ])?;
        let op = create_op(SaveMode::ErrorIfExists, &plain_protocol, &enabled_metadata);
        let err = validate_row_tracking(None, &plain_protocol, &enabled_metadata, &schema, &op)
            .err()
            .ok_or_else(|| DeltaError::generic("expected RowTracking feature requirement error"))?;
        assert!(
            matches!(
                err,
                DeltaError::Transaction(TransactionError::TableFeaturesRequired(
                    TableFeature::RowTracking
                ))
            ),
            "{err:?}"
        );

        // Enabling both enableRowTracking and rowTrackingSuspended must be rejected even without
        // the RowTracking writer feature.
        let both_metadata = test_metadata(&[
            (ENABLE_ROW_TRACKING, "true"),
            (ROW_TRACKING_SUSPENDED, "true"),
        ])?;
        let op = create_op(SaveMode::ErrorIfExists, &plain_protocol, &both_metadata);
        let err = validate_row_tracking(None, &plain_protocol, &both_metadata, &schema, &op)
            .err()
            .ok_or_else(|| DeltaError::generic("expected illegal property combination error"))?;
        assert!(err.to_string().contains("cannot both be true"), "{err:?}");

        // Supported-only, suspended, and enabled RowTracking without DomainMetadata must all fail.
        let missing_dm_protocol = Protocol::new(1, 7, None, Some(vec![TableFeature::RowTracking]));
        for config in [
            vec![],
            vec![(ROW_TRACKING_SUSPENDED, "true")],
            vec![
                (ENABLE_ROW_TRACKING, "true"),
                (MATERIALIZED_ROW_ID_COLUMN_NAME, "_rid"),
                (MATERIALIZED_ROW_COMMIT_VERSION_COLUMN_NAME, "_rcv"),
            ],
        ] {
            let metadata = test_metadata(&config)?;
            let op = create_op(SaveMode::ErrorIfExists, &missing_dm_protocol, &metadata);
            let err = validate_row_tracking(None, &missing_dm_protocol, &metadata, &schema, &op)
                .err()
                .ok_or_else(|| {
                    DeltaError::generic("expected DomainMetadata feature requirement error")
                })?;
            assert!(
                matches!(
                    err,
                    DeltaError::Transaction(TransactionError::TableFeaturesRequired(
                        TableFeature::DomainMetadata
                    ))
                ),
                "{config:?}: {err:?}"
            );
        }
        Ok(())
    }

    #[test]
    fn same_configuration_for_create_ignores_only_generated_materialized_names() {
        let left = HashMap::from([
            (ENABLE_ROW_TRACKING.to_string(), "true".to_string()),
            (
                MATERIALIZED_ROW_ID_COLUMN_NAME.to_string(),
                "_row-id-col-aaa".to_string(),
            ),
            (
                MATERIALIZED_ROW_COMMIT_VERSION_COLUMN_NAME.to_string(),
                "_row-commit-version-col-bbb".to_string(),
            ),
        ]);
        let right_same = HashMap::from([
            (ENABLE_ROW_TRACKING.to_string(), "true".to_string()),
            (
                MATERIALIZED_ROW_ID_COLUMN_NAME.to_string(),
                "_row-id-col-ccc".to_string(),
            ),
            (
                MATERIALIZED_ROW_COMMIT_VERSION_COLUMN_NAME.to_string(),
                "_row-commit-version-col-ddd".to_string(),
            ),
        ]);
        let right_extra = HashMap::from([
            (ENABLE_ROW_TRACKING.to_string(), "true".to_string()),
            ("delta.appendOnly".to_string(), "true".to_string()),
        ]);
        let right_different = HashMap::from([
            (ENABLE_ROW_TRACKING.to_string(), "false".to_string()),
            (
                MATERIALIZED_ROW_ID_COLUMN_NAME.to_string(),
                "_row-id-col-aaa".to_string(),
            ),
        ]);

        assert!(same_configuration_for_create(&left, &right_same));
        assert!(!same_configuration_for_create(&left, &right_extra));
        assert!(!same_configuration_for_create(&right_extra, &left));
        assert!(!same_configuration_for_create(&left, &right_different));
    }

    #[test]
    fn parse_row_id_high_water_mark_accepts_numbers_and_integer_strings() -> DeltaResult<()> {
        assert_eq!(
            parse_row_id_high_water_mark(r#"{"rowIdHighWaterMark":42}"#)?,
            42
        );
        assert_eq!(
            parse_row_id_high_water_mark(r#"{"rowIdHighWaterMark":"42"}"#)?,
            42
        );
        assert_eq!(
            parse_row_id_high_water_mark(r#"{"rowIdHighWaterMark":-1}"#)?,
            -1
        );
        for invalid in [
            r#"{}"#,
            r#"{"rowIdHighWaterMark":"not-an-int"}"#,
            r#"{"rowIdHighWaterMark":1.5}"#,
            r#"{"rowIdHighWaterMark":true}"#,
            r#"{"rowIdHighWaterMark":999999999999999999999999}"#,
            "{",
        ] {
            assert!(
                parse_row_id_high_water_mark(invalid).is_err(),
                "expected invalid HWM error for {invalid}"
            );
        }
        Ok(())
    }

    #[tokio::test]
    async fn validate_row_tracking_forbids_modifying_existing_materialized_columns()
    -> DeltaResult<()> {
        use bytes::Bytes;
        use object_store::ObjectStore;
        use object_store::memory::InMemory;
        use url::Url;
        use uuid::Uuid;

        use crate::delta_log::{CommitOrBytes, StorageConfig, default_logstore};
        use crate::spec::Action;

        let protocol = row_tracking_protocol();
        let initial_metadata = test_metadata(&[
            (ENABLE_ROW_TRACKING, "true"),
            (MATERIALIZED_ROW_ID_COLUMN_NAME, "_row-id-col-1"),
            (
                MATERIALIZED_ROW_COMMIT_VERSION_COLUMN_NAME,
                "_row-commit-version-col-1",
            ),
        ])?;
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let url = Url::parse("memory:///").map_err(DeltaError::generic_err)?;
        let log_store = default_logstore(store.clone(), store, &url, &StorageConfig);
        let commit_bytes = format!(
            "{}\n{}\n",
            serde_json::to_string(&Action::Protocol(protocol.clone()))?,
            serde_json::to_string(&Action::Metadata(initial_metadata))?
        );
        log_store
            .write_commit_entry(
                0,
                CommitOrBytes::LogBytes(Bytes::from(commit_bytes)),
                Uuid::new_v4(),
            )
            .await?;
        let snapshot = Arc::new(
            DeltaSnapshot::try_new(log_store.as_ref(), Default::default(), None, None).await?,
        );
        let schema = test_schema()?;
        let op = DeltaOperation::SetTableProperties {
            properties: HashMap::new(),
        };

        // Keeping both materialized names intact succeeds.
        let unchanged = test_metadata(&[
            (ENABLE_ROW_TRACKING, "false"),
            (MATERIALIZED_ROW_ID_COLUMN_NAME, "_row-id-col-1"),
            (
                MATERIALIZED_ROW_COMMIT_VERSION_COLUMN_NAME,
                "_row-commit-version-col-1",
            ),
        ])?;
        validate_row_tracking(Some(&snapshot), &protocol, &unchanged, &schema, &op)?;

        // Changing or removing either materialized column name is rejected at commit time.
        for bad_config in [
            vec![
                (ENABLE_ROW_TRACKING, "true"),
                (MATERIALIZED_ROW_ID_COLUMN_NAME, "_hijacked"),
                (
                    MATERIALIZED_ROW_COMMIT_VERSION_COLUMN_NAME,
                    "_row-commit-version-col-1",
                ),
            ],
            vec![
                (ENABLE_ROW_TRACKING, "true"),
                (MATERIALIZED_ROW_ID_COLUMN_NAME, "_row-id-col-1"),
                (MATERIALIZED_ROW_COMMIT_VERSION_COLUMN_NAME, "_hijacked"),
            ],
            vec![
                (ENABLE_ROW_TRACKING, "false"),
                (
                    MATERIALIZED_ROW_COMMIT_VERSION_COLUMN_NAME,
                    "_row-commit-version-col-1",
                ),
            ],
            vec![
                (ENABLE_ROW_TRACKING, "false"),
                (MATERIALIZED_ROW_ID_COLUMN_NAME, "_row-id-col-1"),
            ],
        ] {
            let bad_metadata = test_metadata(&bad_config)?;
            let err =
                validate_row_tracking(Some(&snapshot), &protocol, &bad_metadata, &schema, &op)
                    .err()
                    .ok_or_else(|| DeltaError::generic("expected immutability error"))?;
            assert!(
                err.to_string().contains("Cannot modify table property"),
                "{bad_config:?}: {err}"
            );
        }
        Ok(())
    }
}
