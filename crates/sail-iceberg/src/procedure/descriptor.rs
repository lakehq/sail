// SPDX-License-Identifier: Apache-2.0

use sail_common_datafusion::lakeprocedure::{
    LakeProcedure, LakeProcedureAccess, LakeProcedureDataType, LakeProcedureEffects,
    LakeProcedureField, LakeProcedureParameter, LakeProcedureTarget,
};

/// Procedures in the Iceberg catalog's `system` namespace.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum IcebergProcedureType {
    /// Moves the current table state back to an ancestor snapshot ID.
    RollbackToSnapshot,
    /// Uses snapshot-log history to restore the state that was current at a timestamp.
    RollbackToTimestamp,
    /// Sets the current snapshot from an arbitrary snapshot ID or reference without requiring it to
    /// be an ancestor.
    SetCurrentSnapshot,
    /// Applies an append or dynamic-overwrite snapshot as a new current snapshot while
    /// retaining the source snapshot.
    CherrypickSnapshot,
    /// Reorganizes data files, commonly compacting small files or sorting table data.
    RewriteDataFiles,
    /// Rewrites and clusters manifests to reduce metadata and scan-planning cost.
    RewriteManifests,
    /// Finds and optionally deletes files that are not referenced by table metadata.
    RemoveOrphanFiles,
    /// Expires snapshots and deletes files that are no longer required by any retained
    /// snapshot or reference.
    ExpireSnapshots,
    /// Replaces a source table with an Iceberg table that references its existing data files.
    Migrate,
    /// Creates a lightweight Iceberg table that initially shares another table's data files.
    Snapshot,
    /// Imports existing data files into an Iceberg table without moving them.
    AddFiles,
    /// Returns the parent lineage of a selected snapshot, defaulting to the current snapshot.
    AncestorsOf,
    /// Creates a catalog entry for an existing Iceberg metadata JSON file.
    RegisterTable,
    /// Creates a catalog view entry for an existing Iceberg view metadata JSON file.
    RegisterView,
    /// Unregisters an Iceberg table from the catalog without deleting underlying files.
    UnregisterTable,
    /// Publishes the uniquely identified staged WAP snapshot into the current table state.
    PublishChanges,
    /// Creates a view exposing row changes between selected snapshots or timestamps.
    CreateChangelogView,
    /// Compacts positional-delete files and removes dangling positional-delete records.
    RewritePositionDeleteFiles,
    /// Advances one branch head to the descendant snapshot referenced by another branch.
    FastForward,
    /// Computes table-level NDV statistics and writes a registered statistics file.
    ComputeTableStats,
    /// Computes and registers partition statistics, incrementally when prior statistics exist.
    ComputePartitionStats,
    /// Stages metadata with rewritten path prefixes and a copy manifest; it does not copy the
    /// table's files.
    RewriteTablePath,
}

impl IcebergProcedureType {
    /// All Iceberg procedure types.
    pub(super) const ALL: &'static [Self] = &[
        Self::RollbackToSnapshot,
        Self::RollbackToTimestamp,
        Self::SetCurrentSnapshot,
        Self::CherrypickSnapshot,
        Self::RewriteDataFiles,
        Self::RewriteManifests,
        Self::RemoveOrphanFiles,
        Self::ExpireSnapshots,
        Self::Migrate,
        Self::Snapshot,
        Self::AddFiles,
        Self::AncestorsOf,
        Self::RegisterTable,
        Self::RegisterView,
        Self::UnregisterTable,
        Self::PublishChanges,
        Self::CreateChangelogView,
        Self::RewritePositionDeleteFiles,
        Self::FastForward,
        Self::ComputeTableStats,
        Self::ComputePartitionStats,
        Self::RewriteTablePath,
    ];

    pub(super) fn parse(name: &str) -> Option<Self> {
        Self::ALL
            .iter()
            .copied()
            .find(|procedure_type| procedure_type.name().eq_ignore_ascii_case(name))
    }

    pub(super) const fn name(self) -> &'static str {
        match self {
            Self::RollbackToSnapshot => "rollback_to_snapshot",
            Self::RollbackToTimestamp => "rollback_to_timestamp",
            Self::SetCurrentSnapshot => "set_current_snapshot",
            Self::CherrypickSnapshot => "cherrypick_snapshot",
            Self::RewriteDataFiles => "rewrite_data_files",
            Self::RewriteManifests => "rewrite_manifests",
            Self::RemoveOrphanFiles => "remove_orphan_files",
            Self::ExpireSnapshots => "expire_snapshots",
            Self::Migrate => "migrate",
            Self::Snapshot => "snapshot",
            Self::AddFiles => "add_files",
            Self::AncestorsOf => "ancestors_of",
            Self::RegisterTable => "register_table",
            Self::RegisterView => "register_view",
            Self::UnregisterTable => "unregister_table",
            Self::PublishChanges => "publish_changes",
            Self::CreateChangelogView => "create_changelog_view",
            Self::RewritePositionDeleteFiles => "rewrite_position_delete_files",
            Self::FastForward => "fast_forward",
            Self::ComputeTableStats => "compute_table_stats",
            Self::ComputePartitionStats => "compute_partition_stats",
            Self::RewriteTablePath => "rewrite_table_path",
        }
    }

    pub(super) fn descriptor(self) -> Option<LakeProcedure> {
        let string = LakeProcedureDataType::Utf8;
        let long = LakeProcedureDataType::Int64;
        let timestamp = LakeProcedureDataType::TimestampMicros;
        let string_map = LakeProcedureDataType::StringMap;
        let (parameters, output, access) = match self {
            Self::ComputeTableStats => (
                vec![
                    LakeProcedureParameter::required("table", string),
                    LakeProcedureParameter::optional("snapshot_id", long),
                    LakeProcedureParameter::optional("columns", LakeProcedureDataType::StringArray),
                ],
                vec![LakeProcedureField::new("statistics_file", string, true)],
                LakeProcedureAccess::MetadataCommit,
            ),
            Self::ComputePartitionStats => (
                vec![
                    LakeProcedureParameter::required("table", string),
                    LakeProcedureParameter::optional("snapshot_id", long),
                ],
                vec![LakeProcedureField::new(
                    "partition_statistics_file",
                    string,
                    true,
                )],
                LakeProcedureAccess::MetadataCommit,
            ),
            Self::Migrate | Self::Snapshot => {
                let migrate = self == Self::Migrate;
                let mut params = if migrate {
                    vec![LakeProcedureParameter::required("table", string)]
                } else {
                    vec![
                        LakeProcedureParameter::required("source_table", string),
                        LakeProcedureParameter::required("table", string),
                        LakeProcedureParameter::optional("location", string),
                    ]
                };
                params.push(LakeProcedureParameter::optional("properties", string_map));
                if migrate {
                    params.push(LakeProcedureParameter::optional(
                        "drop_backup",
                        LakeProcedureDataType::Boolean,
                    ));
                    params.push(LakeProcedureParameter::optional(
                        "backup_table_name",
                        string,
                    ));
                }
                params.push(LakeProcedureParameter::optional(
                    "parallelism",
                    LakeProcedureDataType::Int32,
                ));
                params.push(LakeProcedureParameter::optional(
                    "ignore_missing_files",
                    LakeProcedureDataType::Boolean,
                ));
                (
                    params,
                    vec![LakeProcedureField::new(
                        if migrate {
                            "migrated_files_count"
                        } else {
                            "imported_files_count"
                        },
                        long,
                        false,
                    )],
                    LakeProcedureAccess::MetadataCommit,
                )
            }
            Self::RegisterTable => (
                vec![
                    LakeProcedureParameter::required("table", string),
                    LakeProcedureParameter::required("metadata_file", string),
                ],
                [
                    "current_snapshot_id",
                    "total_records_count",
                    "total_data_files_count",
                ]
                .into_iter()
                .map(|name| LakeProcedureField::new(name, long, true))
                .collect(),
                LakeProcedureAccess::MetadataCommit,
            ),
            Self::RegisterView => (
                vec![
                    LakeProcedureParameter::required("view", string),
                    LakeProcedureParameter::required("metadata_file", string),
                ],
                vec![
                    LakeProcedureField::new("view_uuid", string, true),
                    LakeProcedureField::new("current_version_id", long, true),
                    LakeProcedureField::new("metadata_location", string, true),
                ],
                LakeProcedureAccess::MetadataCommit,
            ),
            Self::UnregisterTable => (
                vec![LakeProcedureParameter::required("table", string)],
                vec![
                    LakeProcedureField::new("metadata_location", string, false),
                    LakeProcedureField::new("current_snapshot_id", long, true),
                ],
                LakeProcedureAccess::MetadataCommit,
            ),
            Self::AddFiles => (
                vec![
                    LakeProcedureParameter::required("table", string),
                    LakeProcedureParameter::required("source_table", string),
                    LakeProcedureParameter::optional("partition_filter", string_map),
                    LakeProcedureParameter::optional(
                        "check_duplicate_files",
                        LakeProcedureDataType::Boolean,
                    ),
                    LakeProcedureParameter::optional("parallelism", LakeProcedureDataType::Int32),
                ],
                vec![
                    LakeProcedureField::new("added_files_count", long, false),
                    LakeProcedureField::new("changed_partition_count", long, true),
                ],
                LakeProcedureAccess::MetadataCommit,
            ),
            Self::AncestorsOf => (
                vec![
                    LakeProcedureParameter::required("table", string),
                    LakeProcedureParameter::optional("snapshot_id", long),
                ],
                vec![
                    LakeProcedureField::new("snapshot_id", long, true),
                    LakeProcedureField::new("timestamp", long, true),
                ],
                LakeProcedureAccess::MetadataRead,
            ),
            Self::RollbackToSnapshot => (
                vec![
                    LakeProcedureParameter::required("table", string),
                    LakeProcedureParameter::required("snapshot_id", long),
                ],
                snapshot_change_output(false),
                LakeProcedureAccess::MetadataCommit,
            ),
            Self::CherrypickSnapshot | Self::PublishChanges => {
                let selector = if self == Self::CherrypickSnapshot {
                    LakeProcedureParameter::required("snapshot_id", long)
                } else {
                    LakeProcedureParameter::required("wap_id", string)
                };
                (
                    vec![LakeProcedureParameter::required("table", string), selector],
                    vec![
                        LakeProcedureField::new("source_snapshot_id", long, false),
                        LakeProcedureField::new("current_snapshot_id", long, false),
                    ],
                    LakeProcedureAccess::MetadataCommit,
                )
            }
            Self::RollbackToTimestamp => (
                vec![
                    LakeProcedureParameter::required("table", string),
                    LakeProcedureParameter::required("timestamp", timestamp),
                ],
                snapshot_change_output(false),
                LakeProcedureAccess::MetadataCommit,
            ),
            Self::SetCurrentSnapshot => (
                vec![
                    LakeProcedureParameter::required("table", string),
                    LakeProcedureParameter::optional("snapshot_id", long),
                    LakeProcedureParameter::optional("ref", string),
                ],
                snapshot_change_output(true),
                LakeProcedureAccess::MetadataCommit,
            ),
            Self::RewriteDataFiles => (
                vec![
                    LakeProcedureParameter::required("table", string),
                    LakeProcedureParameter::optional("strategy", string),
                    LakeProcedureParameter::optional("sort_order", string),
                    LakeProcedureParameter::optional("options", string_map),
                    LakeProcedureParameter::optional("where", LakeProcedureDataType::SqlPredicate),
                    LakeProcedureParameter::optional("branch", string),
                ],
                vec![
                    LakeProcedureField::new(
                        "rewritten_data_files_count",
                        LakeProcedureDataType::Int32,
                        false,
                    ),
                    LakeProcedureField::new(
                        "added_data_files_count",
                        LakeProcedureDataType::Int32,
                        false,
                    ),
                    LakeProcedureField::new("rewritten_bytes_count", long, false),
                    LakeProcedureField::new(
                        "failed_data_files_count",
                        LakeProcedureDataType::Int32,
                        false,
                    ),
                    LakeProcedureField::new(
                        "removed_delete_files_count",
                        LakeProcedureDataType::Int32,
                        false,
                    ),
                ],
                LakeProcedureAccess::MetadataCommit,
            ),
            Self::RewritePositionDeleteFiles => (
                vec![
                    LakeProcedureParameter::required("table", string),
                    LakeProcedureParameter::optional("options", string_map),
                    LakeProcedureParameter::optional("where", LakeProcedureDataType::SqlPredicate),
                ],
                vec![
                    LakeProcedureField::new(
                        "rewritten_delete_files_count",
                        LakeProcedureDataType::Int32,
                        false,
                    ),
                    LakeProcedureField::new(
                        "added_delete_files_count",
                        LakeProcedureDataType::Int32,
                        false,
                    ),
                    LakeProcedureField::new("rewritten_bytes_count", long, false),
                    LakeProcedureField::new("added_bytes_count", long, false),
                ],
                LakeProcedureAccess::MetadataCommit,
            ),
            Self::RewriteManifests => (
                vec![
                    LakeProcedureParameter::required("table", string),
                    LakeProcedureParameter::optional("use_caching", LakeProcedureDataType::Boolean),
                    LakeProcedureParameter::optional("spec_id", LakeProcedureDataType::Int32),
                    LakeProcedureParameter::optional("sort_by", LakeProcedureDataType::StringArray),
                ],
                vec![
                    LakeProcedureField::new(
                        "rewritten_manifests_count",
                        LakeProcedureDataType::Int32,
                        false,
                    ),
                    LakeProcedureField::new(
                        "added_manifests_count",
                        LakeProcedureDataType::Int32,
                        false,
                    ),
                ],
                LakeProcedureAccess::MetadataCommit,
            ),
            Self::RemoveOrphanFiles => (
                vec![
                    LakeProcedureParameter::required("table", string),
                    LakeProcedureParameter::optional("older_than", timestamp),
                    LakeProcedureParameter::optional("location", string),
                    LakeProcedureParameter::optional("dry_run", LakeProcedureDataType::Boolean),
                    LakeProcedureParameter::optional(
                        "max_concurrent_deletes",
                        LakeProcedureDataType::Int32,
                    ),
                    LakeProcedureParameter::optional(
                        "file_list_view",
                        LakeProcedureDataType::RelationName,
                    ),
                    LakeProcedureParameter::optional("equal_schemes", string_map),
                    LakeProcedureParameter::optional("equal_authorities", string_map),
                    LakeProcedureParameter::optional("prefix_mismatch_mode", string),
                    LakeProcedureParameter::optional(
                        "prefix_listing",
                        LakeProcedureDataType::Boolean,
                    ),
                    LakeProcedureParameter::optional(
                        "stream_results",
                        LakeProcedureDataType::Boolean,
                    ),
                ],
                vec![LakeProcedureField::new(
                    "orphan_file_location",
                    string,
                    false,
                )],
                LakeProcedureAccess::MetadataCommit,
            ),
            Self::ExpireSnapshots => (
                vec![
                    LakeProcedureParameter::required("table", string),
                    LakeProcedureParameter::optional("older_than", timestamp),
                    LakeProcedureParameter::optional("retain_last", LakeProcedureDataType::Int32),
                    LakeProcedureParameter::optional(
                        "max_concurrent_deletes",
                        LakeProcedureDataType::Int32,
                    ),
                    LakeProcedureParameter::optional(
                        "stream_results",
                        LakeProcedureDataType::Boolean,
                    ),
                    LakeProcedureParameter::optional(
                        "snapshot_ids",
                        LakeProcedureDataType::Int64Array,
                    ),
                    LakeProcedureParameter::optional(
                        "clean_expired_metadata",
                        LakeProcedureDataType::Boolean,
                    ),
                ],
                [
                    "deleted_data_files_count",
                    "deleted_position_delete_files_count",
                    "deleted_equality_delete_files_count",
                    "deleted_manifest_files_count",
                    "deleted_manifest_lists_count",
                    "deleted_statistics_files_count",
                ]
                .into_iter()
                .map(|name| LakeProcedureField::new(name, long, true))
                .collect(),
                LakeProcedureAccess::MetadataCommit,
            ),
            Self::FastForward => (
                vec![
                    LakeProcedureParameter::required("table", string),
                    LakeProcedureParameter::required("branch", string),
                    LakeProcedureParameter::required("to", string),
                ],
                vec![
                    LakeProcedureField::new("branch_updated", string, false),
                    LakeProcedureField::new("previous_ref", long, true),
                    LakeProcedureField::new("updated_ref", long, false),
                ],
                LakeProcedureAccess::MetadataCommit,
            ),
            Self::CreateChangelogView => (
                vec![
                    LakeProcedureParameter::required("table", string),
                    LakeProcedureParameter::optional("changelog_view", string),
                    LakeProcedureParameter::optional("options", string_map),
                    LakeProcedureParameter::optional(
                        "compute_updates",
                        LakeProcedureDataType::Boolean,
                    ),
                    LakeProcedureParameter::optional(
                        "identifier_columns",
                        LakeProcedureDataType::StringArray,
                    ),
                    LakeProcedureParameter::optional("net_changes", LakeProcedureDataType::Boolean),
                    LakeProcedureParameter::optional(
                        "remove_carryovers",
                        LakeProcedureDataType::Boolean,
                    ),
                ],
                vec![LakeProcedureField::new("changelog_view", string, false)],
                LakeProcedureAccess::MetadataRead,
            ),
            Self::RewriteTablePath => (
                vec![
                    LakeProcedureParameter::required("table", string),
                    LakeProcedureParameter::required("source_prefix", string),
                    LakeProcedureParameter::required("target_prefix", string),
                    LakeProcedureParameter::optional("start_version", string),
                    LakeProcedureParameter::optional("end_version", string),
                    LakeProcedureParameter::optional("staging_location", string),
                    LakeProcedureParameter::optional(
                        "create_file_list",
                        LakeProcedureDataType::Boolean,
                    ),
                ],
                vec![
                    LakeProcedureField::new("latest_version", string, true),
                    LakeProcedureField::new("file_list_location", string, true),
                    LakeProcedureField::new(
                        "rewritten_manifest_file_paths_count",
                        LakeProcedureDataType::Int32,
                        true,
                    ),
                    LakeProcedureField::new(
                        "rewritten_delete_file_paths_count",
                        LakeProcedureDataType::Int32,
                        true,
                    ),
                ],
                LakeProcedureAccess::MetadataCommit,
            ),
        };
        let target = if matches!(
            self,
            Self::Migrate
                | Self::Snapshot
                | Self::RegisterTable
                | Self::RegisterView
                | Self::UnregisterTable
        ) {
            LakeProcedureTarget::Catalog
        } else {
            LakeProcedureTarget::table("table")
        };
        let effects = if matches!(self, Self::CreateChangelogView) {
            LakeProcedureEffects::session_only()
        } else {
            LakeProcedureEffects::from_access_and_target(access, &target)
        };
        Some(LakeProcedure {
            name: self.name().to_string(),
            parameters,
            output,
            access,
            target,
            effects,
        })
    }

    pub(super) fn unsupported_reason(self) -> String {
        format!(
            "Iceberg system procedure '{}' is recognized but not implemented",
            self.name()
        )
    }
}

fn snapshot_change_output(previous_nullable: bool) -> Vec<LakeProcedureField> {
    vec![
        LakeProcedureField::new(
            "previous_snapshot_id",
            LakeProcedureDataType::Int64,
            previous_nullable,
        ),
        LakeProcedureField::new("current_snapshot_id", LakeProcedureDataType::Int64, false),
    ]
}
