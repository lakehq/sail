// SPDX-License-Identifier: Apache-2.0
// SPDX-FileAttributionText: License: https://github.com/delta-io/delta-rs/blob/5575ad16bf641420404611d65f4ad7626e9acb16/LICENSE.txt
// SPDX-FileCopyrightText: Copyright (2020) QP Hou and a number of other contributors.
// SPDX-FileCopyrightText: Portions Copyright 2025-2026 LakeSail, Inc.
// SPDX-FileContributor: Modified by LakeSail, Inc. in 2026

use std::collections::HashMap;

use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::spec::actions::CommitInfo;
use crate::spec::{DeltaError as DeltaTableError, DeltaResult, Metadata, Protocol, TableFeature};

// SPDX-SnippetBegin
// SPDX-License-Identifier: Apache-2.0
// SPDX-SnippetComment: Credit: https://github.com/delta-io/delta-rs/blob/5575ad16bf641420404611d65f4ad7626e9acb16/crates/core/src/protocol/mod.rs#L211-L518
#[derive(Serialize, Deserialize, Debug, Clone)]
#[serde(rename_all = "camelCase")]
pub struct MergePredicate {
    /// The type of merge operation performed
    pub action_type: String,
    /// The predicate used for the merge operation
    #[serde(skip_serializing_if = "Option::is_none")]
    pub predicate: Option<String>,
}

/// The SaveMode used when performing a DeltaOperation.
#[derive(Serialize, Deserialize, Debug, Copy, Clone, PartialEq, Eq)]
pub enum SaveMode {
    Append,
    Overwrite,
    ErrorIfExists,
    Ignore,
}

/// Explicit overwrite scope for [`DeltaOperation::Write`] when `mode == SaveMode::Overwrite`.
///
/// Decouples overwrite semantics (row-tracking preservation, enablement safety, clustering
/// resets) from whether a human-readable SQL `predicate` string happened to be captured.
#[derive(Serialize, Deserialize, Debug, Clone, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub enum WriteOverwriteScope {
    /// Unconditionally replaces the entire table (`INSERT OVERWRITE`, `df.write.mode("overwrite")`).
    FullTable,
    /// Replaces only a subset of rows (`replaceWhere`, `DataFrameWriterV2.overwrite(condition)`).
    Partial,
    /// Replaces rows that match any source row under a user predicate.
    ReplaceOn {
        condition: String,
        touched_files: std::collections::HashSet<String>,
    },
    /// Replaces matching keys. Each writer reports the files it rewrote to the committer.
    ReplaceUsing {
        columns: String,
        touched_files: std::collections::HashSet<String>,
    },
}

impl std::str::FromStr for SaveMode {
    type Err = DeltaTableError;

    fn from_str(s: &str) -> DeltaResult<Self> {
        match s.to_ascii_lowercase().as_str() {
            "append" => Ok(Self::Append),
            "overwrite" => Ok(Self::Overwrite),
            "error" | "error_if_exists" => Ok(Self::ErrorIfExists),
            "ignore" => Ok(Self::Ignore),
            _ => Err(DeltaTableError::generic(format!(
                "Invalid save mode provided: {s}, only these are supported: ['append', 'overwrite', 'error', 'ignore']"
            ))),
        }
    }
}

#[derive(Serialize, Deserialize, Debug, Clone)]
#[serde(rename_all = "camelCase")]
pub enum DeltaOperation {
    #[serde(rename_all = "camelCase")]
    Clone {
        source: String,
        source_version: i64,
        is_shallow: bool,
    },
    #[serde(rename_all = "camelCase")]
    Convert {
        num_files: i64,
        partition_by: Vec<String>,
        collect_stats: bool,
    },
    Optimize {
        predicate: Option<String>,
        #[serde(default)]
        z_order_by: Vec<String>,
        #[serde(default)]
        cluster_by: Vec<String>,
    },
    DropFeature {
        feature: TableFeature,
        truncate_history: bool,
    },
    UnsetFeatureProperties {
        properties: Vec<String>,
    },
    EmptyCommit {},
    DeletionVectorTombstones {},
    RowTrackingBackfill {
        batch_id: usize,
        max_files: usize,
    },
    RowTrackingUnbackfill {},
    DomainMetadataCleanup {
        count: usize,
    },
    Reorg {
        predicate: Option<String>,
    },
    VacuumStart {
        retention_check_enabled: bool,
        specified_retention_millis: Option<i64>,
        default_retention_millis: i64,
    },
    VacuumEnd {},
    Truncate {},
    DynamicPartitionOverwrite {
        partition_by: Option<Vec<String>>,
    },
    ReplaceColumns {
        columns: Vec<Value>,
    },
    AddColumns {
        columns: Vec<Value>,
    },
    DropColumns {
        columns: Vec<String>,
    },
    RenameColumn {
        old_column_path: String,
        new_column_path: String,
    },
    Create {
        mode: SaveMode,
        location: String,
        protocol: Box<Protocol>,
        metadata: Box<Metadata>,
    },
    Write {
        mode: SaveMode,
        #[serde(skip_serializing_if = "Option::is_none")]
        partition_by: Option<Vec<String>>,
        #[serde(skip_serializing_if = "Option::is_none")]
        predicate: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        overwrite_scope: Option<WriteOverwriteScope>,
    },
    Delete {
        #[serde(skip_serializing_if = "Option::is_none")]
        predicate: Option<String>,
    },
    Update {
        #[serde(skip_serializing_if = "Option::is_none")]
        predicate: Option<String>,
    },
    #[serde(rename_all = "camelCase")]
    Merge {
        #[serde(skip_serializing_if = "Option::is_none")]
        predicate: Option<String>,
        #[serde(skip_serializing_if = "Option::is_none")]
        merge_predicate: Option<String>,
        matched_predicates: Vec<MergePredicate>,
        not_matched_predicates: Vec<MergePredicate>,
        not_matched_by_source_predicates: Vec<MergePredicate>,
    },
    FileSystemCheck {},
    Restore {
        #[serde(skip_serializing_if = "Option::is_none")]
        version: Option<i64>,
        #[serde(skip_serializing_if = "Option::is_none")]
        timestamp: Option<String>,
        // Internal allocation floor from the target snapshot, not a history parameter.
        #[serde(skip)]
        row_id_high_water_mark: Option<i64>,
    },
    #[serde(rename_all = "camelCase")]
    /// SET TBLPROPERTIES enabling row tracking. Limit applies on each attempt.
    EnableRowTracking {
        properties: HashMap<String, String>,
        max_files: usize,
    },
    SetTableProperties {
        properties: HashMap<String, String>,
    },
    #[serde(rename_all = "camelCase")]
    DropConstraint {
        name: String,
        expr: Option<String>,
    },
    AddConstraint {
        name: String,
        expr: String,
    },
    #[serde(rename_all = "camelCase")]
    UnsetTableProperties {
        properties: Vec<String>,
    },
    #[serde(rename_all = "camelCase")]
    AlterColumn {
        column: Value,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        position: Option<String>,
    },
    #[serde(rename_all = "camelCase")]
    ClusterBy {
        old_clustering_columns: Vec<String>,
        new_clustering_columns: Vec<String>,
    },
}

impl DeltaOperation {
    pub fn name(&self) -> &str {
        match self {
            Self::Clone { .. } => "CLONE",
            Self::Convert { .. } => "CONVERT",
            Self::Optimize { .. } => "OPTIMIZE",
            Self::DropFeature { .. } => "DROP FEATURE",
            Self::EmptyCommit {} => "Empty Commit",
            Self::DeletionVectorTombstones {} => "Deletion Vector Tombstones",
            Self::RowTrackingBackfill { .. } => "ROW TRACKING BACKFILL",
            Self::RowTrackingUnbackfill {} => "ROW TRACKING UNBACKFILL",
            Self::DomainMetadataCleanup { .. } => "DOMAIN METADATA CLEANUP",
            Self::Reorg { .. } => "REORG",
            Self::VacuumStart { .. } => "VACUUM START",
            Self::VacuumEnd { .. } => "VACUUM END",
            Self::ReplaceColumns { .. } => "REPLACE COLUMNS",
            Self::AddColumns { .. } => "ADD COLUMNS",
            Self::DropColumns { .. } => "DROP COLUMNS",
            Self::RenameColumn { .. } => "RENAME COLUMN",
            Self::Create {
                mode: SaveMode::Overwrite,
                ..
            } => "CREATE OR REPLACE TABLE",
            Self::Create { .. } => "CREATE TABLE",
            Self::Write { .. } | Self::DynamicPartitionOverwrite { .. } => "WRITE",
            Self::Truncate {} => "TRUNCATE",
            Self::Delete { .. } => "DELETE",
            Self::Update { .. } => "UPDATE",
            Self::Merge { .. } => "MERGE",
            Self::FileSystemCheck { .. } => "FSCK",
            Self::Restore { .. } => "RESTORE",
            Self::SetTableProperties { .. } | Self::EnableRowTracking { .. } => "SET TBLPROPERTIES",
            Self::AddConstraint { .. } => "ADD CONSTRAINT",
            Self::DropConstraint { .. } => "DROP CONSTRAINT",
            Self::UnsetTableProperties { .. } | Self::UnsetFeatureProperties { .. } => {
                "UNSET TBLPROPERTIES"
            }
            Self::AlterColumn { .. } => "CHANGE COLUMN",
            Self::ClusterBy { .. } => "CLUSTER BY",
        }
    }

    pub fn operation_parameters_string_map(&self) -> DeltaResult<HashMap<String, String>> {
        fn insert_json<T: Serialize>(
            map: &mut HashMap<String, String>,
            key: &str,
            value: &T,
        ) -> DeltaResult<()> {
            map.insert(
                key.to_string(),
                serde_json::to_string(value).map_err(DeltaTableError::generic_err)?,
            );
            Ok(())
        }

        fn insert_opt<T: ToString>(map: &mut HashMap<String, String>, key: &str, value: Option<T>) {
            if let Some(value) = value {
                map.insert(key.to_string(), value.to_string());
            }
        }

        let mut parameters = HashMap::new();
        match self {
            Self::Clone {
                source,
                source_version,
                is_shallow,
            } => {
                insert_opt(&mut parameters, "source", Some(source));
                insert_opt(&mut parameters, "sourceVersion", Some(source_version));
                insert_opt(&mut parameters, "isShallow", Some(is_shallow));
            }
            Self::Convert {
                num_files,
                partition_by,
                collect_stats,
            } => {
                insert_opt(&mut parameters, "numFiles", Some(num_files));
                insert_json(&mut parameters, "partitionedBy", partition_by)?;
                insert_opt(&mut parameters, "collectStats", Some(collect_stats));
            }
            Self::Optimize {
                predicate,
                z_order_by,
                cluster_by,
            } => {
                insert_json(
                    &mut parameters,
                    "predicate",
                    &predicate.iter().collect::<Vec<_>>(),
                )?;
                insert_json(&mut parameters, "zOrderBy", z_order_by)?;
                insert_json(&mut parameters, "clusterBy", cluster_by)?;
                insert_opt(&mut parameters, "auto", Some(false));
            }
            Self::DropFeature {
                feature,
                truncate_history,
            } => {
                insert_opt(&mut parameters, "featureName", Some(feature.as_str()));
                insert_opt(&mut parameters, "truncateHistory", Some(truncate_history));
            }
            Self::RowTrackingBackfill { batch_id, .. } => {
                insert_opt(&mut parameters, "batchId", Some(batch_id))
            }
            Self::RowTrackingUnbackfill {} => insert_opt(&mut parameters, "batchId", Some(0)),
            Self::DomainMetadataCleanup { count } => {
                insert_opt(&mut parameters, "domainMetadataRemovedCount", Some(count))
            }
            Self::EmptyCommit {} | Self::DeletionVectorTombstones {} => {}
            Self::Reorg { predicate } => {
                insert_json(
                    &mut parameters,
                    "predicate",
                    &predicate.iter().collect::<Vec<_>>(),
                )?;
                insert_opt(&mut parameters, "applyPurge", Some(true));
            }
            Self::VacuumStart {
                retention_check_enabled,
                specified_retention_millis,
                default_retention_millis,
            } => {
                insert_opt(
                    &mut parameters,
                    "retentionCheckEnabled",
                    Some(retention_check_enabled),
                );
                insert_opt(
                    &mut parameters,
                    "specifiedRetentionMillis",
                    *specified_retention_millis,
                );
                insert_opt(
                    &mut parameters,
                    "defaultRetentionMillis",
                    Some(default_retention_millis),
                );
            }
            Self::VacuumEnd {} => {
                insert_opt(&mut parameters, "status", Some("COMPLETED"));
            }
            Self::DynamicPartitionOverwrite { partition_by } => {
                insert_opt(&mut parameters, "mode", Some("Overwrite"));
                if let Some(partitions) = partition_by {
                    insert_json(&mut parameters, "partitionBy", partitions)?;
                }
            }
            Self::ReplaceColumns { columns } | Self::AddColumns { columns } => {
                insert_json(&mut parameters, "columns", columns)?;
            }
            Self::DropColumns { columns } => {
                insert_json(&mut parameters, "columns", columns)?;
            }
            Self::RenameColumn {
                old_column_path,
                new_column_path,
            } => {
                insert_opt(&mut parameters, "oldColumnPath", Some(old_column_path));
                insert_opt(&mut parameters, "newColumnPath", Some(new_column_path));
            }
            Self::Create {
                mode,
                location,
                protocol,
                metadata,
            } => {
                parameters.insert("mode".to_string(), format!("{mode:?}"));
                parameters.insert("location".to_string(), location.clone());
                insert_json(&mut parameters, "protocol", protocol.as_ref())?;
                insert_json(&mut parameters, "metadata", metadata.as_ref())?;
            }
            Self::Write {
                mode,
                partition_by,
                predicate,
                overwrite_scope,
            } => {
                if let Some(WriteOverwriteScope::ReplaceOn { condition, .. }) = overwrite_scope {
                    parameters.insert("replaceOnCond".to_string(), condition.clone());
                }
                if let Some(WriteOverwriteScope::ReplaceUsing { columns, .. }) = overwrite_scope {
                    parameters.insert("replaceUsingCols".to_string(), format!("({columns})"));
                }
                parameters.insert("mode".to_string(), format!("{mode:?}"));
                if let Some(partition_by) = partition_by {
                    insert_json(&mut parameters, "partitionBy", partition_by)?;
                }
                insert_opt(&mut parameters, "predicate", predicate.clone());
            }
            Self::Delete { predicate } => {
                insert_opt(&mut parameters, "predicate", predicate.clone());
            }
            Self::Update { predicate } => {
                insert_opt(&mut parameters, "predicate", predicate.clone());
            }
            Self::Merge {
                predicate,
                merge_predicate,
                matched_predicates,
                not_matched_predicates,
                not_matched_by_source_predicates,
            } => {
                insert_opt(&mut parameters, "predicate", predicate.clone());
                insert_opt(&mut parameters, "mergePredicate", merge_predicate.clone());
                insert_json(&mut parameters, "matchedPredicates", matched_predicates)?;
                insert_json(
                    &mut parameters,
                    "notMatchedPredicates",
                    not_matched_predicates,
                )?;
                insert_json(
                    &mut parameters,
                    "notMatchedBySourcePredicates",
                    not_matched_by_source_predicates,
                )?;
            }
            Self::Truncate {} | Self::FileSystemCheck {} => {}
            Self::Restore {
                version, timestamp, ..
            } => {
                insert_opt(&mut parameters, "version", *version);
                insert_opt(&mut parameters, "timestamp", timestamp.as_deref());
            }
            Self::SetTableProperties { properties }
            | Self::EnableRowTracking { properties, .. } => {
                insert_json(&mut parameters, "properties", properties)?;
            }
            Self::DropConstraint { name, expr } => {
                insert_opt(&mut parameters, "name", Some(name));
                insert_opt(&mut parameters, "expr", expr.as_deref());
                insert_opt(&mut parameters, "existed", Some(expr.is_some()));
            }
            Self::AddConstraint { name, expr } => {
                insert_opt(&mut parameters, "name", Some(name));
                insert_opt(&mut parameters, "expr", Some(expr));
            }
            Self::UnsetFeatureProperties { properties } => {
                insert_json(&mut parameters, "properties", properties)?;
                insert_opt(&mut parameters, "ifExists", Some(true));
            }
            Self::UnsetTableProperties { properties } => {
                insert_json(&mut parameters, "properties", properties)?;
            }
            Self::AlterColumn { column, position } => {
                insert_json(&mut parameters, "column", column)?;
                insert_opt(&mut parameters, "position", position.as_deref());
            }
            Self::ClusterBy {
                old_clustering_columns,
                new_clustering_columns,
            } => {
                insert_json(
                    &mut parameters,
                    "oldClusteringColumns",
                    old_clustering_columns,
                )?;
                insert_json(
                    &mut parameters,
                    "newClusteringColumns",
                    new_clustering_columns,
                )?;
            }
        }

        Ok(parameters)
    }

    pub fn operation_parameters(&self) -> DeltaResult<HashMap<String, Value>> {
        self.operation_parameters_string_map().map(|parameters| {
            parameters
                .into_iter()
                .map(|(key, value)| {
                    if matches!(self, Self::Reorg { .. }) && key == "applyPurge"
                        || matches!(self, Self::UnsetFeatureProperties { .. }) && key == "ifExists"
                    {
                        (key, Value::Bool(true))
                    } else if matches!(self, Self::DropFeature { .. }) && key == "truncateHistory" {
                        (key, Value::Bool(value == "true"))
                    } else {
                        (key, Value::String(value))
                    }
                })
                .collect()
        })
    }

    /// Whether this operation replaces an existing table (`REPLACE TABLE` / `CREATE OR REPLACE TABLE`).
    pub fn is_table_replace(&self) -> bool {
        matches!(
            self,
            Self::Create {
                mode: SaveMode::Overwrite,
                ..
            }
        )
    }

    /// Whether this operation unconditionally overwrites the entire table
    /// (e.g., `INSERT OVERWRITE` or `df.write.mode("overwrite")`).
    pub fn is_unconditional_overwrite(&self) -> bool {
        matches!(
            self,
            Self::Write {
                mode: SaveMode::Overwrite,
                overwrite_scope: Some(WriteOverwriteScope::FullTable),
                ..
            }
        )
    }

    pub fn changes_data(&self) -> bool {
        !matches!(
            self,
            Self::FileSystemCheck {}
                | Self::Optimize { .. }
                | Self::DropFeature { .. }
                | Self::UnsetFeatureProperties { .. }
                | Self::EmptyCommit {}
                | Self::DeletionVectorTombstones {}
                | Self::RowTrackingBackfill { .. }
                | Self::RowTrackingUnbackfill {}
                | Self::DomainMetadataCleanup { .. }
                | Self::Reorg { .. }
                | Self::VacuumStart { .. }
                | Self::VacuumEnd {}
        )
    }

    pub fn get_commit_info(&self) -> CommitInfo {
        CommitInfo {
            operation: Some(self.name().into()),
            operation_parameters: self.operation_parameters().ok(),
            info: if matches!(
                self,
                Self::Reorg { .. }
                    | Self::EmptyCommit {}
                    | Self::DropFeature { .. }
                    | Self::DeletionVectorTombstones {}
                    | Self::RowTrackingBackfill { .. }
                    | Self::RowTrackingUnbackfill {}
                    | Self::DomainMetadataCleanup { .. }
                    | Self::UnsetFeatureProperties { .. }
            ) {
                HashMap::from([("dataChange".to_string(), Value::Bool(false))])
            } else {
                HashMap::new()
            },
            // FIXME: use a proper engine name
            engine_info: Some(format!("sail-delta-lake:{}", env!("CARGO_PKG_VERSION"))),
            ..Default::default()
        }
    }

    /// Convert this operation into the JSON shape stored in Delta log `commitInfo`.
    ///
    /// Note: this does **not** add volatile fields like `timestamp` / `readVersion`; those are
    /// filled in by the transaction layer at commit time.
    pub fn to_commit_info_json(&self) -> DeltaResult<Value> {
        serde_json::to_value(self.get_commit_info())
            .map_err(|e| DeltaTableError::generic(format!("failed to serialize commit info: {e}")))
    }

    pub fn read_predicate(&self) -> Option<String> {
        match self {
            Self::Write { predicate, .. } => predicate.clone(),
            Self::Delete { predicate, .. } => predicate.clone(),
            Self::Merge { predicate, .. } => predicate.clone(),
            _ => None,
        }
    }

    pub fn read_whole_table(&self) -> bool {
        match self {
            Self::Clone { .. }
            | Self::Truncate {}
            | Self::Restore { .. }
            | Self::DynamicPartitionOverwrite { .. }
            | Self::AddConstraint { .. }
            | Self::Update { .. }
            | Self::Create {
                mode: SaveMode::Overwrite,
                ..
            } => true,
            Self::Write {
                mode: SaveMode::Overwrite,
                predicate,
                ..
            } if predicate.is_none() => true,
            Self::Delete { predicate } if predicate.is_none() => true,
            Self::Merge { predicate, .. } if predicate.is_none() => true,
            _ => false,
        }
    }
}
// SPDX-SnippetEnd
