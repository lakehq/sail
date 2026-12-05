// SPDX-License-Identifier: Apache-2.0

//! The requirements of the Delta protocol for writers of clustered tables, which are the
//! tables with the `clustering` writer feature.
//!
//! Sail does not cluster data. The protocol does not require a writer to cluster, so Sail
//! adds files without a clustering provider, which a clustering implementation may cluster
//! later. What a writer must do is keep the clustering columns in the `delta.clustering`
//! metadata domain, write statistics for the clustering columns, and never partition the
//! table. The clustering columns cannot be changed with Sail.
//!
//! See <https://github.com/delta-io/delta/blob/master/PROTOCOL.md#clustered-table>.

use std::collections::HashMap;
use std::sync::Arc;

use sail_common::utils::string::spark_case_insensitive_name_eq;
use serde::{Deserialize, Serialize};

use super::conflict_checker::WinningCommitSummary;
use super::effective_protocol_and_metadata_for_commit;
use crate::schema::effective_column_mapping_mode;
use crate::spec::{
    Action, ColumnMappingMode, ColumnName, CommitAction, CommitConflictError, DataType, DeltaError,
    DeltaOperation, DeltaResult, DomainMetadata, Metadata, Protocol, StructType, TableFeature,
    TransactionError, is_skipping_eligible_datatype,
};
use crate::table::DeltaSnapshot;

pub(crate) const CLUSTERING_DOMAIN: &str = "delta.clustering";

fn column_mapping_mode(configuration: &HashMap<String, String>) -> ColumnMappingMode {
    configuration
        .get("delta.columnMapping.mode")
        .and_then(|mode| ColumnMappingMode::try_from(mode.as_str()).ok())
        .unwrap_or_default()
}

/// The configuration of the `delta.clustering` metadata domain.
#[derive(Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct ClusteringDomain {
    /// The path of each clustering column, with physical column names.
    clustering_columns: Vec<Vec<String>>,
}

fn no_clustering_columns() -> DeltaResult<DomainMetadata> {
    Ok(DomainMetadata {
        domain: CLUSTERING_DOMAIN.to_string(),
        configuration: serde_json::to_string(&ClusteringDomain {
            clustering_columns: vec![],
        })?,
        removed: false,
    })
}

/// Parses the clustering columns from the configuration of the `delta.clustering`
/// metadata domain.
pub(crate) fn parse_clustering_columns(
    configuration: &str,
) -> serde_json::Result<Vec<Vec<String>>> {
    serde_json::from_str::<ClusteringDomain>(configuration).map(|domain| domain.clustering_columns)
}

/// Returns `true` when two physical column paths refer to the same column under `mode`.
pub(crate) fn physical_path_eq(left: &[String], right: &[String], mode: ColumnMappingMode) -> bool {
    left.len() == right.len()
        && left.iter().zip(right).all(|(a, b)| {
            if mode == ColumnMappingMode::None {
                spark_case_insensitive_name_eq(a, b)
            } else {
                a == b
            }
        })
}

/// Returns the paths of the clustering columns of a table with the given protocol and
/// metadata domains, with physical column names. A table that is not clustered has none.
pub(crate) fn clustering_columns(
    protocol: &Protocol,
    domain_metadata: &HashMap<String, DomainMetadata>,
) -> DeltaResult<Vec<ColumnName>> {
    if !protocol.supports_writer_feature(&TableFeature::Clustering) {
        return Ok(vec![]);
    }
    match domain_metadata.get(CLUSTERING_DOMAIN) {
        Some(domain) if !domain.removed => Ok(parse_clustering_columns(&domain.configuration)?
            .into_iter()
            .map(ColumnName::new)
            .collect()),
        _ => Ok(vec![]),
    }
}

/// Whether the schema has a stats-eligible leaf column at the path of physical column names.
fn has_column(schema: &StructType, mode: ColumnMappingMode, column: &ColumnName) -> bool {
    let mut current = schema;
    let path = column.path();
    for (index, segment) in path.iter().enumerate() {
        let Some(field) = current.fields().find(|field| {
            let physical = field.physical_name(mode);
            if mode == ColumnMappingMode::None {
                spark_case_insensitive_name_eq(physical, segment)
            } else {
                physical == segment
            }
        }) else {
            return false;
        };
        if index + 1 < path.len() {
            let DataType::Struct(children) = field.data_type() else {
                return false;
            };
            current = children;
        } else {
            return matches!(
                field.data_type(),
                DataType::Primitive(primitive) if is_skipping_eligible_datatype(primitive)
            );
        }
    }
    false
}

/// Validates clustering protocol, partitioning, and enablement constraints for a write target.
///
/// Returns `Ok(false)` when `protocol` does not enable the `clustering` writer feature, and
/// `Ok(true)` when it is a valid clustered write target.
pub(crate) fn validate_clustering_write_target(
    read_snapshot_protocol: Option<&Protocol>,
    protocol: &Protocol,
    metadata: Option<&Metadata>,
    is_table_replace: bool,
) -> DeltaResult<bool> {
    if !protocol.supports_writer_feature(&TableFeature::Clustering) {
        return Ok(false);
    }
    if !protocol.supports_writer_feature(&TableFeature::DomainMetadata) {
        return Err(TransactionError::TableFeaturesRequired(TableFeature::DomainMetadata).into());
    }
    if metadata.is_some_and(|metadata| !metadata.partition_columns().is_empty()) {
        return Err(DeltaError::Unsupported(
            "A Delta table with the clustering table feature cannot be partitioned".to_string(),
        ));
    }
    if let Some(existing_protocol) = read_snapshot_protocol
        && !existing_protocol.supports_writer_feature(&TableFeature::Clustering)
        && !is_table_replace
    {
        return Err(DeltaError::Unsupported(
            "Enabling the clustering table feature on an existing Delta table is not supported"
                .to_string(),
        ));
    }
    Ok(true)
}

/// Keeps the table that a commit results in a valid clustered table, for each commit
/// attempt on the latest snapshot of the table.
///
/// A table that becomes a clustered table gets the `delta.clustering` metadata domain
/// without clustering columns. A `REPLACE TABLE` without `CLUSTER BY` always resets
/// `delta.clustering` to empty clustering columns (whether column mapping is enabled or
/// not), matching Delta Spark. An unconditional full table overwrite that overwrites the
/// schema and drops a clustering column also resets `delta.clustering` to empty clustering
/// columns, matching Delta Spark's DataFrameWriter overwrite behavior. Any other commit
/// (such as `ALTER TABLE DROP COLUMNS` or `replaceWhere`) must keep the clustering columns,
/// and no commit can partition the table.
pub(super) fn finalize_clustering(
    actions: &mut Vec<CommitAction>,
    read_snapshot: Option<&Arc<DeltaSnapshot>>,
    protocol: &Protocol,
    metadata: &Metadata,
    operation: &DeltaOperation,
) -> DeltaResult<()> {
    if !validate_clustering_write_target(
        read_snapshot.map(|snapshot| snapshot.protocol()),
        protocol,
        Some(metadata),
        operation.is_table_replace(),
    )? {
        return Ok(());
    }
    if actions.iter().any(
        |action| matches!(action, CommitAction::DomainMetadata(x) if x.domain == CLUSTERING_DOMAIN),
    ) {
        return Ok(());
    }
    let Some(snapshot) = read_snapshot.filter(|snapshot| {
        snapshot
            .protocol()
            .supports_writer_feature(&TableFeature::Clustering)
    }) else {
        actions.push(CommitAction::DomainMetadata(no_clustering_columns()?));
        return Ok(());
    };
    if operation.is_table_replace() {
        actions.push(CommitAction::DomainMetadata(no_clustering_columns()?));
        return Ok(());
    }
    // The schema changes only with a commit that has a metadata action.
    if !actions
        .iter()
        .any(|action| matches!(action, CommitAction::Metadata(_)))
    {
        return Ok(());
    }
    let schema = metadata.parse_schema()?;
    let mode =
        effective_column_mapping_mode(&schema, column_mapping_mode(metadata.configuration()));
    let missing = clustering_columns(snapshot.protocol(), snapshot.domain_metadata())?
        .into_iter()
        .filter(|column| !has_column(&schema, mode, column))
        .map(|column| column.path().join("."))
        .collect::<Vec<_>>();
    if !missing.is_empty() {
        if operation.is_unconditional_overwrite() {
            actions.push(CommitAction::DomainMetadata(no_clustering_columns()?));
            return Ok(());
        }
        return Err(DeltaError::Unsupported(format!(
            "Removing the clustering columns ({}) of a Delta table is not supported",
            missing.join(", ")
        )));
    }
    Ok(())
}

fn winning_clustering_columns(winning_commit: &WinningCommitSummary) -> Option<Vec<ColumnName>> {
    let domain = winning_commit
        .actions
        .iter()
        .rev()
        .find_map(|action| match action {
            Action::DomainMetadata(domain) if domain.domain == CLUSTERING_DOMAIN => Some(domain),
            _ => None,
        })?;
    if domain.removed {
        return Some(vec![]);
    }
    parse_clustering_columns(&domain.configuration)
        .ok()
        .map(|columns| columns.into_iter().map(ColumnName::new).collect())
}

fn drops_any_clustering_column(
    metadata: &Metadata,
    read_snapshot: &DeltaSnapshot,
    winning_commit: &WinningCommitSummary,
) -> bool {
    let Ok(schema) = metadata.parse_schema() else {
        return true;
    };
    let mode =
        effective_column_mapping_mode(&schema, column_mapping_mode(metadata.configuration()));
    let Ok(existing_columns) =
        clustering_columns(read_snapshot.protocol(), read_snapshot.domain_metadata())
    else {
        return true;
    };
    let Some(winning_columns) = winning_clustering_columns(winning_commit) else {
        return true;
    };
    existing_columns
        .iter()
        .chain(winning_columns.iter())
        .any(|column| !has_column(&schema, mode, column))
}

/// Fails with `ConcurrentDomainMetadata("delta.clustering")` when a winning commit
/// modified `delta.clustering` and this commit either emits `delta.clustering` (directly or
/// via `finalize_clustering`) or adds data files to a clustered table whose stats were
/// computed against the pre-conflict clustering columns.
pub(super) fn check_concurrent_clustering_conflict(
    read_snapshot: &DeltaSnapshot,
    actions: &[CommitAction],
    operation: &DeltaOperation,
    winning_commit: &WinningCommitSummary,
) -> Result<(), CommitConflictError> {
    if !winning_commit
        .domain_metadata_domains()
        .contains(CLUSTERING_DOMAIN)
    {
        return Ok(());
    }
    let Some((protocol, metadata)) =
        effective_protocol_and_metadata_for_commit(actions, Some(read_snapshot))
    else {
        return Ok(());
    };
    let snapshot_clustered = read_snapshot
        .protocol()
        .supports_writer_feature(&TableFeature::Clustering);
    let effective_clustered = protocol.supports_writer_feature(&TableFeature::Clustering);
    let local_emits_clustering = actions.iter().any(|action| {
        matches!(action, CommitAction::DomainMetadata(domain) if domain.domain == CLUSTERING_DOMAIN)
    }) || (effective_clustered
        && (!snapshot_clustered
            || operation.is_table_replace()
            || (operation.is_unconditional_overwrite()
                && actions
                    .iter()
                    .any(|action| matches!(action, CommitAction::Metadata(_)))
                && drops_any_clustering_column(metadata, read_snapshot, winning_commit))));
    let local_adds_files_to_clustered_table = (snapshot_clustered || effective_clustered)
        && actions
            .iter()
            .any(|action| matches!(action, CommitAction::Add(_)));
    if local_emits_clustering || local_adds_files_to_clustered_table {
        return Err(CommitConflictError::ConcurrentDomainMetadata(
            CLUSTERING_DOMAIN.to_string(),
        ));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::sync::Arc;

    use bytes::Bytes;
    use object_store::ObjectStore;
    use object_store::memory::InMemory;
    use url::Url;
    use uuid::Uuid;

    use super::*;
    use crate::delta_log::{CommitOrBytes, StorageConfig, default_logstore};
    use crate::spec::{Add, ColumnMetadataKey, MetadataValue, SaveMode, StructField};

    fn clustered_protocol(mapped: bool) -> Protocol {
        if mapped {
            Protocol::new(
                3,
                7,
                Some(vec![TableFeature::ColumnMapping]),
                Some(vec![
                    TableFeature::ColumnMapping,
                    TableFeature::Clustering,
                    TableFeature::DomainMetadata,
                ]),
            )
        } else {
            Protocol::new(
                1,
                7,
                None,
                Some(vec![TableFeature::Clustering, TableFeature::DomainMetadata]),
            )
        }
    }

    fn make_metadata(
        fields: Vec<StructField>,
        partition_columns: Vec<String>,
        configuration: HashMap<String, String>,
    ) -> DeltaResult<Metadata> {
        Metadata::try_new(
            None,
            None,
            StructType::try_new(fields)?,
            partition_columns,
            0,
            configuration,
        )
    }

    fn mapped_field(logical: &str, physical: &str, id: i64) -> StructField {
        StructField::nullable(logical, DataType::LONG).with_metadata([
            (
                ColumnMetadataKey::ColumnMappingPhysicalName.as_ref(),
                MetadataValue::String(physical.to_string()),
            ),
            (
                ColumnMetadataKey::ColumnMappingId.as_ref(),
                MetadataValue::Number(id),
            ),
        ])
    }

    fn log_bytes(actions: &[CommitAction]) -> DeltaResult<Bytes> {
        let mut lines = String::new();
        for action in actions {
            let line = serde_json::to_string(&Action::from(action.clone()))?;
            lines.push_str(&line);
            lines.push('\n');
        }
        Ok(Bytes::from(lines))
    }

    async fn snapshot_from_actions(actions: &[CommitAction]) -> DeltaResult<Arc<DeltaSnapshot>> {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let url = Url::parse("memory:///").map_err(DeltaError::generic_err)?;
        let log_store = default_logstore(store.clone(), store, &url, &StorageConfig);
        log_store
            .write_commit_entry(
                0,
                CommitOrBytes::LogBytes(log_bytes(actions)?),
                Uuid::new_v4(),
            )
            .await?;
        Ok(Arc::new(
            DeltaSnapshot::try_new(log_store.as_ref(), Default::default(), None, None).await?,
        ))
    }

    fn clustering_domain_config(actions: &[CommitAction]) -> Vec<serde_json::Value> {
        actions
            .iter()
            .filter_map(|action| match action {
                CommitAction::DomainMetadata(domain) if domain.domain == CLUSTERING_DOMAIN => {
                    assert!(!domain.removed);
                    serde_json::from_str(&domain.configuration).ok()
                }
                _ => None,
            })
            .collect()
    }

    fn replace_op(protocol: &Protocol, metadata: &Metadata) -> DeltaOperation {
        DeltaOperation::Create {
            mode: SaveMode::Overwrite,
            location: "memory:///".to_string(),
            protocol: Box::new(protocol.clone()),
            metadata: Box::new(metadata.clone()),
        }
    }

    fn insert_overwrite_op() -> DeltaOperation {
        DeltaOperation::Write {
            mode: SaveMode::Overwrite,
            partition_by: None,
            predicate: None,
        }
    }

    #[tokio::test]
    async fn replace_table_without_cluster_by_always_resets_clustering_unmapped() -> DeltaResult<()>
    {
        let protocol = clustered_protocol(false);
        let initial_metadata = make_metadata(
            vec![
                StructField::nullable("id", DataType::LONG),
                StructField::nullable("name", DataType::STRING),
            ],
            vec![],
            HashMap::new(),
        )?;
        let snapshot = snapshot_from_actions(&[
            CommitAction::Protocol(protocol.clone()),
            CommitAction::Metadata(initial_metadata),
            CommitAction::DomainMetadata(DomainMetadata {
                domain: CLUSTERING_DOMAIN.to_string(),
                configuration: r#"{"clusteringColumns":[["id"]]}"#.to_string(),
                removed: false,
            }),
        ])
        .await?;

        // Even when the replacement schema keeps the old clustering column `id`,
        // REPLACE TABLE without CLUSTER BY must reset delta.clustering to [].
        let replacement_metadata = make_metadata(
            vec![
                StructField::nullable("id", DataType::LONG),
                StructField::nullable("other", DataType::STRING),
            ],
            vec![],
            HashMap::new(),
        )?;
        let mut actions = vec![
            CommitAction::Protocol(protocol.clone()),
            CommitAction::Metadata(replacement_metadata.clone()),
        ];
        finalize_clustering(
            &mut actions,
            Some(&snapshot),
            &protocol,
            &replacement_metadata,
            &replace_op(&protocol, &replacement_metadata),
        )?;
        assert_eq!(
            clustering_domain_config(&actions),
            vec![serde_json::json!({ "clusteringColumns": [] })]
        );
        Ok(())
    }

    #[tokio::test]
    async fn replace_table_without_cluster_by_always_resets_clustering_mapped() -> DeltaResult<()> {
        let protocol = clustered_protocol(true);
        let mapped_config = HashMap::from([
            ("delta.columnMapping.mode".to_string(), "name".to_string()),
            (
                "delta.columnMapping.maxColumnId".to_string(),
                "2".to_string(),
            ),
        ]);
        let initial_metadata = make_metadata(
            vec![
                mapped_field("id", "col-old-1", 1),
                mapped_field("name", "col-old-2", 2),
            ],
            vec![],
            mapped_config.clone(),
        )?;
        let snapshot = snapshot_from_actions(&[
            CommitAction::Protocol(protocol.clone()),
            CommitAction::Metadata(initial_metadata),
            CommitAction::DomainMetadata(DomainMetadata {
                domain: CLUSTERING_DOMAIN.to_string(),
                configuration: r#"{"clusteringColumns":[["col-old-1"]]}"#.to_string(),
                removed: false,
            }),
        ])
        .await?;

        // Both when physical names stay the same and when fresh physical UUIDs are assigned,
        // REPLACE TABLE without CLUSTER BY resets delta.clustering to [].
        for physical_id in ["col-old-1", "col-new-1"] {
            let replacement_metadata = make_metadata(
                vec![
                    mapped_field("id", physical_id, 1),
                    mapped_field("name", "col-new-2", 2),
                ],
                vec![],
                mapped_config.clone(),
            )?;
            let mut actions = vec![
                CommitAction::Protocol(protocol.clone()),
                CommitAction::Metadata(replacement_metadata.clone()),
            ];
            finalize_clustering(
                &mut actions,
                Some(&snapshot),
                &protocol,
                &replacement_metadata,
                &replace_op(&protocol, &replacement_metadata),
            )?;
            assert_eq!(
                clustering_domain_config(&actions),
                vec![serde_json::json!({ "clusteringColumns": [] })],
                "physical_id={physical_id}"
            );
        }
        Ok(())
    }

    #[tokio::test]
    async fn insert_overwrite_is_not_treated_as_table_replacement() -> DeltaResult<()> {
        let protocol = clustered_protocol(false);
        let initial_metadata = make_metadata(
            vec![
                StructField::nullable("id", DataType::LONG),
                StructField::nullable("name", DataType::STRING),
            ],
            vec![],
            HashMap::new(),
        )?;
        let snapshot = snapshot_from_actions(&[
            CommitAction::Protocol(protocol.clone()),
            CommitAction::Metadata(initial_metadata),
            CommitAction::DomainMetadata(DomainMetadata {
                domain: CLUSTERING_DOMAIN.to_string(),
                configuration: r#"{"clusteringColumns":[["id"]]}"#.to_string(),
                removed: false,
            }),
        ])
        .await?;

        // INSERT OVERWRITE preserving schema keeps existing clustering columns untouched.
        let mut actions = vec![];
        finalize_clustering(
            &mut actions,
            Some(&snapshot),
            snapshot.protocol(),
            snapshot.metadata(),
            &insert_overwrite_op(),
        )?;
        assert!(clustering_domain_config(&actions).is_empty());

        // INSERT OVERWRITE with overwriteSchema keeping clustering column `id` (case-insensitively)
        // preserves clustering columns without resetting delta.clustering.
        let keeping_metadata = make_metadata(
            vec![
                StructField::nullable("ID", DataType::LONG),
                StructField::nullable("extra", DataType::STRING),
            ],
            vec![],
            HashMap::new(),
        )?;
        let mut actions = vec![CommitAction::Metadata(keeping_metadata.clone())];
        finalize_clustering(
            &mut actions,
            Some(&snapshot),
            snapshot.protocol(),
            &keeping_metadata,
            &insert_overwrite_op(),
        )?;
        assert!(clustering_domain_config(&actions).is_empty());

        // Full overwrite with overwriteSchema dropping a clustering column resets
        // delta.clustering to [], matching Delta Spark's DataFrameWriter overwrite behavior.
        let dropping_metadata = make_metadata(
            vec![StructField::nullable("name", DataType::STRING)],
            vec![],
            HashMap::new(),
        )?;
        let mut actions = vec![CommitAction::Metadata(dropping_metadata.clone())];
        finalize_clustering(
            &mut actions,
            Some(&snapshot),
            snapshot.protocol(),
            &dropping_metadata,
            &insert_overwrite_op(),
        )?;
        assert_eq!(
            clustering_domain_config(&actions),
            vec![serde_json::json!({ "clusteringColumns": [] })]
        );

        // Conditional overwrite (`replaceWhere`) dropping a clustering column must be rejected.
        let conditional_overwrite_op = DeltaOperation::Write {
            mode: SaveMode::Overwrite,
            partition_by: None,
            predicate: Some("id > 0".to_string()),
        };
        let mut actions = vec![CommitAction::Metadata(dropping_metadata.clone())];
        let err = finalize_clustering(
            &mut actions,
            Some(&snapshot),
            snapshot.protocol(),
            &dropping_metadata,
            &conditional_overwrite_op,
        )
        .err()
        .ok_or_else(|| DeltaError::generic("expected error"))?;
        assert!(
            matches!(&err, DeltaError::Unsupported(msg) if msg.contains("clustering columns (id)")),
            "{err:?}"
        );

        // INSERT OVERWRITE on a non-clustered table cannot enable the clustering feature.
        let plain_protocol = Protocol::new(1, 2, None, None);
        let plain_metadata = make_metadata(
            vec![StructField::nullable("id", DataType::LONG)],
            vec![],
            HashMap::new(),
        )?;
        let plain_snapshot = snapshot_from_actions(&[
            CommitAction::Protocol(plain_protocol),
            CommitAction::Metadata(plain_metadata),
        ])
        .await?;
        let mut actions = vec![CommitAction::Protocol(protocol.clone())];
        let err = finalize_clustering(
            &mut actions,
            Some(&plain_snapshot),
            &protocol,
            plain_snapshot.metadata(),
            &insert_overwrite_op(),
        )
        .err()
        .ok_or_else(|| DeltaError::generic("expected error"))?;
        assert!(
            matches!(
                &err,
                DeltaError::Unsupported(msg) if msg.contains("Enabling the clustering table feature")
            ),
            "{err:?}"
        );
        Ok(())
    }

    #[test]
    fn finalize_clustering_requires_domain_metadata_feature() -> DeltaResult<()> {
        let protocol = Protocol::new(1, 7, None, Some(vec![TableFeature::Clustering]));
        let metadata = make_metadata(
            vec![StructField::nullable("id", DataType::LONG)],
            vec![],
            HashMap::new(),
        )?;
        let mut actions = vec![
            CommitAction::Protocol(protocol.clone()),
            CommitAction::Metadata(metadata.clone()),
        ];
        let err = finalize_clustering(
            &mut actions,
            None,
            &protocol,
            &metadata,
            &DeltaOperation::Create {
                mode: SaveMode::ErrorIfExists,
                location: "memory:///".to_string(),
                protocol: Box::new(protocol.clone()),
                metadata: Box::new(metadata.clone()),
            },
        )
        .err()
        .ok_or_else(|| DeltaError::generic("expected DomainMetadata feature error"))?;
        assert!(
            matches!(
                err,
                DeltaError::Transaction(TransactionError::TableFeaturesRequired(
                    TableFeature::DomainMetadata
                ))
            ),
            "{err:?}"
        );
        Ok(())
    }

    #[test]
    fn has_column_matches_unicode_case_insensitively_when_unmapped() -> DeltaResult<()> {
        use crate::spec::{ArrayType, MapType};

        let schema = StructType::try_new([
            StructField::nullable("café", DataType::LONG),
            StructField::nullable("flag", DataType::BOOLEAN),
            StructField::nullable("payload", DataType::BINARY),
            StructField::nullable("arr", DataType::from(ArrayType::new(DataType::LONG, true))),
            StructField::nullable(
                "mp",
                DataType::from(MapType::new(DataType::STRING, DataType::LONG, true)),
            ),
            StructField::nullable("var", DataType::unshredded_variant()),
            StructField::nullable(
                "nested",
                DataType::from(StructType::try_new([StructField::nullable(
                    "leaf",
                    DataType::LONG,
                )])?),
            ),
        ])?;
        let column = ColumnName::new(["Café"]);
        assert!(has_column(&schema, ColumnMappingMode::None, &column));
        assert!(!has_column(&schema, ColumnMappingMode::Name, &column));
        for ineligible in ["flag", "payload", "arr", "mp", "var", "nested"] {
            assert!(
                !has_column(
                    &schema,
                    ColumnMappingMode::None,
                    &ColumnName::new([ineligible])
                ),
                "expected {ineligible} to be ineligible for clustering"
            );
        }
        assert!(has_column(
            &schema,
            ColumnMappingMode::None,
            &ColumnName::new(["NESTED", "LEAF"])
        ));
        assert!(physical_path_eq(
            &["Café".to_string()],
            &["café".to_string()],
            ColumnMappingMode::None
        ));
        assert!(!physical_path_eq(
            &["Café".to_string()],
            &["café".to_string()],
            ColumnMappingMode::Name
        ));
        Ok(())
    }

    #[tokio::test]
    async fn concurrent_clustering_conflict_checks_adds_and_domain_updates() -> DeltaResult<()> {
        let protocol = clustered_protocol(false);
        let metadata = make_metadata(
            vec![
                StructField::nullable("id", DataType::LONG),
                StructField::nullable("region", DataType::STRING),
            ],
            vec![],
            HashMap::new(),
        )?;
        let snapshot = snapshot_from_actions(&[
            CommitAction::Protocol(protocol.clone()),
            CommitAction::Metadata(metadata.clone()),
            CommitAction::DomainMetadata(DomainMetadata {
                domain: CLUSTERING_DOMAIN.to_string(),
                configuration: r#"{"clusteringColumns":[["id"]]}"#.to_string(),
                removed: false,
            }),
        ])
        .await?;

        let winning_commit = WinningCommitSummary {
            actions: vec![Action::DomainMetadata(DomainMetadata {
                domain: CLUSTERING_DOMAIN.to_string(),
                configuration: r#"{"clusteringColumns":[["id"],["region"]]}"#.to_string(),
                removed: false,
            })],
            commit_info: None,
        };

        // Adding a file against stale clustering columns must fail with ConcurrentDomainMetadata.
        let add_actions = vec![CommitAction::Add(Add {
            path: "part-0.parquet".to_string(),
            size: 100,
            modification_time: 0,
            data_change: true,
            ..Default::default()
        })];
        let err = check_concurrent_clustering_conflict(
            &snapshot,
            &add_actions,
            &DeltaOperation::Write {
                mode: SaveMode::Append,
                partition_by: None,
                predicate: None,
            },
            &winning_commit,
        )
        .err()
        .ok_or_else(|| DeltaError::generic("expected ConcurrentDomainMetadata error"))?;
        assert!(
            matches!(err, CommitConflictError::ConcurrentDomainMetadata(ref d) if d == CLUSTERING_DOMAIN),
            "{err:?}"
        );

        // Empty REPLACE TABLE will emit delta.clustering in finalize_clustering and must conflict.
        let replace_actions = vec![
            CommitAction::Protocol(protocol.clone()),
            CommitAction::Metadata(metadata.clone()),
        ];
        let err = check_concurrent_clustering_conflict(
            &snapshot,
            &replace_actions,
            &replace_op(&protocol, &metadata),
            &winning_commit,
        )
        .err()
        .ok_or_else(|| DeltaError::generic("expected ConcurrentDomainMetadata error"))?;
        assert!(
            matches!(err, CommitConflictError::ConcurrentDomainMetadata(ref d) if d == CLUSTERING_DOMAIN),
            "{err:?}"
        );

        // Empty overwriteSchema dropping the newly added clustering column `region` must conflict.
        let drop_region_metadata = make_metadata(
            vec![StructField::nullable("id", DataType::LONG)],
            vec![],
            HashMap::new(),
        )?;
        let err = check_concurrent_clustering_conflict(
            &snapshot,
            &[CommitAction::Metadata(drop_region_metadata)],
            &insert_overwrite_op(),
            &winning_commit,
        )
        .err()
        .ok_or_else(|| DeltaError::generic("expected ConcurrentDomainMetadata error"))?;
        assert!(
            matches!(err, CommitConflictError::ConcurrentDomainMetadata(ref d) if d == CLUSTERING_DOMAIN),
            "{err:?}"
        );

        // Pure Remove-only commit neither adds files nor emits delta.clustering, so it is allowed.
        let remove_actions = vec![CommitAction::Remove(
            Add {
                path: "old.parquet".to_string(),
                size: 100,
                modification_time: 0,
                data_change: true,
                ..Default::default()
            }
            .into_remove(0),
        )];
        check_concurrent_clustering_conflict(
            &snapshot,
            &remove_actions,
            &DeltaOperation::Delete { predicate: None },
            &winning_commit,
        )
        .map_err(|err| DeltaError::Transaction(TransactionError::CommitConflict(err)))?;
        Ok(())
    }
}
