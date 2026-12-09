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

use crate::schema::effective_column_mapping_mode;
use crate::spec::{
    CLUSTERING_DOMAIN_NAME, ClusteringDomain, ColumnMappingMode, CommitAction, DeltaError,
    DeltaOperation, DeltaResult, EffectiveClusteringColumns, ExistingClusteringContext, Metadata,
    Protocol, StructType, TableFeature, TransactionError, effective_clustering_columns_for_write,
};

fn explicit_column_mapping_mode(
    configuration: &HashMap<String, String>,
) -> Option<ColumnMappingMode> {
    configuration
        .get("delta.columnMapping.mode")
        .and_then(|mode| ColumnMappingMode::try_from(mode.as_str()).ok())
}

/// Returns the clustering columns set by the last `delta.clustering` domain metadata action
/// in `actions`, `Some(vec![])` if removed, or `None` if absent.
pub(crate) fn clustering_columns_from_actions(
    actions: &[CommitAction],
) -> DeltaResult<Option<Vec<Vec<String>>>> {
    let Some(domain) = actions.iter().rev().find_map(|action| match action {
        CommitAction::DomainMetadata(domain) if domain.domain == CLUSTERING_DOMAIN_NAME => {
            Some(domain)
        }
        _ => None,
    }) else {
        return Ok(None);
    };
    if domain.removed {
        return Ok(Some(vec![]));
    }
    Ok(Some(
        ClusteringDomain::from_configuration(&domain.configuration)?.clustering_columns,
    ))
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
    if !protocol.supports_domain_metadata() {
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

/// Planned `delta.clustering` domain metadata update for a commit.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum ClusteringCommitPlan {
    /// Existing `delta.clustering` domain metadata remains unchanged.
    KeepExisting,
    /// Emit an empty `delta.clustering` domain metadata action (`{"clusteringColumns":[]}`).
    EmitEmpty,
}

/// Validates clustering invariants for a commit and determines whether the commit must synthesize
/// a `delta.clustering` domain metadata action.
///
/// Shared between pre-mutation commit validation, action synthesis (`finalize_clustering`), and
/// concurrent domain-metadata conflict checking (`ConflictChecker`).
pub(super) fn plan_clustering_commit(
    existing: Option<&ExistingClusteringContext<'_>>,
    actions: &[CommitAction],
    protocol: &Protocol,
    metadata: &Metadata,
    schema: &StructType,
    operation: &DeltaOperation,
) -> DeltaResult<ClusteringCommitPlan> {
    let has_explicit_clustering_domain = actions.iter().any(|action| {
        matches!(
            action,
            CommitAction::DomainMetadata(domain) if domain.domain == CLUSTERING_DOMAIN_NAME
        )
    });
    let allow_enable_clustering = operation.is_table_replace()
        || matches!(operation, DeltaOperation::ClusterBy { .. })
        || has_explicit_clustering_domain;
    if !validate_clustering_write_target(
        existing.map(|ctx| ctx.protocol),
        protocol,
        Some(metadata),
        allow_enable_clustering,
    )? {
        return Ok(ClusteringCommitPlan::KeepExisting);
    }
    let target_mode = effective_column_mapping_mode(
        schema,
        explicit_column_mapping_mode(metadata.configuration()),
    );
    if has_explicit_clustering_domain {
        if let Some(explicit_columns) = clustering_columns_from_actions(actions)? {
            if explicit_columns.len() > crate::clustering::MAX_CLUSTERING_COLUMNS {
                return Err(DeltaError::generic(format!(
                    "Liquid Clustering supports at most {} clustering columns, got {}",
                    crate::clustering::MAX_CLUSTERING_COLUMNS,
                    explicit_columns.len()
                )));
            }
            for (idx, col) in explicit_columns.iter().enumerate() {
                if !crate::spec::has_skipping_eligible_physical_column(schema, target_mode, col) {
                    return Err(DeltaError::generic(format!(
                        "Clustering column '{}' does not exist in effective schema or is not eligible for data skipping",
                        col.join(".")
                    )));
                }
                if explicit_columns[..idx]
                    .iter()
                    .any(|prev| crate::spec::physical_path_eq(prev, col))
                {
                    return Err(DeltaError::generic(format!(
                        "Duplicate clustering column '{}'",
                        col.join(".")
                    )));
                }
            }
        }
        return Ok(ClusteringCommitPlan::KeepExisting);
    }
    let schema_updated = actions
        .iter()
        .any(|action| matches!(action, CommitAction::Metadata(_)));
    let effective = effective_clustering_columns_for_write(
        existing,
        protocol,
        schema,
        target_mode,
        operation,
        schema_updated,
    )?;
    Ok(match effective {
        EffectiveClusteringColumns::Keep(_) => ClusteringCommitPlan::KeepExisting,
        EffectiveClusteringColumns::ResetEmpty => ClusteringCommitPlan::EmitEmpty,
    })
}

/// Applies the validated [`ClusteringCommitPlan`] to the commit's action list.
pub(super) fn finalize_clustering(
    actions: &mut Vec<CommitAction>,
    plan: ClusteringCommitPlan,
) -> DeltaResult<()> {
    if matches!(plan, ClusteringCommitPlan::EmitEmpty) {
        actions.push(CommitAction::DomainMetadata(
            ClusteringDomain::empty().to_domain_metadata()?,
        ));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::sync::Arc;

    use object_store::ObjectStore;
    use object_store::memory::InMemory;
    use url::Url;
    use uuid::Uuid;

    use super::*;
    use crate::delta_log::{CommitOrBytes, StorageConfig, default_logstore};
    use crate::spec::{
        Action, Add, CommitConflictError, DataType, DomainMetadata, SaveMode, StructField,
        WriteOverwriteScope,
    };
    use crate::table::DeltaSnapshot;
    use crate::transaction::conflict_checker::{
        ConflictChecker, TransactionInfo, WinningCommitSummary,
    };

    fn clustered_protocol() -> Protocol {
        Protocol::new(
            1,
            7,
            None,
            Some(vec![TableFeature::Clustering, TableFeature::DomainMetadata]),
        )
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

    async fn snapshot_from_actions(actions: &[CommitAction]) -> DeltaResult<Arc<DeltaSnapshot>> {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let url = Url::parse("memory:///").map_err(DeltaError::generic_err)?;
        let log_store = default_logstore(store.clone(), store, &url, &StorageConfig);
        log_store
            .write_commit_entry(
                0,
                CommitOrBytes::LogBytes(super::super::actions_to_log_bytes(actions)?),
                Uuid::new_v4(),
            )
            .await?;
        Ok(Arc::new(
            DeltaSnapshot::try_new(log_store.as_ref(), Default::default(), None, None).await?,
        ))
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
            overwrite_scope: Some(WriteOverwriteScope::FullTable),
        }
    }

    fn winning_clustering_update() -> WinningCommitSummary {
        WinningCommitSummary {
            actions: vec![Action::DomainMetadata(DomainMetadata {
                domain: CLUSTERING_DOMAIN_NAME.to_string(),
                configuration: r#"{"clusteringColumns":[["id"],["region"]]}"#.to_string(),
                removed: false,
            })],
            commit_info: None,
        }
    }

    #[tokio::test]
    async fn concurrent_clustering_conflict_checks_non_blind_domain_updates() -> DeltaResult<()> {
        let protocol = clustered_protocol();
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
                domain: CLUSTERING_DOMAIN_NAME.to_string(),
                configuration: r#"{"clusteringColumns":[["id"]]}"#.to_string(),
                removed: false,
            }),
        ])
        .await?;

        // Empty REPLACE TABLE will emit delta.clustering in finalize_clustering and must conflict.
        let replace_actions = vec![
            CommitAction::Protocol(protocol.clone()),
            CommitAction::Metadata(metadata.clone()),
        ];
        let replace_operation = replace_op(&protocol, &metadata);
        let replace_txn = TransactionInfo::try_new(
            &snapshot,
            &replace_actions,
            replace_operation.read_whole_table(),
        )?;
        let err = ConflictChecker::new(
            &replace_txn,
            winning_clustering_update(),
            Some(&replace_operation),
        )
        .check_conflicts()
        .err()
        .ok_or_else(|| DeltaError::generic("expected ConcurrentDomainMetadata error"))?;
        assert!(
            matches!(
                err,
                CommitConflictError::ConcurrentDomainMetadata(ref d)
                    if d == CLUSTERING_DOMAIN_NAME
            ),
            "{err:?}"
        );

        // Empty overwriteSchema dropping the newly added clustering column `region` must conflict.
        let drop_region_metadata = make_metadata(
            vec![StructField::nullable("id", DataType::LONG)],
            vec![],
            HashMap::new(),
        )?;
        let overwrite_actions = vec![CommitAction::Metadata(drop_region_metadata)];
        let overwrite_operation = insert_overwrite_op();
        let overwrite_txn = TransactionInfo::try_new(
            &snapshot,
            &overwrite_actions,
            overwrite_operation.read_whole_table(),
        )?;
        let err = ConflictChecker::new(
            &overwrite_txn,
            winning_clustering_update(),
            Some(&overwrite_operation),
        )
        .check_conflicts()
        .err()
        .ok_or_else(|| DeltaError::generic("expected ConcurrentDomainMetadata error"))?;
        assert!(
            matches!(
                err,
                CommitConflictError::ConcurrentDomainMetadata(ref d)
                    if d == CLUSTERING_DOMAIN_NAME
            ),
            "{err:?}"
        );

        // Retrying empty CREATE TABLE after stripping Protocol/Metadata must still conflict with
        // a concurrent delta.clustering update.
        let stripped_create_op = DeltaOperation::Create {
            mode: SaveMode::ErrorIfExists,
            location: "memory:///".to_string(),
            protocol: Box::new(protocol.clone()),
            metadata: Box::new(metadata.clone()),
        };
        let stripped_create_txn =
            TransactionInfo::try_new(&snapshot, &[], stripped_create_op.read_whole_table())?;
        let err = ConflictChecker::new(
            &stripped_create_txn,
            winning_clustering_update(),
            Some(&stripped_create_op),
        )
        .check_conflicts()
        .err()
        .ok_or_else(|| DeltaError::generic("expected ConcurrentDomainMetadata error"))?;
        assert!(
            matches!(
                err,
                CommitConflictError::ConcurrentDomainMetadata(ref d)
                    if d == CLUSTERING_DOMAIN_NAME
            ),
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
        let delete_operation = DeltaOperation::Delete { predicate: None };
        let delete_txn = TransactionInfo::try_new(
            &snapshot,
            &remove_actions,
            delete_operation.read_whole_table(),
        )?;
        ConflictChecker::new(
            &delete_txn,
            winning_clustering_update(),
            Some(&delete_operation),
        )
        .check_conflicts()
        .map_err(|err| DeltaError::Transaction(TransactionError::CommitConflict(err)))?;
        Ok(())
    }

    #[tokio::test]
    async fn overwrite_clustering_update_conflicts_with_concurrent_append() -> DeltaResult<()> {
        let protocol = clustered_protocol();
        let metadata = make_metadata(
            vec![StructField::nullable("id", DataType::INTEGER)],
            vec![],
            HashMap::new(),
        )?;
        let snapshot = snapshot_from_actions(&[
            CommitAction::Protocol(protocol),
            CommitAction::Metadata(metadata),
        ])
        .await?;

        let overwrite_operation = insert_overwrite_op();
        assert!(!overwrite_operation.read_whole_table());

        let overwrite_actions = vec![CommitAction::DomainMetadata(DomainMetadata {
            domain: CLUSTERING_DOMAIN_NAME.to_string(),
            configuration: r#"{"clusteringColumns":[["id"]]}"#.to_string(),
            removed: false,
        })];
        let overwrite_txn = TransactionInfo::try_new(
            &snapshot,
            &overwrite_actions,
            overwrite_operation.read_whole_table(),
        )?;

        let concurrent_append = WinningCommitSummary {
            actions: vec![Action::Add(Add {
                path: "concurrent.parquet".to_string(),
                size: 128,
                modification_time: 1,
                data_change: true,
                ..Default::default()
            })],
            commit_info: Some(crate::spec::CommitInfo {
                is_blind_append: Some(true),
                ..Default::default()
            }),
        };

        let err = ConflictChecker::new(
            &overwrite_txn,
            concurrent_append,
            Some(&overwrite_operation),
        )
        .check_conflicts()
        .err()
        .ok_or_else(|| DeltaError::generic("expected ConcurrentAppend error"))?;
        assert!(
            matches!(err, CommitConflictError::ConcurrentAppend),
            "{err:?}"
        );
        Ok(())
    }

    #[test]
    fn explicit_clustering_domain_rejects_missing_or_ineligible_columns() -> DeltaResult<()> {
        let protocol = clustered_protocol();
        let schema = StructType::try_new(vec![
            StructField::nullable("id", DataType::INTEGER),
            StructField::nullable("flag", DataType::BOOLEAN),
        ])?;
        let metadata = Metadata::try_new(None, None, schema.clone(), vec![], 0, HashMap::new())?;
        let op = DeltaOperation::ClusterBy {
            old_clustering_columns: vec![],
            new_clustering_columns: vec!["missing".to_string()],
        };

        // Missing column
        let missing_actions = vec![CommitAction::DomainMetadata(DomainMetadata {
            domain: CLUSTERING_DOMAIN_NAME.to_string(),
            configuration: r#"{"clusteringColumns":[["missing"]]}"#.to_string(),
            removed: false,
        })];
        assert!(
            plan_clustering_commit(None, &missing_actions, &protocol, &metadata, &schema, &op)
                .is_err()
        );

        // Ineligible type (BOOLEAN)
        let ineligible_actions = vec![CommitAction::DomainMetadata(DomainMetadata {
            domain: CLUSTERING_DOMAIN_NAME.to_string(),
            configuration: r#"{"clusteringColumns":[["flag"]]}"#.to_string(),
            removed: false,
        })];
        assert!(
            plan_clustering_commit(
                None,
                &ineligible_actions,
                &protocol,
                &metadata,
                &schema,
                &op
            )
            .is_err()
        );

        // Valid column succeeds
        let valid_actions = vec![CommitAction::DomainMetadata(DomainMetadata {
            domain: CLUSTERING_DOMAIN_NAME.to_string(),
            configuration: r#"{"clusteringColumns":[["id"]]}"#.to_string(),
            removed: false,
        })];
        assert_eq!(
            plan_clustering_commit(None, &valid_actions, &protocol, &metadata, &schema, &op)?,
            ClusteringCommitPlan::KeepExisting
        );
        Ok(())
    }
}
