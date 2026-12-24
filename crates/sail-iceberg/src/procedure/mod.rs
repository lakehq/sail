// SPDX-License-Identifier: Apache-2.0

//! Iceberg system procedures.

use std::sync::Arc;

use async_trait::async_trait;
use datafusion::arrow::array::RecordBatch;
use datafusion::catalog::Session;
use datafusion::common::{DataFusionError, Result, not_impl_err, plan_err};
use datafusion::execution::TaskContext;
use datafusion_expr::{Extension, LogicalPlan};
use sail_common_datafusion::lakeprocedure::{
    LakeProcedureAccess, LakeProcedureCall, LakeProcedureInvocation, LakeProcedurePlan,
    LakeProcedurePlanningTarget, LakeProcedureProvider, LakeProcedureResolution,
};
use sail_common_datafusion::lakerelation::{
    LakeRelationProvider, LakeRelationResolution, LakeRelationWrite,
};

mod add_files;
mod arguments;
mod cherrypick;
mod create_changelog_view;
mod descriptor;
mod expire_snapshots;
mod import_schema;
mod logical;
mod manifest;
mod migration;
mod register_table;
mod register_view;
mod remove_orphan_files;
mod rewrite_data_files;
mod rewrite_manifests;
mod rewrite_position_delete_files;
mod rewrite_sort;
mod rewrite_table_path;
pub(crate) mod snapshot;
pub(crate) mod stats;
pub(crate) mod table;
mod unregister_table;

use arguments::{
    optional_i64, optional_string, required_i64, required_string, required_timestamp_micros,
};
use descriptor::IcebergProcedureType;
pub(crate) use logical::IcebergProcedureNode;
pub(crate) use manifest::read_entries as read_manifest_for_rewrite;
pub use rewrite_data_files::RewriteDataFilesPlan;
use rewrite_data_files::plan_rewrite_data_files;
pub(crate) use rewrite_data_files::{
    RewriteDataFilesRunNode, RewriteDataFilesScanNode, RewriteStatisticsMode,
};
pub(crate) use rewrite_sort::RewriteSort;
use snapshot::{SnapshotOperation, ancestors_output, commit_snapshot_operation};
pub(crate) use stats::IcebergTableStatsNode;
pub use stats::{TableStatsColumnSpec, TableStatsPlan};
use table::{ProcedureTable, load_current_metadata};

use crate::datasource::predicate::Predicate;
use crate::lake_source::IcebergLakeSource;

pub(crate) fn is_fatal_partial_progress_error(error: &DataFusionError) -> bool {
    match error {
        DataFusionError::Internal(_)
        | DataFusionError::NotImplemented(_)
        | DataFusionError::ResourcesExhausted(_) => true,
        DataFusionError::External(source) => {
            source
                .downcast_ref::<sail_common_datafusion::error::CommitStateUnknownError>()
                .is_some()
                || source
                    .downcast_ref::<sail_catalog::error::CatalogError>()
                    .is_some_and(|err| {
                        matches!(
                            err,
                            sail_catalog::error::CatalogError::CommitStateUnknown(_)
                        )
                    })
        }
        DataFusionError::Context(_, inner) => is_fatal_partial_progress_error(inner),
        _ => false,
    }
}

#[async_trait]
impl LakeProcedureProvider for IcebergLakeSource {
    fn resolve_procedure(&self, namespace: &[String], name: &str) -> LakeProcedureResolution {
        if namespace.len() != 1 || !namespace[0].eq_ignore_ascii_case("system") {
            return LakeProcedureResolution::Unrecognized;
        }
        self.get_procedure(name)
    }

    fn get_procedure(&self, name: &str) -> LakeProcedureResolution {
        let Some(procedure_type) = IcebergProcedureType::parse(name) else {
            return LakeProcedureResolution::Unrecognized;
        };
        if let Some(procedure) = procedure_type.descriptor() {
            return LakeProcedureResolution::Supported(procedure);
        }
        LakeProcedureResolution::Unsupported {
            reason: procedure_type.unsupported_reason(),
        }
    }

    fn table_relation_write(&self, procedure: &str, suffix: &str) -> Option<LakeRelationWrite> {
        if IcebergProcedureType::parse(procedure) != Some(IcebergProcedureType::RewriteDataFiles) {
            return None;
        }
        let LakeRelationResolution::Supported(relation) = self.resolve_relation(suffix) else {
            return None;
        };
        Some(relation.write().clone())
    }

    async fn plan_procedure(
        &self,
        session: &dyn Session,
        target: LakeProcedurePlanningTarget,
        call: &LakeProcedureCall,
    ) -> Result<LakeProcedurePlan> {
        let procedure_type = IcebergProcedureType::parse(&call.invocation.procedure.name)
            .ok_or_else(|| {
                datafusion::common::DataFusionError::Plan(format!(
                    "Unknown Iceberg system procedure: {}",
                    call.invocation.procedure.name
                ))
            })?;
        if matches!(procedure_type, IcebergProcedureType::RewriteDataFiles) {
            let LakeProcedurePlanningTarget::Table {
                info, predicates, ..
            } = target
            else {
                return plan_err!("Iceberg system procedures require a table target");
            };
            let (worker_plan, rewrite_plan) =
                plan_rewrite_data_files(session, *info, predicates, call).await?;
            let implementation = LogicalPlan::Extension(Extension {
                node: Arc::new(IcebergProcedureNode::try_new_with_input(
                    call.clone(),
                    worker_plan,
                    Some(rewrite_plan),
                )?),
            });
            return Ok(LakeProcedurePlan::coordinator(implementation));
        }
        if matches!(procedure_type, IcebergProcedureType::ComputeTableStats) {
            let LakeProcedurePlanningTarget::Table { info, .. } = target else {
                return plan_err!("Iceberg system procedures require a table target");
            };
            if let Some((worker_plan, table_stats_plan)) =
                stats::plan_table_stats(session, *info, call).await?
            {
                let implementation = LogicalPlan::Extension(Extension {
                    node: Arc::new(IcebergProcedureNode::try_new_with_table_stats(
                        call.clone(),
                        worker_plan,
                        table_stats_plan,
                    )?),
                });
                return Ok(LakeProcedurePlan::coordinator(implementation));
            }
            let implementation = LogicalPlan::Extension(Extension {
                node: Arc::new(IcebergProcedureNode::try_new(call.clone(), None)?),
            });
            return Ok(LakeProcedurePlan::coordinator(implementation));
        }
        if matches!(
            procedure_type,
            IcebergProcedureType::RewritePositionDeleteFiles
        ) {
            let LakeProcedurePlanningTarget::Table {
                info, predicates, ..
            } = target
            else {
                return plan_err!("Iceberg system procedures require a table target");
            };
            let predicate = rewrite_position_delete_files::plan_predicate(
                session,
                *info,
                predicates,
                &call.invocation,
            )
            .await?;
            let implementation = LogicalPlan::Extension(Extension {
                node: Arc::new(IcebergProcedureNode::try_new_with_predicate(
                    call.clone(),
                    None,
                    predicate,
                )?),
            });
            return Ok(LakeProcedurePlan::coordinator(implementation));
        }
        if let LakeProcedurePlanningTarget::Table {
            input: Some(input), ..
        } = target
        {
            let input = remove_orphan_files::project_file_list(*input)?;
            let implementation = LogicalPlan::Extension(Extension {
                node: Arc::new(IcebergProcedureNode::try_new_with_input(
                    call.clone(),
                    input,
                    None,
                )?),
            });
            return Ok(LakeProcedurePlan::coordinator(implementation));
        }
        let planned_table = match target {
            LakeProcedurePlanningTarget::Table { info, .. } => {
                let table = ProcedureTable::from_source_info(*info).await?;
                match call.invocation.procedure.access {
                    LakeProcedureAccess::MetadataRead => Some(table),
                    LakeProcedureAccess::MetadataCommit => None,
                }
            }
            LakeProcedurePlanningTarget::Catalog { .. }
                if matches!(
                    procedure_type,
                    IcebergProcedureType::Migrate
                        | IcebergProcedureType::Snapshot
                        | IcebergProcedureType::RegisterTable
                        | IcebergProcedureType::RegisterView
                        | IcebergProcedureType::UnregisterTable
                ) =>
            {
                None
            }
            LakeProcedurePlanningTarget::Catalog { .. } => {
                return plan_err!("Iceberg system procedures require a table target");
            }
        };
        let implementation = LogicalPlan::Extension(Extension {
            node: Arc::new(IcebergProcedureNode::try_new(call.clone(), planned_table)?),
        });
        Ok(match (procedure_type, call.invocation.procedure.access) {
            (IcebergProcedureType::CreateChangelogView, _) => {
                LakeProcedurePlan::coordinator(implementation)
            }
            (_, LakeProcedureAccess::MetadataRead) => {
                LakeProcedurePlan::distributed(implementation)
            }
            (_, LakeProcedureAccess::MetadataCommit) => {
                LakeProcedurePlan::coordinator(implementation)
            }
        })
    }
}

pub(crate) async fn execute_catalog_procedure(
    ctx: &Arc<TaskContext>,
    call: &LakeProcedureCall,
) -> Result<RecordBatch> {
    match IcebergProcedureType::parse(&call.invocation.procedure.name) {
        Some(IcebergProcedureType::RegisterTable) => register_table::execute(ctx, call).await,
        Some(IcebergProcedureType::RegisterView) => register_view::execute(ctx, call).await,
        Some(IcebergProcedureType::UnregisterTable) => unregister_table::execute(ctx, call).await,
        Some(IcebergProcedureType::Migrate | IcebergProcedureType::Snapshot) => {
            migration::execute(ctx, call).await
        }
        _ => plan_err!("Expected a catalog-targeted Iceberg procedure"),
    }
}

pub(crate) async fn execute_iceberg_procedure(
    ctx: &TaskContext,
    table: ProcedureTable,
    invocation: LakeProcedureInvocation,
    predicate: Option<Predicate>,
    input: Option<datafusion::execution::SendableRecordBatchStream>,
    table_stats: Option<TableStatsPlan>,
) -> Result<RecordBatch> {
    let ProcedureTable {
        table_location: _,
        table_properties,
        lakehouse_table,
    } = &table;
    let table_url = table.table_url().await?;
    let Some(procedure_type) = IcebergProcedureType::parse(&invocation.procedure.name) else {
        return not_impl_err!(
            "Iceberg system procedure '{}' is not implemented",
            invocation.procedure.name
        );
    };
    match procedure_type {
        IcebergProcedureType::ComputeTableStats => {
            let operation = match (table_stats, input) {
                (Some(plan), Some(stream)) => {
                    let precomputed = stats::table::merge_sketch_stream(&plan, stream).await?;
                    stats::ComputeStats::PrecomputedTable(precomputed)
                }
                (None, None) => stats::ComputeStats::new(procedure_type, &invocation)?,
                _ => {
                    return datafusion_common::internal_err!(
                        "compute_table_stats input and plan must appear together"
                    );
                }
            };
            commit_snapshot_operation(
                ctx,
                &table_url,
                table_properties,
                lakehouse_table.as_ref(),
                operation,
                invocation.procedure.schema(),
            )
            .await
        }
        IcebergProcedureType::ComputePartitionStats => {
            let operation = stats::ComputeStats::new(procedure_type, &invocation)?;
            commit_snapshot_operation(
                ctx,
                &table_url,
                table_properties,
                lakehouse_table.as_ref(),
                operation,
                invocation.procedure.schema(),
            )
            .await
        }
        IcebergProcedureType::AddFiles => {
            let operation = add_files::AddFiles::from_invocation(&invocation)?;
            commit_snapshot_operation(
                ctx,
                &table_url,
                table_properties,
                lakehouse_table.as_ref(),
                operation,
                invocation.procedure.schema(),
            )
            .await
        }
        IcebergProcedureType::CreateChangelogView => {
            create_changelog_view::execute(ctx, &table, &table_url, &invocation).await
        }
        IcebergProcedureType::AncestorsOf => {
            let metadata =
                load_current_metadata(ctx, &table_url, table_properties, lakehouse_table.as_ref())
                    .await?;
            ancestors_output(&metadata, &invocation)
        }
        IcebergProcedureType::CherrypickSnapshot | IcebergProcedureType::PublishChanges => {
            let source = if procedure_type == IcebergProcedureType::CherrypickSnapshot {
                cherrypick::CherryPick::Snapshot(required_i64(&invocation, "snapshot_id")?)
            } else {
                cherrypick::CherryPick::Wap(required_string(&invocation, "wap_id")?)
            };
            commit_snapshot_operation(
                ctx,
                &table_url,
                table_properties,
                lakehouse_table.as_ref(),
                source,
                invocation.procedure.schema(),
            )
            .await
        }
        IcebergProcedureType::RemoveOrphanFiles => {
            remove_orphan_files::execute(ctx, &table, &table_url, &invocation, input).await
        }
        IcebergProcedureType::ExpireSnapshots => {
            let operation = expire_snapshots::ExpireSnapshots::from_invocation(&invocation)?;
            commit_snapshot_operation(
                ctx,
                &table_url,
                table_properties,
                lakehouse_table.as_ref(),
                operation,
                invocation.procedure.schema(),
            )
            .await
        }
        IcebergProcedureType::RewritePositionDeleteFiles => {
            let operation =
                rewrite_position_delete_files::RewritePositionDeleteFiles::from_invocation(
                    &invocation,
                    predicate,
                )?;
            operation
                .execute(
                    ctx,
                    &table_url,
                    table_properties,
                    lakehouse_table.as_ref(),
                    invocation.procedure.schema(),
                )
                .await
        }
        IcebergProcedureType::RewriteManifests => {
            let operation = rewrite_manifests::RewriteManifests::from_invocation(&invocation)?;
            commit_snapshot_operation(
                ctx,
                &table_url,
                table_properties,
                lakehouse_table.as_ref(),
                operation,
                invocation.procedure.schema(),
            )
            .await
        }
        IcebergProcedureType::RollbackToSnapshot => {
            let snapshot_id = required_i64(&invocation, "snapshot_id")?;
            commit_snapshot_operation(
                ctx,
                &table_url,
                table_properties,
                lakehouse_table.as_ref(),
                SnapshotOperation::RollbackToSnapshot(snapshot_id),
                invocation.procedure.schema(),
            )
            .await
        }
        IcebergProcedureType::RollbackToTimestamp => {
            let timestamp_micros = required_timestamp_micros(&invocation, "timestamp")?;
            commit_snapshot_operation(
                ctx,
                &table_url,
                table_properties,
                lakehouse_table.as_ref(),
                SnapshotOperation::RollbackToTimestamp(timestamp_micros.div_euclid(1_000)),
                invocation.procedure.schema(),
            )
            .await
        }
        IcebergProcedureType::SetCurrentSnapshot => {
            let snapshot_id = optional_i64(&invocation, "snapshot_id")?;
            let reference = optional_string(&invocation, "ref")?;
            if snapshot_id.is_some() == reference.is_some() {
                return plan_err!(
                    "Exactly one of snapshot_id or ref must be provided to set_current_snapshot"
                );
            }
            commit_snapshot_operation(
                ctx,
                &table_url,
                table_properties,
                lakehouse_table.as_ref(),
                SnapshotOperation::SetCurrentSnapshot {
                    snapshot_id,
                    reference,
                },
                invocation.procedure.schema(),
            )
            .await
        }
        IcebergProcedureType::FastForward => {
            let branch = required_string(&invocation, "branch")?;
            let to = required_string(&invocation, "to")?;
            commit_snapshot_operation(
                ctx,
                &table_url,
                table_properties,
                lakehouse_table.as_ref(),
                SnapshotOperation::FastForward { branch, to },
                invocation.procedure.schema(),
            )
            .await
        }
        IcebergProcedureType::RewriteTablePath => {
            rewrite_table_path::execute(ctx, &table, &table_url, &invocation).await
        }
        unsupported => not_impl_err!(
            "Iceberg system procedure '{}' is not implemented",
            unsupported.name()
        ),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn recognized_procedures_are_distinct_from_unknown_procedures() {
        let source = IcebergLakeSource;
        let namespace = vec!["system".to_string()];
        assert!(matches!(
            source.resolve_procedure(&namespace, "rollback_to_snapshot"),
            LakeProcedureResolution::Supported(_)
        ));
        assert!(matches!(
            source.resolve_procedure(&namespace, "expire_snapshots"),
            LakeProcedureResolution::Supported(_)
        ));
        assert_eq!(
            source.resolve_procedure(&namespace, "not_an_iceberg_procedure"),
            LakeProcedureResolution::Unrecognized
        );
        assert_eq!(
            source.resolve_procedure(&["maintenance".to_string()], "rollback_to_snapshot"),
            LakeProcedureResolution::Unrecognized
        );
    }

    #[test]
    fn recognizes_all_iceberg_procedure_names_case_insensitively() {
        let names = [
            "rollback_to_snapshot",
            "rollback_to_timestamp",
            "set_current_snapshot",
            "cherrypick_snapshot",
            "rewrite_data_files",
            "rewrite_manifests",
            "remove_orphan_files",
            "expire_snapshots",
            "migrate",
            "snapshot",
            "add_files",
            "ancestors_of",
            "register_table",
            "register_view",
            "unregister_table",
            "publish_changes",
            "create_changelog_view",
            "rewrite_position_delete_files",
            "fast_forward",
            "compute_table_stats",
            "compute_partition_stats",
            "rewrite_table_path",
        ];
        assert_eq!(
            IcebergProcedureType::ALL
                .iter()
                .copied()
                .map(IcebergProcedureType::name)
                .collect::<Vec<_>>(),
            names
        );
        for name in names {
            assert_eq!(
                IcebergProcedureType::parse(&name.to_ascii_uppercase())
                    .map(IcebergProcedureType::name),
                Some(name)
            );
        }
        assert_eq!(IcebergProcedureType::parse("unknown_procedure"), None);
    }

    #[test]
    fn descriptors_are_available_only_for_supported_procedures() {
        let supported = IcebergProcedureType::ALL
            .iter()
            .copied()
            .filter(|procedure_type| procedure_type.descriptor().is_some())
            .map(IcebergProcedureType::name)
            .collect::<Vec<_>>();
        assert_eq!(
            supported,
            [
                "rollback_to_snapshot",
                "rollback_to_timestamp",
                "set_current_snapshot",
                "cherrypick_snapshot",
                "rewrite_data_files",
                "rewrite_manifests",
                "remove_orphan_files",
                "expire_snapshots",
                "migrate",
                "snapshot",
                "add_files",
                "ancestors_of",
                "register_table",
                "register_view",
                "unregister_table",
                "publish_changes",
                "create_changelog_view",
                "rewrite_position_delete_files",
                "fast_forward",
                "compute_table_stats",
                "compute_partition_stats",
                "rewrite_table_path",
            ]
        );
    }
}
