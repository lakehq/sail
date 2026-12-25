// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use async_trait::async_trait;
use datafusion::catalog::Session;
use datafusion::common::Result;
use datafusion::logical_expr::expr_rewriter::unnormalize_cols;
use datafusion::logical_expr::physical_planning_context::PhysicalPlanningContext;
use datafusion::logical_expr::{LogicalPlan, TableScan, UserDefinedLogicalNode};
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_planner::{ExtensionPlanner, PhysicalPlanner};
use sail_logical_plan::merge::MergeCardinalityCheckNode;
use sail_logical_plan::row_level::RowLevelWriteNode;
use sail_physical_plan::merge_cardinality_check::MergeCardinalityCheckExec;

use crate::lake_source::{IcebergWriteNode, plan_iceberg_write};
use crate::logical::{IcebergChangelogTableSource, IcebergTableSource};
use crate::physical::row_level_planner::plan_iceberg_row_level_write;
use crate::physical_plan::{
    IcebergFileTasksExec, IcebergProcedureExec, IcebergRewriteExec, IcebergScanByDataFilesExec,
    IcebergTableStatsExec,
};
use crate::procedure::stats::table::repartition_scan_for_stats;
use crate::procedure::{
    IcebergProcedureNode, IcebergTableStatsNode, RewriteDataFilesRunNode, RewriteDataFilesScanNode,
};

pub struct IcebergPhysicalPlanner;

#[async_trait]
impl ExtensionPlanner for IcebergPhysicalPlanner {
    async fn plan_extension(
        &self,
        planner: &dyn PhysicalPlanner,
        node: &dyn UserDefinedLogicalNode,
        logical_inputs: &[&LogicalPlan],
        physical_inputs: &[Arc<dyn ExecutionPlan>],
        session: &dyn Session,
        _planning_ctx: &PhysicalPlanningContext,
    ) -> Result<Option<Arc<dyn ExecutionPlan>>> {
        if let Some(node) = node.as_any().downcast_ref::<IcebergProcedureNode>() {
            let procedure = match physical_inputs {
                [] => IcebergProcedureExec::try_new_with_predicate(
                    node.call().clone(),
                    node.planned_table().cloned(),
                    node.predicate().cloned(),
                )?,
                [input] => IcebergProcedureExec::try_new_with_input(
                    node.call().clone(),
                    Arc::clone(input),
                    node.rewrite_data_files().cloned(),
                    node.table_stats().cloned(),
                )?,
                _ => {
                    return datafusion_common::internal_err!(
                        "Iceberg procedure expects at most one input"
                    );
                }
            };
            return Ok(Some(Arc::new(procedure)));
        }

        if let Some(node) = node.as_any().downcast_ref::<IcebergTableStatsNode>() {
            let [input] = physical_inputs else {
                return datafusion_common::internal_err!(
                    "IcebergTableStats requires exactly one input"
                );
            };
            let repartitioned = repartition_scan_for_stats(
                Arc::clone(input),
                session.config().target_partitions(),
                session.config_options(),
            )?;
            return Ok(Some(Arc::new(IcebergTableStatsExec::try_new(
                repartitioned,
                node.columns().to_vec(),
            )?)));
        }

        if let Some(node) = node.as_any().downcast_ref::<RewriteDataFilesRunNode>() {
            let [input] = physical_inputs else {
                return datafusion_common::internal_err!(
                    "Iceberg rewrite runner requires one input"
                );
            };
            return Ok(Some(Arc::new(IcebergRewriteExec::try_new_with_progress(
                input.clone(),
                node.assignments.clone(),
                node.group_schema.is_some(),
            )?)));
        }

        if let Some(node) = node.as_any().downcast_ref::<RewriteDataFilesScanNode>() {
            if !physical_inputs.is_empty() {
                return datafusion_common::internal_err!(
                    "IcebergRewriteDataFilesScan does not accept physical inputs"
                );
            }
            let schema = node.arrow_schema();
            let files: Arc<dyn ExecutionPlan> =
                Arc::new(IcebergFileTasksExec::try_new(node.groups().to_vec())?);
            return Ok(Some(Arc::new(
                IcebergScanByDataFilesExec::new(
                    files,
                    node.table_url().to_string(),
                    schema,
                    None,
                    None,
                    None,
                )?
                .preserve_file_groups(),
            )));
        }

        if let Some(node) = node.as_any().downcast_ref::<IcebergWriteNode>() {
            let [logical_input] = logical_inputs else {
                return datafusion_common::internal_err!(
                    "IcebergWriteNode requires exactly one logical input"
                );
            };
            let [physical_input] = physical_inputs else {
                return datafusion_common::internal_err!(
                    "IcebergWriteNode requires exactly one physical input"
                );
            };
            return plan_iceberg_write(
                session,
                logical_input.schema(),
                physical_input.clone(),
                node.options(),
            )
            .await
            .map(Some);
        }

        if let Some(node) = node.as_any().downcast_ref::<MergeCardinalityCheckNode>() {
            let [input] = physical_inputs else {
                return datafusion_common::internal_err!(
                    "MergeCardinalityCheckNode requires exactly one physical input"
                );
            };
            let exec = MergeCardinalityCheckExec::new(
                Arc::clone(input),
                node.target_row_id_col(),
                node.target_present_col(),
                node.source_present_col(),
            )?;
            return Ok(Some(Arc::new(exec)));
        }

        if let Some(node) = node.as_any().downcast_ref::<RowLevelWriteNode>() {
            if !node.target_format().eq_ignore_ascii_case("iceberg") {
                return Ok(None);
            }
            return plan_iceberg_row_level_write(session, planner, node, physical_inputs)
                .await
                .map(Some);
        }

        Ok(None)
    }

    async fn plan_table_scan(
        &self,
        _planner: &dyn PhysicalPlanner,
        scan: &TableScan,
        session: &dyn Session,
        _planning_ctx: &PhysicalPlanningContext,
    ) -> Result<Option<Arc<dyn ExecutionPlan>>> {
        plan_iceberg_table_scan(
            session,
            &scan.source,
            scan.projection.as_deref(),
            &scan.filters,
            scan.fetch,
        )
        .await
    }
}

/// Plans a physical scan for an Iceberg [`TableSource`] directly, without requiring a DataFusion
/// `TableScan` logical node.
pub(crate) async fn plan_iceberg_table_scan(
    session: &dyn Session,
    table_source: &Arc<dyn datafusion::logical_expr::TableSource>,
    projection: Option<&[usize]>,
    filters: &[datafusion_expr::Expr],
    limit: Option<usize>,
) -> Result<Option<Arc<dyn ExecutionPlan>>> {
    if let Some(source) = table_source.downcast_ref::<IcebergChangelogTableSource>() {
        let filters = unnormalize_cols(filters.to_vec());
        let projection = projection.map(<[usize]>::to_vec);
        let plan = source
            .scan()
            .create_physical_plan(session, projection.as_ref(), &filters, limit)
            .await?;
        return Ok(Some(plan));
    }
    let Some(source) = table_source.downcast_ref::<IcebergTableSource>() else {
        return Ok(None);
    };
    let filters = unnormalize_cols(filters.to_vec());
    let projection = projection.map(<[usize]>::to_vec);
    let plan = source
        .scan()
        .create_physical_plan(
            session,
            projection.as_ref(),
            &filters,
            limit,
            source.prepared(&filters, limit),
        )
        .await?;
    Ok(Some(plan))
}
