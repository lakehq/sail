// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use datafusion::catalog::Session;
use datafusion_common::Result;
use datafusion_expr::{Extension, LogicalPlan, LogicalPlanBuilder, col, lit, when};
use sail_common_datafusion::command::CommandOutput;
use sail_common_datafusion::datasource::{
    DeleteInfo, MERGE_FILE_COLUMN, MERGE_ROW_INDEX_COLUMN, OPERATION_COLUMN, RowLevelCommand,
    RowLevelOperationType, RowLevelWriteMode,
};
use sail_logical_plan::row_level::{
    RowLevelWriteNode, rewrite_row_level_target_condition, row_level_expr_contains_subquery,
};

use crate::logical::merge::ensure_merge_metadata_columns;
use crate::logical::row_level::target_write_state;

pub(crate) fn expand_delete_node(session: &dyn Session, info: DeleteInfo) -> Result<LogicalPlan> {
    let (mode, snapshot_id) = target_write_state(&info.target_plan, RowLevelCommand::Delete)?;
    super::row_level::validate_row_level_columns(
        &info.input_schema,
        &info.resolved_target_field_names,
        info.case_sensitive,
    )?;
    let condition = rewrite_row_level_target_condition(
        info.condition,
        &info.input_schema,
        info.target_plan.schema(),
        &info.resolved_target_field_names,
    )?;
    let row_index = super::row_level::update_delete_row_index(
        session,
        &info.target_plan,
        &info.target,
        RowLevelCommand::Delete,
        mode,
    )?;
    let merge_on_read = mode == RowLevelWriteMode::MergeOnRead;
    let target_plan = ensure_merge_metadata_columns(
        info.target_plan.as_ref().clone(),
        MERGE_FILE_COLUMN,
        row_index,
    )?;
    // Prune whole files without filtering rows before assigning their positions.
    let target_plan = super::row_level::select_candidate_files(
        target_plan,
        condition
            .as_ref()
            .map(|predicate| predicate.expr.clone())
            .unwrap_or_else(|| lit(true)),
    )?;
    let mut projection = target_plan
        .schema()
        .fields()
        .iter()
        .zip(&info.resolved_target_field_names)
        .map(|(field, name)| {
            datafusion_expr::Expr::Column(datafusion_common::Column::from_name(field.name()))
                .alias(name)
        })
        .collect::<Vec<_>>();
    projection.push(col(MERGE_FILE_COLUMN));
    projection.extend(
        super::row_level::lineage_columns(&target_plan)?
            .iter()
            .map(|name| col(*name)),
    );
    projection.extend(row_index.map(col));
    if merge_on_read {
        projection.extend(
            [
                crate::row_level_metadata::MERGE_PARTITION_SPEC_ID_COLUMN,
                crate::row_level_metadata::MERGE_FILE_METADATA_COLUMN,
            ]
            .map(col),
        );
    }
    let target_plan = LogicalPlanBuilder::from(target_plan)
        .project(projection)?
        .build()?;
    let write_rows = if mode == RowLevelWriteMode::CopyOnWrite {
        let predicate = condition
            .as_ref()
            .map(|condition| condition.expr.clone())
            .unwrap_or_else(|| lit(true));
        let mut projections = target_plan
            .schema()
            .columns()
            .into_iter()
            .map(datafusion_expr::Expr::Column)
            .collect::<Vec<_>>();
        let rows = if row_level_expr_contains_subquery(&predicate)? {
            let mut copy_projection = projections.clone();
            projections.push(lit(RowLevelOperationType::Delete.as_i32()).alias(OPERATION_COLUMN));
            copy_projection.push(lit(RowLevelOperationType::Copy.as_i32()).alias(OPERATION_COLUMN));
            let deleted = LogicalPlanBuilder::from(target_plan.clone())
                .filter(predicate.clone())?
                .project(projections)?
                .build()?;
            let copied = LogicalPlanBuilder::from(target_plan.clone())
                .filter(predicate.is_not_true())?
                .project(copy_projection)?
                .build()?;
            LogicalPlanBuilder::from(deleted).union(copied)?.build()?
        } else {
            projections.push(
                when(predicate, lit(RowLevelOperationType::Delete.as_i32()))
                    .otherwise(lit(RowLevelOperationType::Copy.as_i32()))?
                    .alias(OPERATION_COLUMN),
            );
            LogicalPlanBuilder::from(target_plan.clone())
                .project(projections)?
                .build()?
        };
        super::row_level::select_copy_on_write_rows(rows)?
    } else {
        let predicate = condition
            .as_ref()
            .map(|condition| condition.expr.clone())
            .unwrap_or_else(|| lit(true));
        let rows = LogicalPlanBuilder::from(target_plan.clone())
            .filter(predicate)?
            .build()?;
        // Pure merge-on-read DELETE never writes data files or row lineage; project only the
        // file/position/partition metadata needed to emit position deletes or deletion vectors so
        // projection pushdown prunes all non-predicate data columns from the Parquet scan.
        let delete_columns = [
            MERGE_FILE_COLUMN,
            MERGE_ROW_INDEX_COLUMN,
            crate::row_level_metadata::MERGE_PARTITION_SPEC_ID_COLUMN,
            crate::row_level_metadata::MERGE_FILE_METADATA_COLUMN,
        ];
        let mut projection = delete_columns
            .iter()
            .map(|name| {
                let column = rows
                    .schema()
                    .columns()
                    .into_iter()
                    .find(|column| column.name() == *name)
                    .ok_or_else(|| {
                        datafusion_common::internal_datafusion_err!(
                            "Iceberg merge-on-read DELETE missing metadata column '{name}'"
                        )
                    })?;
                Ok(datafusion_expr::Expr::Column(column))
            })
            .collect::<Result<Vec<_>>>()?;
        projection.push(lit(RowLevelOperationType::Delete.as_i32()).alias(OPERATION_COLUMN));
        LogicalPlanBuilder::from(rows)
            .project(projection)?
            .build()?
    };
    let node = RowLevelWriteNode::new_delete(
        Arc::new(target_plan),
        mode,
        super::row_level::write_effects(write_rows),
        condition,
        info.target,
    )
    .with_output(CommandOutput::Empty)
    .with_expected_snapshot_id(Some(snapshot_id));
    Ok(LogicalPlan::Extension(Extension {
        node: Arc::new(node),
    }))
}
