// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use datafusion::arrow::datatypes::SchemaRef;
use datafusion::common::tree_node::{TreeNode, TreeNodeRecursion};
use datafusion::common::{Result, ScalarValue, plan_err};
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_expr::expressions::{Column, Literal};
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::projection::ProjectionExec;
use sail_common_datafusion::datasource::{OPERATION_COLUMN, PhysicalSinkMode};

use super::context::PlannerContext;
use super::utils::prepare_delta_writer_input;
use crate::change_data_feed::CHANGE_TYPE_COLUMN;
use crate::physical_plan::{DeltaWriteContext, DeltaWriterExec, DeltaWriterExecOptions};

pub(super) fn tag_change_rows(
    input: Arc<dyn ExecutionPlan>,
    schema: &SchemaRef,
    change_type: &str,
) -> Result<Arc<dyn ExecutionPlan>> {
    let mut expressions = schema
        .fields()
        .iter()
        .map(|field| {
            Ok((
                Arc::new(Column::new(
                    field.name(),
                    input.schema().index_of(field.name())?,
                )) as Arc<dyn PhysicalExpr>,
                field.name().clone(),
            ))
        })
        .collect::<Result<Vec<_>>>()?;
    expressions.push((
        Arc::new(Literal::new(ScalarValue::Utf8(Some(
            change_type.to_string(),
        )))),
        CHANGE_TYPE_COLUMN.to_string(),
    ));
    Ok(Arc::new(ProjectionExec::try_new(expressions, input)?))
}

pub(super) fn tag_row_operation(
    input: Arc<dyn ExecutionPlan>,
    operation: sail_common_datafusion::datasource::RowLevelOperationType,
) -> Result<Arc<dyn ExecutionPlan>> {
    if input.schema().column_with_name(OPERATION_COLUMN).is_some() {
        return plan_err!(
            "row-level target column '{OPERATION_COLUMN}' uses a reserved internal column name"
        );
    }
    let mut expressions = input
        .schema()
        .fields()
        .iter()
        .enumerate()
        .map(|(index, field)| {
            (
                Arc::new(Column::new(field.name(), index)) as Arc<dyn PhysicalExpr>,
                field.name().clone(),
            )
        })
        .collect::<Vec<_>>();
    expressions.push((
        Arc::new(Literal::new(ScalarValue::Int32(Some(operation.as_i32())))),
        OPERATION_COLUMN.to_string(),
    ));
    Ok(Arc::new(ProjectionExec::try_new(expressions, input)?))
}

pub(super) fn build_change_data_writer(
    ctx: &PlannerContext<'_>,
    input: Arc<dyn ExecutionPlan>,
    mut options: DeltaWriterExecOptions,
    write_context: &DeltaWriteContext,
    partition_columns: &[String],
) -> Result<Arc<dyn ExecutionPlan>> {
    validate_change_data_input(&input)?;
    options.change_data = true;
    options.materialized_row_tracking_columns = None;
    options.row_level_command = None;
    let input = prepare_delta_writer_input(input, partition_columns, None)?;
    Ok(Arc::new(DeltaWriterExec::new(
        input,
        ctx.table_url().clone(),
        options,
        ctx.metadata_configuration().clone(),
        partition_columns.to_vec(),
        PhysicalSinkMode::Append,
        true,
        write_context.final_schema_ref()?,
        write_context.clone(),
    )?))
}

pub(super) fn validate_change_data_input(input: &Arc<dyn ExecutionPlan>) -> Result<()> {
    input.apply(|node| {
        node.apply_expressions(&mut |root| {
            root.apply(|expression| {
                if expression.is_volatile_node() {
                    return plan_err!(
                        "Change data feed writes do not support non-deterministic expressions"
                    );
                }
                Ok(TreeNodeRecursion::Continue)
            })
        })?;
        Ok(TreeNodeRecursion::Continue)
    })?;
    Ok(())
}
