// SPDX-License-Identifier: Apache-2.0

use std::collections::HashSet;
use std::sync::Arc;

use arrow_schema::Schema;
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_expr::expressions::{BinaryExpr, CaseExpr, CastExpr, Column, Literal};
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::projection::{ProjectionExec, ProjectionExpr};
use datafusion::prelude::SessionContext;
use datafusion_common::{DFSchema, Result as DataFusionResult, ScalarValue, plan_datafusion_err};
use datafusion_expr::Operator;
use sail_common_datafusion::catalog::TableColumnStatus;
use sail_common_datafusion::column_features::ColumnFeatures;

use crate::config::ServicePlanConfig;
use crate::services::command::write::PreAnalyzedWriteMetadata;
use crate::services::command::write::constraint::build_raise_error_expr;
use crate::services::command::write::input::align::cast_if_needed;

pub(crate) fn eval_omitted_column_physical_expr(
    context: &SessionContext,
    config: &ServicePlanConfig,
    target: &TableColumnStatus,
    input_schema: &Schema,
    pre_analyzed: &PreAnalyzedWriteMetadata,
) -> DataFusionResult<Arc<dyn PhysicalExpr>> {
    if let Some(default_val) =
        ColumnFeatures::from_metadata_map(&target.metadata).current_default_value()?
    {
        return Ok(Arc::new(Literal::new(default_val)));
    }
    if target.default.is_some() {
        let df_expr = pre_analyzed
            .default_expressions
            .get(&target.name)
            .cloned()
            .ok_or_else(|| {
                plan_datafusion_err!(
                    "missing pre-analyzed DEFAULT expression for column `{}`",
                    target.name
                )
            })?;
        let df_schema = DFSchema::try_from(input_schema.clone())?;
        let phys = context.state().create_physical_expr(df_expr, &df_schema)?;
        let src_field = phys.return_field(input_schema)?;
        let target_field = target.field();
        return cast_if_needed(
            phys,
            src_field.as_ref(),
            &target_field,
            config.ansi_mode,
            &config.session_timezone,
            input_schema,
        );
    }
    let null_val = ScalarValue::try_from(&target.data_type)?;
    Ok(Arc::new(Literal::new(null_val)))
}

pub(crate) fn apply_generated_columns_if_needed(
    context: &SessionContext,
    config: &ServicePlanConfig,
    projected: Arc<dyn ExecutionPlan>,
    target_columns: &[TableColumnStatus],
    user_provided_gen_indices: &HashSet<usize>,
    target_meta_schema: &Schema,
    pre_analyzed: &PreAnalyzedWriteMetadata,
) -> DataFusionResult<Arc<dyn ExecutionPlan>> {
    if !target_columns
        .iter()
        .any(|c| c.generated_always_as.is_some())
    {
        return Ok(projected);
    }
    let cur_schema = projected.schema();
    let df_schema = DFSchema::try_from(cur_schema.as_ref().clone())?;
    let mut final_exprs: Vec<ProjectionExpr> = Vec::with_capacity(cur_schema.fields().len());
    for (idx, field) in cur_schema.fields().iter().enumerate() {
        let Some(target) = target_columns.get(idx) else {
            final_exprs.push(ProjectionExpr::new(
                Arc::new(Column::new(field.name(), idx)),
                field.name().clone(),
            ));
            continue;
        };
        let Some(gen_sql) = target.generated_always_as.as_deref() else {
            final_exprs.push(ProjectionExpr::new(
                Arc::new(Column::new(field.name(), idx)),
                field.name().clone(),
            ));
            continue;
        };
        let df_expr = pre_analyzed
            .generated_expressions
            .get(&target.name)
            .cloned()
            .ok_or_else(|| {
                plan_datafusion_err!(
                    "missing pre-analyzed generation expression for column `{}`",
                    target.name
                )
            })?;
        let raw_gen = context.state().create_physical_expr(df_expr, &df_schema)?;
        let gen_src_field = raw_gen.return_field(cur_schema.as_ref())?;
        let target_field = target.field();
        let gen_expr = cast_if_needed(
            raw_gen,
            gen_src_field.as_ref(),
            &target_field,
            config.ansi_mode,
            &config.session_timezone,
            cur_schema.as_ref(),
        )?;
        let final_col_expr: Arc<dyn PhysicalExpr> = if user_provided_gen_indices.contains(&idx) {
            let user_col: Arc<dyn PhysicalExpr> = Arc::new(Column::new(field.name(), idx));
            let matches_expr: Arc<dyn PhysicalExpr> = Arc::new(BinaryExpr::new(
                user_col,
                Operator::IsNotDistinctFrom,
                Arc::clone(&gen_expr),
            ));
            let msg = format!(
                "[DELTA_GENERATED_COLUMNS_VALUE_MISMATCH] Generated column `{}` value does not match generation expression `{}`",
                target.name, gen_sql
            );
            let raise_df = build_raise_error_expr(&msg);
            let raise_call = context.state().create_physical_expr(raise_df, &df_schema)?;
            let raise_cast: Arc<dyn PhysicalExpr> =
                Arc::new(CastExpr::new(raise_call, target.data_type.clone(), None));
            Arc::new(CaseExpr::try_new(
                None,
                vec![(matches_expr, gen_expr)],
                Some(raise_cast),
            )?)
        } else {
            gen_expr
        };
        final_exprs.push(ProjectionExpr::new(final_col_expr, target.name.clone()));
    }
    Ok(Arc::new(ProjectionExec::try_new_with_schema_metadata(
        final_exprs,
        projected,
        target_meta_schema,
    )?))
}
