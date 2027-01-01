// SPDX-License-Identifier: Apache-2.0

use std::collections::HashSet;
use std::sync::Arc;

use arrow_schema::{DataType, Schema};
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_expr::expressions::{BinaryExpr, CaseExpr, CastExpr, Column, Literal};
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::projection::{ProjectionExec, ProjectionExpr};
use datafusion::prelude::SessionContext;
use datafusion_common::tree_node::{Transformed, TransformedResult, TreeNode};
use datafusion_common::{
    DFSchema, Result as DataFusionResult, ScalarValue, plan_datafusion_err, plan_err,
};
use datafusion_expr::Operator;
use sail_common::utils::string::spark_case_insensitive_name_eq;
use sail_common_datafusion::catalog::TableColumnStatus;
use sail_common_datafusion::column_features::ColumnFeatures;
use sail_plan_backend::kernel::build_physical_cast_by_name;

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
        let target_field = target.field();
        let target_has_struct = datatype_contains_struct(target_field.data_type());
        let (raw_gen, eval_schema) = match context
            .state()
            .create_physical_expr(df_expr.clone(), &df_schema)
        {
            Ok(phys) => (phys, Arc::clone(&cur_schema)),
            Err(orig_err) if !target_has_struct => {
                // Allow dotted references to omitted struct fields in generated expressions by
                // padding missing target struct fields for evaluation while keeping `projected`
                // unpadded for struct-typed generated columns.
                let mut pad_exprs = Vec::with_capacity(cur_schema.fields().len());
                let mut pad_fields = Vec::with_capacity(cur_schema.fields().len());
                let mut any_padded = false;
                for (ci, cf) in cur_schema.fields().iter().enumerate() {
                    let mut col_e: Arc<dyn PhysicalExpr> = Arc::new(Column::new(cf.name(), ci));
                    if let Some(tc) = target_columns.get(ci) {
                        let merged =
                            crate::services::command::write::delta_overwrite::merged_delta_nested_type(
                                cf.data_type(),
                                &tc.data_type,
                                true,
                            );
                        if merged != *cf.data_type() {
                            any_padded = true;
                            col_e = build_physical_cast_by_name(
                                col_e,
                                merged.clone(),
                                false,
                                false,
                                config.ansi_mode,
                                &config.session_timezone,
                            );
                            pad_fields.push(Arc::new(cf.as_ref().clone().with_data_type(merged)));
                            pad_exprs.push(col_e);
                            continue;
                        }
                    }
                    pad_fields.push(Arc::clone(cf));
                    pad_exprs.push(col_e);
                }
                if !any_padded {
                    return Err(orig_err);
                }
                let pad_schema = Arc::new(Schema::new(pad_fields));
                let pad_df_schema = DFSchema::try_from(pad_schema.as_ref().clone())?;
                let pad_phys = context
                    .state()
                    .create_physical_expr(df_expr, &pad_df_schema)?;
                let inlined = inline_column_exprs(pad_phys, &pad_exprs)?;
                (inlined, pad_schema)
            }
            Err(orig_err) => return Err(orig_err),
        };
        let gen_src_field = raw_gen.return_field(cur_schema.as_ref())?;
        let _ = eval_schema;
        if target_has_struct
            && datatype_contains_struct(gen_src_field.data_type())
            && !struct_fields_subset_of_target(gen_src_field.data_type(), target_field.data_type())
        {
            return plan_err!(
                "[DELTA_GENERATED_COLUMNS_EXPR_TYPE_MISMATCH] Generated column `{}` has type {:?}, but its expression has type {:?}",
                target.name,
                target_field.data_type(),
                gen_src_field.data_type()
            );
        }
        let raw_gen_dt = gen_src_field.data_type().clone();
        let gen_expr = if target_has_struct && raw_gen_dt != *target_field.data_type() {
            build_physical_cast_by_name(
                raw_gen,
                target_field.data_type().clone(),
                false,
                false,
                config.ansi_mode,
                &config.session_timezone,
            )
        } else {
            cast_if_needed(
                raw_gen,
                gen_src_field.as_ref(),
                &target_field,
                config.ansi_mode,
                &config.session_timezone,
                cur_schema.as_ref(),
            )?
        };
        let final_col_expr: Arc<dyn PhysicalExpr> = if user_provided_gen_indices.contains(&idx) {
            let mut user_col: Arc<dyn PhysicalExpr> = Arc::new(Column::new(field.name(), idx));
            let user_dt = user_col.data_type(cur_schema.as_ref())?;
            let gen_dt = gen_expr.data_type(cur_schema.as_ref())?;
            if target_has_struct {
                if !struct_field_sets_equal(&user_dt, &raw_gen_dt) {
                    return plan_err!(
                        "[BINARY_OP_DIFF_TYPES] Generated column `{}` supplied type {:?} does not match generated expression type {:?}",
                        target.name,
                        user_dt,
                        raw_gen_dt
                    );
                }
                if user_dt != gen_dt {
                    user_col = build_physical_cast_by_name(
                        user_col,
                        gen_dt.clone(),
                        false,
                        false,
                        config.ansi_mode,
                        &config.session_timezone,
                    );
                }
            } else if user_dt != gen_dt {
                user_col = cast_if_needed(
                    user_col,
                    field.as_ref(),
                    &target_field,
                    config.ansi_mode,
                    &config.session_timezone,
                    cur_schema.as_ref(),
                )?;
            }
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

fn datatype_contains_struct(dt: &DataType) -> bool {
    match dt {
        DataType::Struct(_) => true,
        DataType::List(f)
        | DataType::LargeList(f)
        | DataType::FixedSizeList(f, _)
        | DataType::Map(f, _) => datatype_contains_struct(f.data_type()),
        _ => false,
    }
}

fn struct_fields_subset_of_target(source: &DataType, target: &DataType) -> bool {
    match (source, target) {
        (DataType::Struct(sf), DataType::Struct(tf)) => sf.iter().all(|s| {
            tf.iter()
                .find(|t| spark_case_insensitive_name_eq(s.name(), t.name()))
                .is_some_and(|t| struct_fields_subset_of_target(s.data_type(), t.data_type()))
        }),
        (
            DataType::List(l) | DataType::LargeList(l),
            DataType::List(r) | DataType::LargeList(r),
        )
        | (DataType::Map(l, _), DataType::Map(r, _)) => {
            struct_fields_subset_of_target(l.data_type(), r.data_type())
        }
        _ => true,
    }
}

fn struct_field_sets_equal(left: &DataType, right: &DataType) -> bool {
    match (left, right) {
        (DataType::Struct(lf), DataType::Struct(rf)) => {
            lf.len() == rf.len()
                && lf.iter().all(|l| {
                    rf.iter()
                        .find(|r| spark_case_insensitive_name_eq(l.name(), r.name()))
                        .is_some_and(|r| struct_field_sets_equal(l.data_type(), r.data_type()))
                })
        }
        (
            DataType::List(l) | DataType::LargeList(l),
            DataType::List(r) | DataType::LargeList(r),
        )
        | (DataType::Map(l, _), DataType::Map(r, _)) => {
            struct_field_sets_equal(l.data_type(), r.data_type())
        }
        _ => true,
    }
}

fn inline_column_exprs(
    expr: Arc<dyn PhysicalExpr>,
    replacements: &[Arc<dyn PhysicalExpr>],
) -> DataFusionResult<Arc<dyn PhysicalExpr>> {
    expr.transform_up(|node| {
        if let Some(col) = node.downcast_ref::<Column>()
            && let Some(rep) = replacements.get(col.index())
        {
            return Ok(Transformed::yes(Arc::clone(rep)));
        }
        Ok(Transformed::no(node))
    })
    .data()
}
