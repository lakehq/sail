// SPDX-License-Identifier: Apache-2.0

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use arrow_schema::{Field, Schema};
use datafusion::execution::SessionState;
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_expr::expressions::Column;
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::projection::{ProjectionExec, ProjectionExpr};
use datafusion::prelude::SessionContext;
use datafusion_common::{Result as DataFusionResult, plan_datafusion_err, plan_err};
use sail_common::utils::string::spark_case_insensitive_name_eq;
use sail_common_datafusion::catalog::{CatalogPartitionField, TableColumnStatus};
use sail_common_datafusion::datasource::SinkMode;
use sail_physical_plan::identity_generate::{IdentityGenerateColumn, IdentityGenerateExec};
use sail_plan_backend::kernel::build_physical_cast;

use crate::config::ServicePlanConfig;
use crate::services::command::write::PreAnalyzedWriteMetadata;
use crate::services::command::write::input::align::{
    cast_if_needed_for_format, normalize_delta_nested_type,
};
use crate::services::command::write::input::default::is_column_omittable;
use crate::services::command::write::input::generated::{
    apply_generated_columns_if_needed, eval_omitted_column_physical_expr,
};
use crate::services::command::write::replace::{
    ReplaceMatchingContext, capture_replace_using_source_keys_aligned,
    prepare_replace_matching_input,
};

pub(crate) struct DeltaSelectiveOverwriteContext<'a> {
    pub context: &'a SessionContext,
    pub config: &'a ServicePlanConfig,
    pub state: &'a SessionState,
    pub format: &'a str,
    pub target_columns: &'a [TableColumnStatus],
    pub table_properties: &'a [(String, String)],
    pub partition_by: &'a [CatalogPartitionField],
    pub raw_input_schema: &'a Arc<Schema>,
    pub merge_schema: bool,
    pub replace_on_originals: &'a [(usize, String)],
    pub pre_analyzed: &'a PreAnalyzedWriteMetadata,
}

pub(crate) fn prepare_delta_selective_overwrite_input(
    ctx: &DeltaSelectiveOverwriteContext<'_>,
    input: Arc<dyn ExecutionPlan>,
    sink_mode: &mut SinkMode,
) -> DataFusionResult<Arc<dyn ExecutionPlan>> {
    let (pre_input, effective_cols) = if let SinkMode::OverwriteUsing { columns, .. } = &*sink_mode
    {
        let rm_ctx = ReplaceMatchingContext {
            session_ctx: ctx.context,
            state: ctx.state,
            config: ctx.config,
            format: ctx.format,
            target_columns: ctx.target_columns,
            table_properties: ctx.table_properties,
            partition_by: ctx.partition_by,
            columns,
            by_name: true,
            sql_insert: false,
            merge_schema: ctx.merge_schema,
        };
        prepare_replace_matching_input(&rm_ctx, input)?
    } else {
        (input, ctx.target_columns.to_vec())
    };
    let (aligned, _) = align_delta_save_as_table_input(
        ctx.context,
        ctx.config,
        pre_input,
        &effective_cols,
        ctx.merge_schema,
        true,
        ctx.replace_on_originals,
        ctx.pre_analyzed,
    )?;
    if let SinkMode::OverwriteUsing {
        columns,
        case_sensitive,
        source_keys,
    } = sink_mode
    {
        *source_keys = capture_replace_using_source_keys_aligned(
            columns,
            ctx.raw_input_schema.as_ref(),
            aligned.schema().as_ref(),
            *case_sensitive,
        )?;
    }
    Ok(aligned)
}

pub(crate) fn align_delta_save_as_table_input(
    context: &SessionContext,
    config: &ServicePlanConfig,
    input: Arc<dyn ExecutionPlan>,
    target_columns: &[TableColumnStatus],
    merge_schema: bool,
    has_replace_where: bool,
    extra_tail_columns: &[(usize, String)],
    pre_analyzed: &PreAnalyzedWriteMetadata,
) -> DataFusionResult<(Arc<dyn ExecutionPlan>, Vec<String>)> {
    align_delta_save_as_table_input_with_cast(
        context,
        config,
        input,
        target_columns,
        merge_schema,
        has_replace_where,
        false,
        extra_tail_columns,
        pre_analyzed,
    )
}

#[expect(
    clippy::too_many_arguments,
    reason = "Delta path alignment requires write policy flags and pre-analyzed expressions"
)]
pub(crate) fn align_delta_save_as_table_input_with_cast(
    context: &SessionContext,
    config: &ServicePlanConfig,
    input: Arc<dyn ExecutionPlan>,
    target_columns: &[TableColumnStatus],
    merge_schema: bool,
    has_replace_where: bool,
    cast_to_target: bool,
    extra_tail_columns: &[(usize, String)],
    pre_analyzed: &PreAnalyzedWriteMetadata,
) -> DataFusionResult<(Arc<dyn ExecutionPlan>, Vec<String>)> {
    if target_columns.is_empty() {
        return Ok((input, Vec::new()));
    }
    let input_schema = input.schema();
    let input_fields = input_schema.fields();
    // Delta assigns columns by name case-insensitively even in case-sensitive sessions.
    let names_equal = |left: &str, right: &str| spark_case_insensitive_name_eq(left, right);
    let mut matched_input_indices = HashSet::new();
    let mut matched_slot_by_target: Vec<Option<usize>> = vec![None; target_columns.len()];
    for (target_idx, target) in target_columns.iter().enumerate() {
        let mut matches = input_fields
            .iter()
            .enumerate()
            .filter(|(_, f)| names_equal(f.name(), &target.name));
        if let Some((in_idx, _)) = matches.next() {
            if matches.next().is_some() {
                return plan_err!("ambiguous column for table write: {}", target.name);
            }
            matched_slot_by_target[target_idx] = Some(in_idx);
            matched_input_indices.insert(in_idx);
        }
    }
    let extra_input_indices: Vec<usize> = (0..input_fields.len())
        .filter(|i| !matched_input_indices.contains(i))
        .collect();
    if !extra_input_indices.is_empty() && !merge_schema {
        // Leave schema mismatch handling to Delta when unknown columns appear without mergeSchema,
        // unless `replaceWhere` is active where unknown columns are explicitly rejected.
        if has_replace_where {
            return plan_err!(
                "column not found in target table: {}",
                input_fields[extra_input_indices[0]].name()
            );
        }
        return Ok((input, Vec::new()));
    }

    let mut identity_columns_to_track: Vec<String> = Vec::new();
    let mut identity_gen_cols: Vec<IdentityGenerateColumn> = Vec::new();
    let mut identity_gen_slot_by_target: HashMap<usize, (usize, String)> = HashMap::new();
    let mut user_provided_gen_indices = HashSet::new();

    for (target_idx, target) in target_columns.iter().enumerate() {
        if matched_slot_by_target[target_idx].is_none()
            && let Some(identity) = &target.identity
        {
            let gen_name = format!("__sail_identity_{target_idx}");
            let gen_idx = input_fields.len() + identity_gen_cols.len();
            identity_columns_to_track.push(target.name.clone());
            identity_gen_cols.push(IdentityGenerateColumn {
                output: gen_name.clone(),
                column_name: target.name.clone(),
                mask: None,
                start: identity.start,
                step: identity.step,
                high_water_mark: identity.high_water_mark,
            });
            identity_gen_slot_by_target.insert(target_idx, (gen_idx, gen_name));
        }
    }

    let mut exprs: Vec<ProjectionExpr> =
        Vec::with_capacity(target_columns.len() + extra_input_indices.len());
    let mut out_fields: Vec<Arc<Field>> =
        Vec::with_capacity(target_columns.len() + extra_input_indices.len());
    for (target_idx, target) in target_columns.iter().enumerate() {
        let expr: Arc<dyn PhysicalExpr> = if let Some(in_idx) = matched_slot_by_target[target_idx] {
            if target
                .identity
                .as_ref()
                .is_some_and(|i| !i.allow_explicit_insert)
            {
                return plan_err!(
                    "Providing values for GENERATED ALWAYS AS IDENTITY column `{}` is not supported",
                    target.name
                );
            }
            let src_field = &input_fields[in_idx];
            let target_field = target.field();
            let mut col: Arc<dyn PhysicalExpr> = Arc::new(Column::new(src_field.name(), in_idx));
            if target.generated_always_as.is_some() {
                user_provided_gen_indices.insert(target_idx);
            }
            let normalized_dt = normalize_delta_nested_type(src_field, &target_field, true)?;
            if normalized_dt != *src_field.data_type() {
                let renamed_field = src_field
                    .as_ref()
                    .clone()
                    .with_data_type(normalized_dt.clone());
                col = build_physical_cast(
                    col,
                    &renamed_field,
                    false,
                    config.ansi_mode,
                    &config.session_timezone,
                    input_schema.as_ref(),
                )
                .map_err(|e| plan_datafusion_err!("{e}"))?;
            }
            if normalized_dt == *target_field.data_type() {
                out_fields.push(Arc::new(target_field));
            } else if cast_to_target {
                col = cast_if_needed_for_format(
                    col,
                    &src_field
                        .as_ref()
                        .clone()
                        .with_data_type(normalized_dt.clone()),
                    &target_field,
                    "delta",
                    true,
                    config.ansi_mode,
                    &config.session_timezone,
                    input_schema.as_ref(),
                )?;
                out_fields.push(Arc::new(target_field));
            } else {
                // Do not silently cast type mismatches on saveAsTable. Let Delta validate
                // schema compatibility / reject unsupported type changes.
                out_fields.push(Arc::new(
                    src_field
                        .as_ref()
                        .clone()
                        .with_name(target.name.clone())
                        .with_data_type(normalized_dt),
                ));
            }
            col
        } else if let Some((gen_idx, gen_name)) = identity_gen_slot_by_target.get(&target_idx) {
            out_fields.push(Arc::new(target.field()));
            Arc::new(Column::new(gen_name, *gen_idx))
        } else if has_replace_where || target.nullable || is_column_omittable(target) {
            out_fields.push(Arc::new(target.field()));
            eval_omitted_column_physical_expr(
                context,
                config,
                target,
                input_schema.as_ref(),
                pre_analyzed,
            )?
        } else {
            return Ok((input, Vec::new()));
        };
        exprs.push(ProjectionExpr::new(expr, target.name.clone()));
    }
    for extra_idx in extra_input_indices {
        let f = &input_fields[extra_idx];
        exprs.push(ProjectionExpr::new(
            Arc::new(Column::new(f.name(), extra_idx)),
            f.name().clone(),
        ));
        out_fields.push(Arc::clone(f));
    }
    for (raw_idx, orig_name) in extra_tail_columns {
        let f = &input_fields[*raw_idx];
        exprs.push(ProjectionExpr::new(
            Arc::new(Column::new(f.name(), *raw_idx)),
            orig_name.clone(),
        ));
        out_fields.push(Arc::new(f.as_ref().clone().with_name(orig_name.clone())));
    }

    let proj_input: Arc<dyn ExecutionPlan> = if identity_gen_cols.is_empty() {
        input
    } else {
        Arc::new(IdentityGenerateExec::try_new(
            input,
            identity_gen_cols,
            None,
        )?)
    };
    let out_meta_schema = Schema::new(out_fields);
    let projected: Arc<dyn ExecutionPlan> = Arc::new(ProjectionExec::try_new_with_schema_metadata(
        exprs,
        proj_input,
        &out_meta_schema,
    )?);
    let final_plan = apply_generated_columns_if_needed(
        context,
        config,
        projected,
        target_columns,
        &user_provided_gen_indices,
        &out_meta_schema,
        pre_analyzed,
    )?;
    Ok((final_plan, identity_columns_to_track))
}
