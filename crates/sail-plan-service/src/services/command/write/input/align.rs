// SPDX-License-Identifier: Apache-2.0

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use arrow_schema::{DataType, Field, Schema};
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_expr::expressions::{Column, Literal};
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::projection::{ProjectionExec, ProjectionExpr};
use datafusion::prelude::SessionContext;
use datafusion_common::{Result as DataFusionResult, ScalarValue, plan_datafusion_err, plan_err};
use sail_common::utils::string::spark_case_insensitive_name_eq;
use sail_common_datafusion::catalog::TableColumnStatus;
use sail_common_datafusion::uuid::contains_uuid;
use sail_common_datafusion::variant::is_variant_storage_field;
use sail_physical_plan::identity_generate::{IdentityGenerateColumn, IdentityGenerateExec};
use sail_plan_backend::kernel::build_physical_cast;

use crate::config::ServicePlanConfig;
use crate::services::command::write::input::default::is_column_omittable;
use crate::services::command::write::input::generated::{
    apply_generated_columns_if_needed, eval_omitted_column_physical_expr,
};
use crate::services::command::write::insert::PlannedInsertMode;
use crate::services::command::write::partition::ResolvedInsertPartitions;
use crate::services::command::write::{
    PreAnalyzedWriteMetadata, is_lakehouse_format, lake_write_capabilities,
};

pub(crate) struct InputAlignmentContext<'a> {
    pub context: &'a SessionContext,
    pub config: &'a ServicePlanConfig,
    pub target_columns: &'a [TableColumnStatus],
    pub mode: &'a PlannedInsertMode,
    pub resolved_partitions: &'a ResolvedInsertPartitions,
    pub format: &'a str,
    pub case_sensitive: bool,
    pub ansi_mode: bool,
    pub session_timezone: &'a str,
    pub extra_tail_columns: &'a [(usize, String)],
    pub pre_analyzed: &'a PreAnalyzedWriteMetadata,
}

/// Aligns, renames, and casts streaming input columns to match the target table schema
/// without buffering batches in memory, returning the aligned plan and any omitted identity
/// columns to track on commit.
pub(crate) fn align_input_to_table_columns(
    ctx: &InputAlignmentContext<'_>,
    input: Arc<dyn ExecutionPlan>,
) -> DataFusionResult<(Arc<dyn ExecutionPlan>, Vec<String>)> {
    if ctx.target_columns.is_empty() {
        return Ok((input, Vec::new()));
    }
    let input_schema = input.schema();
    let input_fields = input_schema.fields();
    let names_equal = |left: &str, right: &str| {
        if ctx.case_sensitive {
            left == right
        } else {
            spark_case_insensitive_name_eq(left, right)
        }
    };

    let caps = lake_write_capabilities(ctx.context, ctx.format);
    let is_lake = is_lakehouse_format(ctx.context, ctx.format);
    let allows_positional_omittable = !is_lake || caps.allows_positional_omittable_columns;

    // Map static partition expressions (e.g. `PARTITION (p = 'x')`) by target column index.
    let mut static_partitions: HashMap<usize, Arc<dyn PhysicalExpr>> = HashMap::new();
    let mut static_partition_names: Vec<&str> = Vec::new();
    for (idx, name, scalar) in &ctx.resolved_partitions.static_values {
        static_partition_names.push(name.as_str());
        // Providers such as Delta normalize empty string partition values to NULL on write.
        let write_scalar =
            if caps.empty_string_partition_to_null && scalar.try_as_str() == Some(Some("")) {
                ScalarValue::try_from(scalar.data_type())?
            } else {
                scalar.clone()
            };
        static_partitions.insert(*idx, Arc::new(Literal::new(write_scalar)));
    }

    let mut exprs: Vec<ProjectionExpr> = Vec::with_capacity(ctx.target_columns.len());
    let mut user_gen_exprs: HashMap<usize, Arc<dyn PhysicalExpr>> = HashMap::new();
    let mut identity_columns_to_track: Vec<String> = Vec::new();
    let mut identity_gen_cols: Vec<IdentityGenerateColumn> = Vec::new();
    let mut identity_gen_slot_by_target: HashMap<usize, (usize, String)> = HashMap::new();
    let mut schedule_identity_gen = |target_idx: usize, target: &TableColumnStatus| {
        if let Some(identity) = &target.identity {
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
            true
        } else {
            false
        }
    };
    let check_not_generated_always_identity = |target: &TableColumnStatus| -> DataFusionResult<()> {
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
        Ok(())
    };
    match ctx.mode {
        PlannedInsertMode::InsertByPosition { .. }
        | PlannedInsertMode::ReplaceUsing { by_name: false, .. }
        | PlannedInsertMode::ReplaceOn { by_name: false, .. } => {
            let non_static_indices: Vec<usize> = (0..ctx.target_columns.len())
                .filter(|idx| !static_partitions.contains_key(idx))
                .collect();
            let required_indices: Vec<usize> = non_static_indices
                .iter()
                .copied()
                .filter(|&idx| !is_column_omittable(&ctx.target_columns[idx]))
                .collect();
            let mut input_slot_for_target: Vec<Option<usize>> =
                vec![None; ctx.target_columns.len()];
            if input_fields.len() == non_static_indices.len() {
                for (in_idx, &target_idx) in non_static_indices.iter().enumerate() {
                    check_not_generated_always_identity(&ctx.target_columns[target_idx])?;
                    input_slot_for_target[target_idx] = Some(in_idx);
                }
            } else if allows_positional_omittable && input_fields.len() == required_indices.len() {
                for (in_idx, &target_idx) in required_indices.iter().enumerate() {
                    input_slot_for_target[target_idx] = Some(in_idx);
                }
            } else if allows_positional_omittable
                && input_fields.len() < non_static_indices.len()
                && non_static_indices[input_fields.len()..]
                    .iter()
                    .all(|&idx| is_column_omittable(&ctx.target_columns[idx]))
            {
                for (in_idx, &target_idx) in non_static_indices
                    .iter()
                    .take(input_fields.len())
                    .enumerate()
                {
                    check_not_generated_always_identity(&ctx.target_columns[target_idx])?;
                    input_slot_for_target[target_idx] = Some(in_idx);
                }
            } else if !static_partitions.is_empty() {
                return plan_err!(
                    "INSERT has {} input columns for {} specified target columns",
                    input_fields.len(),
                    non_static_indices.len()
                );
            } else {
                return plan_err!(
                    "input schema for INSERT has {} fields, expected {}",
                    input_fields.len(),
                    non_static_indices.len()
                );
            }
            for (target_idx, target) in ctx.target_columns.iter().enumerate() {
                if !static_partitions.contains_key(&target_idx)
                    && input_slot_for_target[target_idx].is_none()
                {
                    schedule_identity_gen(target_idx, target);
                }
            }
            for (target_idx, target) in ctx.target_columns.iter().enumerate() {
                let expr: Arc<dyn PhysicalExpr> =
                    if let Some(static_expr) = static_partitions.get(&target_idx) {
                        Arc::clone(static_expr)
                    } else if let Some(in_idx) = input_slot_for_target[target_idx] {
                        let src_field = &input_fields[in_idx];
                        let target_field = target.field();
                        let col: Arc<dyn PhysicalExpr> =
                            Arc::new(Column::new(src_field.name(), in_idx));
                        let casted = cast_if_needed_for_format(
                            col,
                            src_field.as_ref(),
                            &target_field,
                            ctx.format,
                            false,
                            ctx.ansi_mode,
                            ctx.session_timezone,
                            input_schema.as_ref(),
                        )?;
                        if target.generated_always_as.is_some() {
                            user_gen_exprs.insert(target_idx, Arc::clone(&casted));
                        }
                        casted
                    } else if let Some((gen_idx, gen_name)) =
                        identity_gen_slot_by_target.get(&target_idx)
                    {
                        Arc::new(Column::new(gen_name, *gen_idx))
                    } else {
                        eval_omitted_column_physical_expr(
                            ctx.context,
                            ctx.config,
                            target,
                            input_schema.as_ref(),
                            ctx.pre_analyzed,
                        )?
                    };
                exprs.push(ProjectionExpr::new(expr, target.name.clone()));
            }
        }
        PlannedInsertMode::InsertByName { .. }
        | PlannedInsertMode::ReplaceUsing { by_name: true, .. }
        | PlannedInsertMode::ReplaceOn { by_name: true, .. } => {
            // Reject duplicate input columns and static partition column overlaps.
            let mut seen_input_names: Vec<&str> = Vec::with_capacity(input_fields.len());
            for field in input_fields {
                if seen_input_names
                    .iter()
                    .any(|prev| names_equal(prev, field.name()))
                {
                    return plan_err!("duplicate column in INSERT input: {}", field.name());
                }
                seen_input_names.push(field.name().as_str());
                if static_partition_names
                    .iter()
                    .any(|p| names_equal(p, field.name()))
                {
                    return plan_err!(
                        "static partition column {} also specified in INSERT input",
                        field.name()
                    );
                }
                if !ctx
                    .target_columns
                    .iter()
                    .any(|target| names_equal(&target.name, field.name()))
                {
                    return plan_err!("column not found in target table: {}", field.name());
                }
            }
            let allow_nullable_omission = caps.allows_nullable_column_omission
                || ((caps.replace_on || caps.replace_using)
                    && matches!(
                        ctx.mode,
                        PlannedInsertMode::ReplaceUsing { by_name: true, .. }
                            | PlannedInsertMode::ReplaceOn { by_name: true, .. }
                    ));
            let has_any_omittable = ctx.target_columns.iter().any(is_column_omittable);
            if !allow_nullable_omission
                && !has_any_omittable
                && input_fields.len() + static_partitions.len() != ctx.target_columns.len()
            {
                return plan_err!(
                    "input schema for INSERT has {} fields, expected {}",
                    input_fields.len() + static_partitions.len(),
                    ctx.target_columns.len()
                );
            }
            for (target_idx, target) in ctx.target_columns.iter().enumerate() {
                if static_partitions.contains_key(&target_idx) {
                    continue;
                }
                let matched = input_fields
                    .iter()
                    .enumerate()
                    .find(|(_, f)| names_equal(f.name(), &target.name));
                if matched.is_none()
                    && (is_column_omittable(target) || (allow_nullable_omission && target.nullable))
                {
                    schedule_identity_gen(target_idx, target);
                }
            }
            for (target_idx, target) in ctx.target_columns.iter().enumerate() {
                if let Some(static_expr) = static_partitions.get(&target_idx) {
                    exprs.push(ProjectionExpr::new(
                        Arc::clone(static_expr),
                        target.name.clone(),
                    ));
                    continue;
                }
                let matched = input_fields
                    .iter()
                    .enumerate()
                    .find(|(_, f)| names_equal(f.name(), &target.name));
                let expr: Arc<dyn PhysicalExpr> = match matched {
                    Some((idx, src_field)) => {
                        check_not_generated_always_identity(target)?;
                        let target_field = target.field();
                        let col: Arc<dyn PhysicalExpr> =
                            Arc::new(Column::new(src_field.name(), idx));
                        let casted = cast_if_needed_for_format(
                            col,
                            src_field.as_ref(),
                            &target_field,
                            ctx.format,
                            true,
                            ctx.ansi_mode,
                            ctx.session_timezone,
                            input_schema.as_ref(),
                        )?;
                        if target.generated_always_as.is_some() {
                            user_gen_exprs.insert(target_idx, Arc::clone(&casted));
                        }
                        casted
                    }
                    None if is_column_omittable(target)
                        || (allow_nullable_omission && target.nullable) =>
                    {
                        if let Some((gen_idx, gen_name)) =
                            identity_gen_slot_by_target.get(&target_idx)
                        {
                            Arc::new(Column::new(gen_name, *gen_idx))
                        } else {
                            eval_omitted_column_physical_expr(
                                ctx.context,
                                ctx.config,
                                target,
                                input_schema.as_ref(),
                                ctx.pre_analyzed,
                            )?
                        }
                    }
                    None => {
                        return plan_err!("missing value for required column: {}", target.name);
                    }
                };
                exprs.push(ProjectionExpr::new(expr, target.name.clone()));
            }
        }
        PlannedInsertMode::InsertByColumns { columns, .. } => {
            if input_fields.len() != columns.len() {
                return plan_err!(
                    "INSERT has {} input columns for {} specified target columns",
                    input_fields.len(),
                    columns.len()
                );
            }
            let mut seen_col_names: Vec<&str> = Vec::with_capacity(columns.len());
            for col in columns {
                let name = col.as_str();
                if seen_col_names.iter().any(|prev| names_equal(prev, name)) {
                    return plan_err!("duplicate column in INSERT column list: {name}");
                }
                seen_col_names.push(name);
                if static_partition_names.iter().any(|p| names_equal(p, name)) {
                    return plan_err!(
                        "static partition column {name} also specified in INSERT input"
                    );
                }
                if !ctx
                    .target_columns
                    .iter()
                    .any(|target| names_equal(&target.name, name))
                {
                    return plan_err!("column not found in target table: {name}");
                }
            }
            for (target_idx, target) in ctx.target_columns.iter().enumerate() {
                if static_partitions.contains_key(&target_idx) {
                    continue;
                }
                let pos = columns
                    .iter()
                    .position(|c| names_equal(c.as_str(), &target.name));
                if pos.is_none() {
                    if !is_column_omittable(target) && !target.nullable {
                        return plan_err!("missing value for required column: {}", target.name);
                    }
                    schedule_identity_gen(target_idx, target);
                }
            }
            for (target_idx, target) in ctx.target_columns.iter().enumerate() {
                if let Some(static_expr) = static_partitions.get(&target_idx) {
                    exprs.push(ProjectionExpr::new(
                        Arc::clone(static_expr),
                        target.name.clone(),
                    ));
                    continue;
                }
                let pos = columns
                    .iter()
                    .position(|c| names_equal(c.as_str(), &target.name));
                let expr: Arc<dyn PhysicalExpr> = match pos {
                    Some(idx) => {
                        check_not_generated_always_identity(target)?;
                        let src_field = &input_fields[idx];
                        let target_field = target.field();
                        let col: Arc<dyn PhysicalExpr> =
                            Arc::new(Column::new(src_field.name(), idx));
                        let casted = cast_if_needed_for_format(
                            col,
                            src_field.as_ref(),
                            &target_field,
                            ctx.format,
                            true,
                            ctx.ansi_mode,
                            ctx.session_timezone,
                            input_schema.as_ref(),
                        )?;
                        if target.generated_always_as.is_some() {
                            user_gen_exprs.insert(target_idx, Arc::clone(&casted));
                        }
                        casted
                    }
                    None => {
                        if let Some((gen_idx, gen_name)) =
                            identity_gen_slot_by_target.get(&target_idx)
                        {
                            Arc::new(Column::new(gen_name, *gen_idx))
                        } else {
                            eval_omitted_column_physical_expr(
                                ctx.context,
                                ctx.config,
                                target,
                                input_schema.as_ref(),
                                ctx.pre_analyzed,
                            )?
                        }
                    }
                };
                exprs.push(ProjectionExpr::new(expr, target.name.clone()));
            }
        }
        PlannedInsertMode::Replace => {
            if input_fields.len() == ctx.target_columns.len() {
                for (idx, target) in ctx.target_columns.iter().enumerate() {
                    let src_field = &input_fields[idx];
                    let target_field = target.field();
                    let col: Arc<dyn PhysicalExpr> = Arc::new(Column::new(src_field.name(), idx));
                    let expr = cast_if_needed(
                        col,
                        src_field.as_ref(),
                        &target_field,
                        ctx.ansi_mode,
                        ctx.session_timezone,
                        input_schema.as_ref(),
                    )?;
                    if target.generated_always_as.is_some() {
                        user_gen_exprs.insert(idx, Arc::clone(&expr));
                    }
                    exprs.push(ProjectionExpr::new(expr, target.name.clone()));
                }
            } else {
                return Ok((input, Vec::new()));
            }
        }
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
    let mut target_fields: Vec<Arc<Field>> = ctx
        .target_columns
        .iter()
        .map(|c| Arc::new(c.field()))
        .collect();
    for (raw_idx, orig_name) in ctx.extra_tail_columns {
        let src_field = &input_fields[*raw_idx];
        exprs.push(ProjectionExpr::new(
            Arc::new(Column::new(src_field.name(), *raw_idx)),
            orig_name.clone(),
        ));
        target_fields.push(Arc::new(
            src_field.as_ref().clone().with_name(orig_name.clone()),
        ));
    }
    let target_meta_schema = Schema::new(target_fields);
    let projected: Arc<dyn ExecutionPlan> = Arc::new(ProjectionExec::try_new_with_schema_metadata(
        exprs,
        proj_input,
        &target_meta_schema,
    )?);
    let final_plan = apply_generated_columns_if_needed(
        ctx.context,
        ctx.config,
        projected,
        ctx.target_columns,
        &user_gen_exprs.keys().copied().collect(),
        &target_meta_schema,
        ctx.pre_analyzed,
    )?;
    Ok((final_plan, identity_columns_to_track))
}

pub(crate) fn normalize_delta_nested_type(
    source: &Field,
    target: &Field,
    by_name: bool,
) -> DataFusionResult<DataType> {
    let from = source.data_type();
    let to = target.data_type();
    if from == to || is_variant_storage_field(source) || is_variant_storage_field(target) {
        return Ok(from.clone());
    }
    let child = |s: &Field, t: &Field| -> DataFusionResult<Arc<Field>> {
        let dt = normalize_delta_nested_type(s, t, by_name)?;
        Ok(Arc::new(s.clone().with_name(t.name()).with_data_type(dt)))
    };
    match (from, to) {
        (DataType::Struct(src), DataType::Struct(dst)) => {
            if !by_name && src.len() != dst.len() {
                return plan_err!(
                    "[DELTA_INSERT_COLUMN_ARITY_MISMATCH] Nested field count mismatch"
                );
            }
            let mut names = HashSet::new();
            let mut fields = Vec::with_capacity(src.len());
            for (i, s) in src.iter().enumerate() {
                let t = if by_name {
                    dst.iter()
                        .find(|t| spark_case_insensitive_name_eq(s.name(), t.name()))
                } else {
                    dst.get(i)
                };
                let Some(t) = t else {
                    fields.push(Arc::clone(s));
                    continue;
                };
                if !names.insert(t.name()) {
                    return plan_err!(
                        "[DELTA_DUPLICATE_COLUMNS_FOUND] Duplicate nested field `{}`",
                        t.name()
                    );
                }
                fields.push(child(s, t)?);
            }
            Ok(DataType::Struct(fields.into()))
        }
        (DataType::List(s), DataType::List(t) | DataType::LargeList(t)) => {
            Ok(DataType::List(child(s, t)?))
        }
        (DataType::LargeList(s), DataType::List(t) | DataType::LargeList(t)) => {
            Ok(DataType::LargeList(child(s, t)?))
        }
        (DataType::Map(s, sorted), DataType::Map(t, _)) => Ok(DataType::Map(child(s, t)?, *sorted)),
        _ => Ok(from.clone()),
    }
}

pub(crate) fn cast_if_needed_for_format(
    mut expr: Arc<dyn PhysicalExpr>,
    src_field: &Field,
    target_field: &Field,
    format: &str,
    by_name: bool,
    ansi_mode: bool,
    session_timezone: &str,
    schema: &Schema,
) -> DataFusionResult<Arc<dyn PhysicalExpr>> {
    if format.eq_ignore_ascii_case("delta") {
        let normalized_dt = normalize_delta_nested_type(src_field, target_field, by_name)?;
        if normalized_dt != *src_field.data_type() {
            let renamed_field = src_field.clone().with_data_type(normalized_dt);
            expr = build_physical_cast(
                expr,
                &renamed_field,
                false,
                ansi_mode,
                session_timezone,
                schema,
            )
            .map_err(|e| plan_datafusion_err!("{e}"))?;
            if by_name && *renamed_field.data_type() != *target_field.data_type() {
                return datafusion::physical_expr::expressions::cast(
                    expr,
                    schema,
                    target_field.data_type().clone(),
                );
            }
            return cast_if_needed(
                expr,
                &renamed_field,
                target_field,
                ansi_mode,
                session_timezone,
                schema,
            );
        }
    }
    cast_if_needed(
        expr,
        src_field,
        target_field,
        ansi_mode,
        session_timezone,
        schema,
    )
}

pub(crate) fn cast_if_needed(
    expr: Arc<dyn PhysicalExpr>,
    src_field: &Field,
    target_field: &Field,
    ansi_mode: bool,
    session_timezone: &str,
    schema: &Schema,
) -> DataFusionResult<Arc<dyn PhysicalExpr>> {
    let source_is_variant = is_variant_storage_field(src_field);
    let target_is_variant = is_variant_storage_field(target_field);
    if source_is_variant && target_is_variant {
        return Ok(expr);
    }
    let needs_variant = source_is_variant != target_is_variant;
    let needs_uuid = contains_uuid(src_field) || contains_uuid(target_field);
    if src_field.data_type() == target_field.data_type() && !needs_uuid && !needs_variant {
        Ok(expr)
    } else {
        build_physical_cast(
            expr,
            target_field,
            false,
            ansi_mode,
            session_timezone,
            schema,
        )
        .map_err(|e| plan_datafusion_err!("{e}"))
    }
}
