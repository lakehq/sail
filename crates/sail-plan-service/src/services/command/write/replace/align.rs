// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use arrow_schema::{Field, Schema};
use datafusion::physical_expr::expressions::Column as PhysicalColumn;
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::projection::{ProjectionExec, ProjectionExpr};
use datafusion_common::tree_node::{Transformed, TreeNode};
use datafusion_common::{Column, DFSchema, Result};
use datafusion_expr::{cast, col};
use sail_common::utils::string::spark_case_insensitive_name_eq;
use sail_common_datafusion::catalog::TableColumnStatus;
use sail_common_datafusion::schema::nullable_query_field;
use sail_common_datafusion::variant::is_variant_storage_field;

use crate::config::StoreAssignmentPolicy;
use crate::services::command::write::replace::cast::{
    cast_struct_positionally, relax_struct_nullability_for_cast, replace_matching_cast,
};
use crate::services::command::write::replace::types::{
    nested_struct_fields_subset, replace_matching_nested_type, requires_nested_struct_cast,
};
use crate::services::command::write::replace::{ReplaceMatchingContext, delta_write_widening};

pub(in crate::services::command::write::replace) fn align_replace_matching_columns(
    ctx: &ReplaceMatchingContext<'_>,
    input: Arc<dyn ExecutionPlan>,
) -> Result<Arc<dyn ExecutionPlan>> {
    let input_schema = input.schema();
    let widening = delta_write_widening(
        ctx.session_ctx,
        ctx.format,
        ctx.table_properties,
        ctx.merge_schema && !ctx.by_name,
    )?;

    // Build a unique-named DFSchema for physical expression lowering.
    let mut unique_fields = Vec::with_capacity(input_schema.fields().len());
    let mut df_col_names = Vec::with_capacity(input_schema.fields().len());
    for (idx, field) in input_schema.fields().iter().enumerate() {
        let cname = format!("__sail_rm_{idx}");
        unique_fields.push(Arc::new(field.as_ref().clone().with_name(&cname)));
        df_col_names.push(cname);
    }
    let unique_arrow_schema = Arc::new(Schema::new_with_metadata(
        unique_fields,
        input_schema.metadata().clone(),
    ));
    let df_schema = DFSchema::try_from(Arc::clone(&unique_arrow_schema))?;

    let mut proj_exprs = Vec::with_capacity(input_schema.fields().len());
    let mut changed = false;

    for (index, field) in input_schema.fields().iter().enumerate() {
        let target = if ctx.by_name {
            ctx.target_columns
                .iter()
                .find(|c| spark_case_insensitive_name_eq(&c.name, field.name()))
        } else {
            ctx.target_columns.get(index)
        };
        let Some(target) = target else {
            proj_exprs.push(ProjectionExpr::new(
                Arc::new(PhysicalColumn::new(field.name(), index)),
                field.name().clone(),
            ));
            continue;
        };
        let is_key = ctx
            .columns
            .iter()
            .any(|name| spark_case_insensitive_name_eq(name, &target.name));
        let target_field = target.field();
        let assigned = replace_matching_nested_type(
            &target_field,
            field.as_ref(),
            ctx.by_name,
            is_key,
            ctx.sql_insert,
            ctx.merge_schema,
            widening.as_deref(),
        )?;

        let mut value = col(Column::from_name(&df_col_names[index]));
        let mut current_type = field.data_type().clone();
        let mut col_changed = false;

        if &assigned != field.data_type() {
            let assigned_field = if is_variant_storage_field(&target_field)
                && is_variant_storage_field(field.as_ref())
            {
                field.as_ref().clone().with_data_type(assigned)
            } else if is_variant_storage_field(&target_field) {
                target_field
                    .clone()
                    .with_name(field.name())
                    .with_data_type(assigned)
            } else {
                Field::new(field.name(), assigned, field.is_nullable())
            };
            let assigned_field = if ctx.config.store_assignment_policy
                == StoreAssignmentPolicy::Legacy
                && assigned_field.data_type().is_nested()
            {
                nullable_query_field(&assigned_field)
            } else {
                assigned_field
            };
            if let Some(converted) =
                replace_matching_cast(ctx, value.clone(), field.as_ref(), &assigned_field)?
            {
                current_type = assigned_field.data_type().clone();
                value = converted;
                col_changed = true;
            } else if field.data_type().is_nested() && !is_variant_storage_field(field.as_ref()) {
                current_type = assigned_field.data_type().clone();
                value = cast_struct_positionally(
                    value,
                    field.data_type(),
                    assigned_field.data_type(),
                    false,
                );
                col_changed = true;
            }
        }

        if ctx.by_name
            && !ctx.merge_schema
            && &current_type != target_field.data_type()
            && !is_variant_storage_field(&target_field)
            && requires_nested_struct_cast(&current_type, target_field.data_type())
            && nested_struct_fields_subset(&current_type, target_field.data_type())
        {
            let cast_target =
                relax_struct_nullability_for_cast(&current_type, target_field.data_type());
            value = cast(value, cast_target);
            col_changed = true;
        }

        if col_changed {
            let phys = ctx.state.create_physical_expr(value, &df_schema)?;
            let phys = phys
                .transform_up(|node| {
                    if let Some(c) = node.downcast_ref::<PhysicalColumn>()
                        && let Some(real_field) = input_schema.fields().get(c.index())
                        && c.name() != real_field.name()
                    {
                        return Ok(Transformed::yes(Arc::new(PhysicalColumn::new(
                            real_field.name(),
                            c.index(),
                        ))));
                    }
                    Ok(Transformed::no(node))
                })?
                .data;
            proj_exprs.push(ProjectionExpr::new(phys, field.name().clone()));
            changed = true;
        } else {
            proj_exprs.push(ProjectionExpr::new(
                Arc::new(PhysicalColumn::new(field.name(), index)),
                field.name().clone(),
            ));
        }
    }

    if !changed {
        return Ok(input);
    }
    Ok(Arc::new(ProjectionExec::try_new(proj_exprs, input)?))
}

pub(in crate::services::command::write::replace) fn extend_replace_matching_schema(
    ctx: &ReplaceMatchingContext<'_>,
    input_schema: &Schema,
) -> Result<Vec<TableColumnStatus>> {
    let mut extended = ctx.target_columns.to_vec();
    let widening = delta_write_widening(ctx.session_ctx, ctx.format, ctx.table_properties, true)?;
    for (index, field) in input_schema.fields().iter().enumerate() {
        let column = if ctx.by_name {
            extended
                .iter_mut()
                .find(|c| spark_case_insensitive_name_eq(&c.name, field.name()))
        } else {
            extended.get_mut(index)
        };
        let Some(column) = column else {
            if ctx.merge_schema {
                extended.push(TableColumnStatus {
                    name: field.name().clone(),
                    data_type: field.data_type().clone(),
                    nullable: field.is_nullable(),
                    comment: None,
                    default: None,
                    generated_always_as: None,
                    identity: None,
                    is_partition: false,
                    is_bucket: false,
                    is_cluster: false,
                    metadata: field
                        .metadata()
                        .iter()
                        .map(|(k, v)| (k.clone(), v.clone()))
                        .collect(),
                });
            }
            continue;
        };
        if (column.data_type.is_nested() && field.data_type().is_nested())
            || widening.as_ref().is_some_and(|delta| {
                delta.supports_type_widening(&column.data_type, field.data_type())
            })
        {
            column.data_type = field.data_type().clone();
        }
    }
    Ok(extended)
}
