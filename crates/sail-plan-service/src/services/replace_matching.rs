// SPDX-License-Identifier: Apache-2.0

use std::collections::HashSet;
use std::sync::Arc;

use arrow_schema::{DataType, Field, FieldRef, Fields, Schema, TimeUnit};
use datafusion::execution::SessionState;
use datafusion::functions::core::expr_ext::FieldAccessor;
use datafusion::functions::expr_fn::{character_length, concat, isnan, lpad, right, to_hex, trunc};
use datafusion::functions::regex::expr_fn::regexp_replace;
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::projection::{ProjectionExec, ProjectionExpr};
use datafusion::prelude::SessionContext;
use datafusion_common::tree_node::{Transformed, TreeNode};
use datafusion_common::{Column, DFSchema, DataFusionError, Result, ScalarValue};
use datafusion_expr::expr::{HigherOrderFunction, Lambda, LambdaVariable};
use datafusion_expr::{
    Expr, HigherOrderUDF, ScalarUDF, bitwise_shift_left, bitwise_shift_right, cast, col, lit,
    try_cast, when,
};
use sail_common::utils::datetime::MICROS_PER_SECOND;
use sail_common::utils::string::{spark_case_insensitive_name_eq, spark_case_insensitive_name_key};
use sail_common_datafusion::catalog::{CatalogPartitionField, TableColumnStatus};
use sail_common_datafusion::datasource::DataSourceRegistry;
use sail_common_datafusion::extension::SessionExtensionAccessor;
use sail_common_datafusion::lakesource::LakeSource;
use sail_common_datafusion::schema::nullable_query_field;
use sail_common_datafusion::session::plan::PlanService;
use sail_common_datafusion::variant::is_variant_storage_field;
use sail_function::scalar::array::array_transform::ArrayTransform;
use sail_function::scalar::conversion::cast_string_to_int32::CastStringToInt32;
use sail_function::scalar::conversion::float_to_decimal::FloatToDecimal;
use sail_function::scalar::conversion::to_string::ToUtf8;
use sail_function::scalar::datetime::date::Date;
use sail_function::scalar::datetime::timestamp::Timestamp;
use sail_function::scalar::datetime::timestamp_cast::{
    cast_timestamp_ltz_to_ntz, cast_timestamp_ntz_to_ltz,
};
use sail_function::scalar::map::map_entries::MapEntries;
use sail_function::scalar::map::map_from::MapFromEntries;
use sail_function::scalar::math::unhex::UnHex;
use sail_function::scalar::r#struct::struct_from_fields::StructFromFields;
use sail_function::scalar::r#struct::struct_rename::StructRename;
use sail_function::scalar::variant::cast_to_variant::CastToVariant;
use sail_function::scalar::variant::variant_get::VariantGet;

use crate::config::{ServicePlanConfig, StoreAssignmentPolicy};

pub(crate) struct ReplaceMatchingContext<'a> {
    pub session_ctx: &'a SessionContext,
    pub state: &'a SessionState,
    pub config: &'a ServicePlanConfig,
    pub target_columns: &'a [TableColumnStatus],
    pub table_properties: &'a [(String, String)],
    pub partition_by: &'a [CatalogPartitionField],
    pub columns: &'a [String],
    pub by_name: bool,
    pub sql_insert: bool,
    pub merge_schema: bool,
}

pub(crate) fn prepare_replace_matching_input(
    ctx: &ReplaceMatchingContext<'_>,
    input: Arc<dyn ExecutionPlan>,
) -> Result<(Arc<dyn ExecutionPlan>, Vec<TableColumnStatus>)> {
    validate_replace_matching(ctx, input.schema().as_ref())?;
    let aligned = align_replace_matching_columns(ctx, input)?;
    let extended = if ctx.merge_schema || delta_type_widening_enabled(ctx.table_properties) {
        extend_replace_matching_schema(ctx, aligned.schema().as_ref())?
    } else {
        ctx.target_columns.to_vec()
    };
    Ok((aligned, extended))
}

pub(crate) fn capture_replace_using_source_keys_aligned(
    columns: &[String],
    original_schema: &Schema,
    resolved_schema: &Schema,
    case_sensitive: bool,
) -> Result<Vec<FieldRef>> {
    let matches =
        |a: &str, b: &str| a == b || (!case_sensitive && spark_case_insensitive_name_eq(a, b));
    let mut source_keys = Vec::new();
    for field in original_schema.fields() {
        if !field.data_type().is_nested() || !columns.iter().any(|key| matches(field.name(), key)) {
            continue;
        }
        if let Some(target) = resolved_schema
            .fields()
            .iter()
            .find(|f| matches(field.name(), f.name()))
        {
            let key_type = replace_matching_nested_type(
                target.as_ref(),
                field.as_ref(),
                true,
                true,
                true,
                false,
                None,
            )?;
            source_keys.push(Arc::new(field.as_ref().clone().with_data_type(key_type)));
        }
    }
    Ok(source_keys)
}

fn delta_type_widening_enabled(properties: &[(String, String)]) -> bool {
    properties.iter().any(|(k, v)| {
        k.eq_ignore_ascii_case("delta.enableTypeWidening") && v.eq_ignore_ascii_case("true")
    })
}

fn delta_write_widening(
    session_ctx: &SessionContext,
    properties: &[(String, String)],
    merge_schema: bool,
) -> Result<Option<Arc<dyn LakeSource>>> {
    if merge_schema && delta_type_widening_enabled(properties) {
        Ok(Some(
            session_ctx
                .extension::<DataSourceRegistry>()?
                .get_lake_source("delta")?,
        ))
    } else {
        Ok(None)
    }
}

fn column_is_partition(col: &TableColumnStatus, partition_by: &[CatalogPartitionField]) -> bool {
    col.is_partition
        || partition_by
            .iter()
            .any(|p| spark_case_insensitive_name_eq(&p.column, &col.name))
}

fn resolve_nested_path_exists(data_type: &DataType, path: &[&str], case_sensitive: bool) -> bool {
    let mut cur = data_type;
    for part in path {
        let DataType::Struct(fields) = cur else {
            return false;
        };
        let found = fields.iter().find(|f| {
            if case_sensitive {
                f.name() == *part
            } else {
                spark_case_insensitive_name_eq(f.name(), part)
            }
        });
        let Some(field) = found else {
            return false;
        };
        cur = field.data_type();
    }
    true
}

fn validate_replace_matching(
    ctx: &ReplaceMatchingContext<'_>,
    input_schema: &Schema,
) -> Result<()> {
    if !ctx.by_name && input_schema.fields().len() < ctx.target_columns.len() {
        return Err(DataFusionError::Plan(
            "[DELTA_INSERT_COLUMN_ARITY_MISMATCH] Not enough data columns for REPLACE USING or REPLACE ON"
                .to_string(),
        ));
    }
    let has_partitions =
        !ctx.partition_by.is_empty() || ctx.target_columns.iter().any(|c| c.is_partition);
    if !ctx.sql_insert && !ctx.by_name && has_partitions && ctx.config.dynamic_partition_overwrite {
        return Err(DataFusionError::Plan(
            "[DELTA_DYNAMIC_PARTITION_OVERWRITE_INCOMPATIBLE_REPLACE_ON_OR_USING] Cannot combine replaceUsing or replaceOn and dynamic partition overwrite"
                .to_string(),
        ));
    }
    let matches = |a: &str, b: &str| {
        a == b || (!ctx.config.case_sensitive && spark_case_insensitive_name_eq(a, b))
    };
    let mut misaligned = Vec::new();
    for key in ctx.columns {
        if !ctx.sql_insert
            && let Some((root, suffix)) = key.split_once('.')
        {
            let path: Vec<&str> = suffix.split('.').collect();
            let table_dt = ctx
                .target_columns
                .iter()
                .find(|c| matches(&c.name, root))
                .map(|c| &c.data_type);
            let query_dt = input_schema
                .fields()
                .iter()
                .find(|f| matches(f.name(), root))
                .map(|f| f.data_type());
            for (relation, dt) in [("table", table_dt), ("query", query_dt)] {
                if let Some(dt) = dt
                    && resolve_nested_path_exists(dt, &path, ctx.config.case_sensitive)
                {
                    continue;
                }
                return Err(DataFusionError::Plan(format!(
                    "[UNRESOLVED_INSERT_REPLACE_USING_COLUMN] Column `{key}` cannot be resolved in {relation}"
                )));
            }
        }
        let Some(target) = ctx
            .target_columns
            .iter()
            .position(|c| matches(&c.name, key))
        else {
            return Err(DataFusionError::Plan(format!(
                "[UNRESOLVED_INSERT_REPLACE_USING_COLUMN] Column `{key}` cannot be resolved in table"
            )));
        };
        let mut sources = input_schema
            .fields()
            .iter()
            .enumerate()
            .filter(|(_, field)| matches(field.name(), key));
        let Some((source, _)) = sources.next() else {
            return Err(DataFusionError::Plan(format!(
                "[UNRESOLVED_INSERT_REPLACE_USING_COLUMN] Column `{key}` cannot be resolved in query"
            )));
        };
        if sources.next().is_some() {
            return Err(DataFusionError::Plan(format!(
                "[AMBIGUOUS_REFERENCE] Reference `{key}` is ambiguous in query"
            )));
        }
        if !is_orderable_field(&ctx.target_columns[target].field()) {
            return Err(DataFusionError::Plan(format!(
                "[DATATYPE_MISMATCH.INVALID_ORDERING_TYPE] REPLACE USING cannot compare column `{key}` of type {}",
                ctx.target_columns[target].data_type
            )));
        }
        if !ctx.by_name && source != target {
            misaligned.push(format!("`{key}`"));
        }
    }
    if !misaligned.is_empty() {
        return Err(DataFusionError::Plan(format!(
            "[INSERT_REPLACE_USING_DISALLOW_MISALIGNED_COLUMNS] Columns {} must have the same ordinal position in the table and source",
            misaligned.join(", ")
        )));
    }
    if ctx.by_name {
        validate_no_duplicate_delta_fields(input_schema.fields())?;
    }
    if !ctx.sql_insert && ctx.by_name {
        let supplied: Vec<&FieldRef> = input_schema
            .fields()
            .iter()
            .filter(|f| !f.data_type().is_null())
            .collect();
        let generated = |c: &TableColumnStatus| {
            c.generated_always_as.is_some() || c.identity.is_some() || c.default.is_some()
        };
        if let Some(column) = ctx
            .target_columns
            .iter()
            .filter(|c| column_is_partition(c, ctx.partition_by))
            .find(|c| {
                !generated(c)
                    && !supplied
                        .iter()
                        .any(|f| spark_case_insensitive_name_eq(f.name(), &c.name))
            })
        {
            return Err(DataFusionError::Plan(format!(
                "[DELTA_PARTITION_COLUMN_NOT_FOUND] Partition column `{}` not found in schema",
                column.name
            )));
        }
        if supplied.is_empty() && !ctx.target_columns.iter().any(generated) {
            return Err(DataFusionError::Plan(
                "Cannot write a schema with an empty group".to_string(),
            ));
        }
        if has_partitions
            && supplied.iter().all(|f| {
                ctx.target_columns.iter().any(|c| {
                    column_is_partition(c, ctx.partition_by)
                        && spark_case_insensitive_name_eq(f.name(), &c.name)
                })
            })
            && !ctx
                .target_columns
                .iter()
                .any(|c| !column_is_partition(c, ctx.partition_by) && generated(c))
        {
            return Err(DataFusionError::Plan(
                "[DELTA_NON_PARTITION_COLUMN_ABSENT.ALL_PARTITION_COLUMNS] Data written into Delta needs to contain at least one non-partitioned column"
                    .to_string(),
            ));
        }
        let widening =
            delta_write_widening(ctx.session_ctx, ctx.table_properties, ctx.merge_schema)?;
        for field in input_schema.fields() {
            if has_untyped_collection_element(field.data_type(), false) {
                return Err(DataFusionError::Plan(format!(
                    "[DELTA_COMPLEX_TYPE_COLUMN_CONTAINS_NULL_TYPE] Found nested NullType in column `{}`",
                    field.name()
                )));
            }
            if let Some(column) = ctx
                .target_columns
                .iter()
                .find(|c| spark_case_insensitive_name_eq(&c.name, field.name()))
                && !compatible_delta_write_type(
                    &column.field(),
                    field.as_ref(),
                    ctx.merge_schema,
                    widening.as_deref(),
                )
            {
                return Err(DataFusionError::Plan(format!(
                    "[DELTA_FAILED_TO_MERGE_FIELDS] Failed to merge fields '{}' and '{}'",
                    column.name,
                    field.name()
                )));
            }
        }
    }
    Ok(())
}

fn align_replace_matching_columns(
    ctx: &ReplaceMatchingContext<'_>,
    input: Arc<dyn ExecutionPlan>,
) -> Result<Arc<dyn ExecutionPlan>> {
    let input_schema = input.schema();
    let widening = delta_write_widening(
        ctx.session_ctx,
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
                Arc::new(datafusion::physical_expr::expressions::Column::new(
                    field.name(),
                    index,
                )),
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
                    if let Some(c) =
                        node.downcast_ref::<datafusion::physical_expr::expressions::Column>()
                        && let Some(real_field) = input_schema.fields().get(c.index())
                        && c.name() != real_field.name()
                    {
                        return Ok(Transformed::yes(Arc::new(
                            datafusion::physical_expr::expressions::Column::new(
                                real_field.name(),
                                c.index(),
                            ),
                        )));
                    }
                    Ok(Transformed::no(node))
                })?
                .data;
            proj_exprs.push(ProjectionExpr::new(phys, field.name().clone()));
            changed = true;
        } else {
            proj_exprs.push(ProjectionExpr::new(
                Arc::new(datafusion::physical_expr::expressions::Column::new(
                    field.name(),
                    index,
                )),
                field.name().clone(),
            ));
        }
    }

    if !changed {
        return Ok(input);
    }
    Ok(Arc::new(ProjectionExec::try_new(proj_exprs, input)?))
}

fn extend_replace_matching_schema(
    ctx: &ReplaceMatchingContext<'_>,
    input_schema: &Schema,
) -> Result<Vec<TableColumnStatus>> {
    let mut extended = ctx.target_columns.to_vec();
    let widening = delta_write_widening(ctx.session_ctx, ctx.table_properties, true)?;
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

fn replace_matching_cast(
    ctx: &ReplaceMatchingContext<'_>,
    value: Expr,
    from_field: &Field,
    to_field: &Field,
) -> Result<Option<Expr>> {
    let (from, to) = (from_field.data_type(), to_field.data_type());
    let from_variant = is_variant_storage_field(from_field);
    let to_variant = is_variant_storage_field(to_field);
    if from_variant && to_variant {
        return Ok(None);
    }
    if from.is_null() || (!from_variant && !to_variant && from == to) {
        return Ok(None);
    }
    let policy = ctx.config.store_assignment_policy;
    let legacy = policy == StoreAssignmentPolicy::Legacy;
    let zone: Arc<str> = Arc::from(ctx.config.session_timezone.as_str());
    let invalid = |kind: &str| {
        DataFusionError::Plan(format!(
            "[DATATYPE_MISMATCH.CAST_{kind}] Cannot cast {from} to {to} for REPLACE USING or REPLACE ON"
        ))
    };
    if to_variant {
        if !can_cast_to_variant(from_field, false) {
            return Err(invalid("WITHOUT_SUGGESTION"));
        }
        if policy == StoreAssignmentPolicy::Strict {
            return Err(DataFusionError::Plan(format!(
                "[CANNOT_UP_CAST_DATATYPE] Cannot up cast {from} to VARIANT"
            )));
        }
        return Ok(Some(
            ScalarUDF::new_from_impl(CastToVariant::new()).call(vec![value]),
        ));
    }
    if from_variant {
        if to.is_nested() {
            return Err(invalid("WITHOUT_SUGGESTION"));
        }
        if policy == StoreAssignmentPolicy::Strict {
            return Err(DataFusionError::Plan(format!(
                "[CANNOT_UP_CAST_DATATYPE] Cannot up cast VARIANT to {to}"
            )));
        }
        let service = ctx.session_ctx.extension::<PlanService>()?;
        let data_type_string = service
            .plan_formatter()
            .data_type_to_simple_string(to)
            .map_err(|e| DataFusionError::Plan(e.to_string()))?;
        return Ok(Some(
            ScalarUDF::new_from_impl(VariantGet::new(legacy, Arc::clone(&zone))).call(vec![
                value,
                lit("$"),
                lit(data_type_string),
            ]),
        ));
    }
    let result = match (from, to) {
        (DataType::Struct(src), DataType::Struct(dst)) => {
            let mut seen = HashSet::with_capacity(src.len());
            let duplicate_names = src.iter().any(|f| !seen.insert(f.name().as_str()));
            let (source, source_names) = if duplicate_names {
                let names = (0..src.len())
                    .map(|index| format!("__sail_cast_{index}"))
                    .collect::<Vec<_>>();
                let renamed_fields = src
                    .iter()
                    .zip(&names)
                    .map(|(field, name)| Arc::new(field.as_ref().clone().with_name(name)))
                    .collect();
                (
                    ScalarUDF::from(StructRename::new(DataType::Struct(renamed_fields)))
                        .call(vec![value.clone()]),
                    names,
                )
            } else {
                (
                    value.clone(),
                    src.iter().map(|f| f.name().clone()).collect(),
                )
            };
            let mut changed = false;
            let mut fields = Vec::with_capacity(src.len());
            for ((s, name), t) in src.iter().zip(source_names).zip(dst) {
                let child = source.clone().field(name);
                let child_source = if from_field.is_nullable() && !s.is_nullable() {
                    Arc::new(s.as_ref().clone().with_nullable(true))
                } else {
                    Arc::clone(s)
                };
                let child = match replace_matching_cast(ctx, child.clone(), &child_source, t)? {
                    Some(converted) => {
                        changed = true;
                        cast(converted, t.data_type().clone())
                    }
                    None if is_variant_storage_field(s) && is_variant_storage_field(t) => {
                        if s.data_type() == t.data_type() {
                            child
                        } else {
                            cast(child, t.data_type().clone())
                        }
                    }
                    None => cast_struct_positionally(child, s.data_type(), t.data_type(), false),
                };
                fields.push(child);
            }
            if !changed {
                return Ok(None);
            }
            let names = dst.iter().map(|f| f.name().clone()).collect();
            let rebuilt = ScalarUDF::from(StructFromFields::new(names)).call(fields);
            let tightened =
                ScalarUDF::from(StructRename::new(to.clone())).call(vec![rebuilt, lit(true)]);
            when(value.is_null(), lit(ScalarValue::try_new_null(to)?))
                .otherwise(cast(tightened, to.clone()))?
        }
        (
            DataType::List(s) | DataType::LargeList(s),
            DataType::List(t) | DataType::LargeList(t),
        ) => {
            let parameter = "__sail_value".to_string();
            let element =
                Expr::LambdaVariable(LambdaVariable::new(parameter.clone(), Some(Arc::clone(s))));
            let Some(body) = replace_matching_cast(ctx, element, s, t)? else {
                return Ok(None);
            };
            let transformed = Expr::HigherOrderFunction(HigherOrderFunction::new(
                Arc::new(HigherOrderUDF::new_from_impl(ArrayTransform::new())),
                vec![value, Expr::Lambda(Lambda::new(vec![parameter], body))],
            ));
            let cast_target = match to {
                DataType::List(t_elem) if !t_elem.is_nullable() => {
                    DataType::List(Arc::new(t_elem.as_ref().clone().with_nullable(true)))
                }
                DataType::LargeList(t_elem) if !t_elem.is_nullable() => {
                    DataType::LargeList(Arc::new(t_elem.as_ref().clone().with_nullable(true)))
                }
                other => other.clone(),
            };
            cast(transformed, cast_target)
        }
        (DataType::Map(s, _), DataType::Map(t, _)) => {
            let entries = ScalarUDF::from(MapEntries::new()).call(vec![value]);
            let s_list = Field::new(
                "entries",
                DataType::List(Arc::clone(s)),
                from_field.is_nullable(),
            );
            let t_list = Field::new(
                "entries",
                DataType::List(Arc::new(t.as_ref().clone().with_nullable(true))),
                to_field.is_nullable(),
            );
            let Some(converted) = replace_matching_cast(ctx, entries, &s_list, &t_list)? else {
                return Ok(None);
            };
            ScalarUDF::from(MapFromEntries::new(
                ctx.config.map_key_dedup_policy_last_win,
            ))
            .call(vec![converted])
        }
        _ if policy == StoreAssignmentPolicy::Strict
            && !strict_store_assignment_compatible(from, to) =>
        {
            return Err(DataFusionError::Plan(format!(
                "[CANNOT_UP_CAST_DATATYPE] Cannot up cast {from} to {to}"
            )));
        }
        (_, DataType::List(_) | DataType::LargeList(_)) => {
            return Err(invalid("WITHOUT_SUGGESTION"));
        }
        (DataType::Date32, _) if legacy && (to.is_numeric() || to == &DataType::Boolean) => {
            lit(ScalarValue::try_new_null(to)?)
        }
        (DataType::Date32, _) if to.is_numeric() => {
            return Err(invalid("WITH_FUNC_SUGGESTION"));
        }
        (_, DataType::Date32) if from.is_numeric() => {
            return Err(invalid(if legacy {
                "WITHOUT_SUGGESTION"
            } else {
                "WITH_FUNC_SUGGESTION"
            }));
        }
        (DataType::Timestamp(_, None), _) if to.is_numeric() => {
            return Err(invalid("WITHOUT_SUGGESTION"));
        }
        (_, DataType::Timestamp(_, None)) if from.is_numeric() => {
            return Err(invalid("WITHOUT_SUGGESTION"));
        }
        (_, DataType::Boolean) if from.is_decimal() => {
            value.not_eq(lit(ScalarValue::new_zero(from)?))
        }
        (DataType::Boolean, _) if to.is_decimal() => {
            let integer = cast(value, DataType::Int8);
            if legacy {
                try_cast(integer, to.clone())
            } else {
                cast(integer, to.clone())
            }
        }
        (DataType::Timestamp(_, Some(_)), DataType::Boolean) if legacy => {
            cast(value, DataType::Int64).not_eq(lit(0_i64))
        }
        (DataType::Boolean, DataType::Timestamp(_, Some(_))) if legacy => {
            cast(cast(value, DataType::Int64), to.clone())
        }
        _ if from.is_signed_integer() && to.is_binary() => {
            if !legacy {
                return Err(invalid("WITH_CONF_SUGGESTION"));
            }
            let width = lit(2 * from.primitive_width().unwrap_or_default() as i64);
            let hex = right(to_hex(value), width.clone());
            ScalarUDF::from(UnHex::new()).call(vec![lpad(vec![hex, width, lit("0")])])
        }
        _ if from.is_numeric() && to.is_binary() => return Err(invalid("WITHOUT_SUGGESTION")),
        (_, DataType::Date32) if from.is_string() => {
            ScalarUDF::from(Date::new(legacy)).call(vec![value])
        }
        (_, DataType::Timestamp(TimeUnit::Microsecond, tz))
            if from.is_numeric() || from.is_string() =>
        {
            ScalarUDF::from(Timestamp::try_new(
                tz.as_ref().map(|_| Arc::clone(&zone)),
                !legacy,
                false,
            )?)
            .call(vec![value])
        }
        (DataType::Date32 | DataType::Timestamp(_, None), DataType::Timestamp(_, Some(_))) => {
            cast_timestamp_ntz_to_ltz(value, &zone, legacy)
        }
        (DataType::Timestamp(_, Some(_)), DataType::Timestamp(_, None)) => {
            cast_timestamp_ltz_to_ntz(value, &zone, legacy)
        }
        (DataType::Timestamp(TimeUnit::Microsecond, Some(_)), _) if to.is_numeric() => {
            let micros = cast(value, DataType::Int64);
            let seconds = if to.is_integer() {
                let negative_remainder = (micros.clone() % lit(MICROS_PER_SECOND)).lt(lit(0_i64));
                micros / lit(MICROS_PER_SECOND) - cast(negative_remainder, DataType::Int64)
            } else if to.is_decimal() {
                cast(micros, DataType::Decimal128(19, 0))
                    * lit(ScalarValue::Decimal128(Some(1), 6, 6))
            } else {
                cast(micros, DataType::Float64) / lit(MICROS_PER_SECOND as f64)
            };
            if legacy {
                try_cast(seconds, to.clone())
            } else {
                cast(seconds, to.clone())
            }
        }
        (DataType::Float32 | DataType::Float64, DataType::Decimal128(p, s)) => {
            ScalarUDF::from(FloatToDecimal::new(*p, *s, legacy)).call(vec![value])
        }
        (DataType::Decimal128(_, scale), _) if legacy && *scale > 6 && to.is_string() => {
            legacy_decimal_string(value, *scale)?
        }
        _ if to.is_string()
            && (from.is_nested()
                || from.is_floating()
                || matches!(from, DataType::Timestamp(_, _))) =>
        {
            ScalarUDF::from(ToUtf8::new().with_timezone(Some(Arc::clone(&zone)))).call(vec![value])
        }
        _ if from.is_string() && to.is_floating() => {
            let value = regexp_replace(value, lit(r"([0-9.])[dDfF]\s*$"), lit("${1}"), None);
            if legacy {
                try_cast(value, to.clone())
            } else {
                cast(value, to.clone())
            }
        }
        (_, DataType::Int8 | DataType::Int16 | DataType::Int32) if legacy && from.is_string() => {
            let integer = ScalarUDF::from(CastStringToInt32::new()).call(vec![value]);
            try_cast(integer, to.clone())
        }
        (_, DataType::Int64) if legacy && from.is_string() => {
            let value = regexp_replace(
                value,
                lit(r"^\s*([+-]?)([0-9]*)\.[0-9]*\s*$"),
                lit("${1}0${2}"),
                None,
            );
            try_cast(value, to.clone())
        }
        _ if legacy && from.is_numeric() && to.is_decimal() => try_cast(value, to.clone()),
        _ if legacy && from.is_string() && (to.is_numeric() || to == &DataType::Boolean) => {
            try_cast(value, to.clone())
        }
        _ if legacy
            && to.is_signed_integer()
            && (from.is_signed_integer() || from.is_floating() || from.is_decimal()) =>
        {
            legacy_integer_assignment(value, from, to)?
        }
        _ => return Ok(None),
    };
    Ok(Some(result))
}

fn legacy_decimal_string(value: Expr, scale: i8) -> Result<Expr> {
    let plain = cast(value, DataType::Utf8);
    let small = plain
        .clone()
        .like(lit("0.000000%"))
        .or(plain.clone().like(lit("-0.000000%")));
    let digits = regexp_replace(plain.clone(), lit(r"^-?0\.0*([0-9]+)$"), lit("$1"), None);
    let exponent = character_length(digits.clone()) - lit(i32::from(scale) + 1);
    let mantissa = regexp_replace(digits, lit(r"^([0-9])([0-9]+)$"), lit("$1.$2"), None);
    let sign = when(plain.clone().like(lit("-%")), lit("-")).otherwise(lit(""))?;
    let scientific = concat(vec![
        sign,
        mantissa,
        lit("E"),
        cast(exponent, DataType::Utf8),
    ]);
    when(small, scientific).otherwise(plain)
}

fn legacy_integer_assignment(value: Expr, from: &DataType, to: &DataType) -> Result<Expr> {
    let integer = if from.is_floating() {
        let (min, max) = if *to == DataType::Int64 {
            (i64::MIN, i64::MAX)
        } else {
            (i64::from(i32::MIN), i64::from(i32::MAX))
        };
        let value = cast(value, DataType::Float64);
        when(isnan(value.clone()), lit(0_i64))
            .when(value.clone().gt_eq(lit(max as f64)), lit(max))
            .when(value.clone().lt_eq(lit(min as f64)), lit(min))
            .otherwise(try_cast(value, DataType::Int64))?
    } else if matches!(from, DataType::Decimal128(p, s) if i16::from(*p) - i16::from(*s) >= 19) {
        let modulus = lit(ScalarValue::Decimal128(Some(1_i128 << 64), 20, 0));
        let whole = cast(trunc(vec![value]), DataType::Decimal128(38, 0));
        let rem = whole % modulus.clone();
        let signed = when(rem.clone().gt(lit(i64::MAX)), rem.clone() - modulus.clone())
            .when(rem.clone().lt(lit(i64::MIN)), rem.clone() + modulus)
            .otherwise(rem)?;
        cast(signed, DataType::Int64)
    } else {
        cast(value, DataType::Int64)
    };
    let shift = match to {
        DataType::Int8 => 56_i64,
        DataType::Int16 => 48,
        DataType::Int32 => 32,
        _ => return Ok(integer),
    };
    let signed = bitwise_shift_right(bitwise_shift_left(integer, lit(shift)), lit(shift));
    Ok(cast(signed, to.clone()))
}

fn replace_matching_nested_type(
    target: &Field,
    source: &Field,
    by_name: bool,
    key: bool,
    cast_keys: bool,
    merge_schema: bool,
    widening: Option<&dyn LakeSource>,
) -> Result<DataType> {
    let (target_type, source_type) = (target.data_type(), source.data_type());
    match (
        is_variant_storage_field(target),
        is_variant_storage_field(source),
    ) {
        (true, true) => return Ok(source_type.clone()),
        (true, false) if !can_cast_to_variant(source, false) => {
            return Err(DataFusionError::Plan(format!(
                "[DATATYPE_MISMATCH.CAST_WITHOUT_SUGGESTION] Cannot cast {source_type} to VARIANT for REPLACE USING or REPLACE ON"
            )));
        }
        (true, false) => return Ok(target_type.clone()),
        (false, true) if target_type.is_nested() => {
            return Err(DataFusionError::Plan(format!(
                "[DATATYPE_MISMATCH.CAST_WITHOUT_SUGGESTION] Cannot cast VARIANT to {target_type} for REPLACE USING or REPLACE ON"
            )));
        }
        (false, true) => return Ok(target_type.clone()),
        (false, false) => {}
    }
    let child = |t: &Field, s: &Field| -> Result<Arc<Field>> {
        let data_type =
            replace_matching_nested_type(t, s, by_name, key, cast_keys, merge_schema, widening)?;
        let nullable = s.is_nullable() || t.is_nullable();
        let field = if is_variant_storage_field(t) != is_variant_storage_field(s) {
            t.clone().with_nullable(nullable).with_data_type(data_type)
        } else {
            s.clone()
                .with_name(t.name())
                .with_nullable(nullable)
                .with_data_type(data_type)
        };
        Ok(Arc::new(field))
    };
    match (target_type, source_type) {
        (DataType::Struct(left), DataType::Struct(right)) => {
            if (!by_name || cast_keys) && right.len() < left.len() {
                return Err(DataFusionError::Plan(
                    "[DELTA_INSERT_COLUMN_ARITY_MISMATCH] Not enough nested fields for REPLACE USING or REPLACE ON"
                        .to_string(),
                ));
            }
            if key && left.len() != right.len() {
                return Err(DataFusionError::Plan(
                    "[DATATYPE_MISMATCH.BINARY_OP_DIFF_TYPES] Cannot compare struct fields by position"
                        .to_string(),
                ));
            }
            let fields = right
                .iter()
                .enumerate()
                .map(|(i, s)| {
                    let t = if by_name {
                        left.iter()
                            .find(|t| spark_case_insensitive_name_eq(t.name(), s.name()))
                    } else {
                        left.get(i)
                    };
                    match t {
                        Some(t) => child(t, s),
                        None if merge_schema && !key => Ok(Arc::new(nullable_query_field(s))),
                        None => Err(DataFusionError::Plan(format!(
                            "[DELTA_METADATA_MISMATCH] Unexpected nested field `{}` for REPLACE USING or REPLACE ON",
                            s.name()
                        ))),
                    }
                })
                .collect::<Result<Vec<_>>>()?;
            if by_name
                && cast_keys
                && left.iter().any(|t| {
                    !right
                        .iter()
                        .any(|s| spark_case_insensitive_name_eq(t.name(), s.name()))
                })
            {
                return Err(DataFusionError::Plan(
                    "[DELTA_INSERT_COLUMN_ARITY_MISMATCH] Not enough nested fields for REPLACE USING or REPLACE ON"
                        .to_string(),
                ));
            }
            if key
                && by_name
                && left.iter().zip(&fields).zip(right).any(|((l, post), pre)| {
                    !spark_case_insensitive_name_eq(l.name(), post.name())
                        && (!same_delta_positional_type(l.data_type(), post.data_type())
                            || (!cast_keys
                                && !same_delta_positional_type(l.data_type(), pre.data_type())))
                })
            {
                return Err(DataFusionError::Plan(
                    "[DATATYPE_MISMATCH.BINARY_OP_DIFF_TYPES] Cannot compare struct fields by position"
                        .to_string(),
                ));
            }
            Ok(DataType::Struct(fields.into()))
        }
        (DataType::List(t) | DataType::LargeList(t), DataType::List(s)) => {
            Ok(DataType::List(child(t, s)?))
        }
        (DataType::List(t) | DataType::LargeList(t), DataType::LargeList(s)) => {
            Ok(DataType::LargeList(child(t, s)?))
        }
        (DataType::Map(t, _), DataType::Map(s, sorted)) => Ok(DataType::Map(child(t, s)?, *sorted)),
        _ if by_name && merge_schema => Ok(source_type.clone()),
        _ if widening
            .is_some_and(|delta| delta.supports_type_widening(target_type, source_type)) =>
        {
            Ok(source_type.clone())
        }
        _ => Ok(target_type.clone()),
    }
}

fn validate_no_duplicate_delta_fields(fields: &Fields) -> Result<()> {
    let mut seen = HashSet::with_capacity(fields.len());
    for field in fields {
        let key = spark_case_insensitive_name_key(field.name());
        if !seen.insert(key) {
            return Err(DataFusionError::Plan(format!(
                "[DELTA_DUPLICATE_COLUMNS_FOUND] Found duplicate column(s) in schema: {}",
                field.name()
            )));
        }
        if !is_variant_storage_field(field) {
            validate_no_duplicate_delta_fields_in_type(field.data_type())?;
        }
    }
    Ok(())
}

fn validate_no_duplicate_delta_fields_in_type(data_type: &DataType) -> Result<()> {
    match data_type {
        DataType::Struct(children) => validate_no_duplicate_delta_fields(children),
        DataType::List(elem)
        | DataType::LargeList(elem)
        | DataType::FixedSizeList(elem, _)
        | DataType::ListView(elem)
        | DataType::LargeListView(elem) => {
            if !is_variant_storage_field(elem) {
                validate_no_duplicate_delta_fields_in_type(elem.data_type())?;
            }
            Ok(())
        }
        DataType::Map(entries, _) => {
            if let DataType::Struct(kv) = entries.data_type() {
                for child in kv {
                    if !is_variant_storage_field(child) {
                        validate_no_duplicate_delta_fields_in_type(child.data_type())?;
                    }
                }
            }
            Ok(())
        }
        DataType::Dictionary(_, value) => validate_no_duplicate_delta_fields_in_type(value),
        _ => Ok(()),
    }
}

fn has_untyped_collection_element(data_type: &DataType, in_collection: bool) -> bool {
    match data_type {
        DataType::Null => in_collection,
        DataType::Struct(fields) => fields
            .iter()
            .any(|field| has_untyped_collection_element(field.data_type(), in_collection)),
        DataType::List(f) | DataType::LargeList(f) | DataType::Map(f, _) => {
            has_untyped_collection_element(f.data_type(), true)
        }
        _ => false,
    }
}

fn compatible_delta_write_type(
    target: &Field,
    source: &Field,
    merge_schema: bool,
    widening: Option<&dyn LakeSource>,
) -> bool {
    let (target_type, source_type) = (target.data_type(), source.data_type());
    match (
        is_variant_storage_field(target),
        is_variant_storage_field(source),
    ) {
        (true, true) => return true,
        (true, false) => return source_type.is_null(),
        (false, true) => return false,
        (false, false) => {}
    }
    match (target_type, source_type) {
        (_, DataType::Null) => true,
        (DataType::Int16 | DataType::Int32, DataType::Int8)
        | (DataType::Int32, DataType::Int16) => true,
        (DataType::Struct(left), DataType::Struct(right)) => right.iter().all(|r| {
            left.iter()
                .find(|l| spark_case_insensitive_name_eq(l.name(), r.name()))
                .map_or(merge_schema, |l| {
                    compatible_delta_write_type(l, r, merge_schema, widening)
                })
        }),
        (
            DataType::List(l) | DataType::LargeList(l),
            DataType::List(r) | DataType::LargeList(r),
        )
        | (DataType::Map(l, _), DataType::Map(r, _)) => {
            compatible_delta_write_type(l, r, merge_schema, widening)
        }
        _ => {
            target_type.equals_datatype(source_type)
                || same_delta_column_type(target_type, source_type)
                || widening
                    .is_some_and(|delta| delta.supports_type_widening(target_type, source_type))
        }
    }
}

fn same_delta_positional_type(expected: &DataType, actual: &DataType) -> bool {
    match (expected, actual) {
        (DataType::Struct(left), DataType::Struct(right)) => {
            left.len() == right.len()
                && left.iter().zip(right).all(|(left, right)| {
                    same_delta_positional_type(left.data_type(), right.data_type())
                })
        }
        (
            DataType::List(left) | DataType::LargeList(left),
            DataType::List(right) | DataType::LargeList(right),
        )
        | (DataType::Map(left, _), DataType::Map(right, _)) => {
            same_delta_positional_type(left.data_type(), right.data_type())
        }
        (
            DataType::Timestamp(left_unit, left_zone),
            DataType::Timestamp(right_unit, right_zone),
        ) => left_unit == right_unit && left_zone.is_some() == right_zone.is_some(),
        (
            DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View,
            DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View,
        ) => true,
        _ => expected == actual,
    }
}

fn same_delta_column_type(expected: &DataType, actual: &DataType) -> bool {
    match (expected, actual) {
        (DataType::Struct(left), DataType::Struct(right)) => {
            left.len() == right.len()
                && left.iter().zip(right).all(|(left, right)| {
                    left.name() == right.name()
                        && same_delta_column_type(left.data_type(), right.data_type())
                })
        }
        (
            DataType::List(left) | DataType::LargeList(left),
            DataType::List(right) | DataType::LargeList(right),
        )
        | (DataType::Map(left, _), DataType::Map(right, _)) => {
            same_delta_column_type(left.data_type(), right.data_type())
        }
        (
            DataType::Timestamp(left_unit, left_zone),
            DataType::Timestamp(right_unit, right_zone),
        ) => left_unit == right_unit && left_zone.is_some() == right_zone.is_some(),
        (
            DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View,
            DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View,
        ) => true,
        _ => expected == actual,
    }
}

fn is_orderable_field(field: &Field) -> bool {
    !is_variant_storage_field(field) && is_orderable(field.data_type())
}

fn is_orderable(data_type: &DataType) -> bool {
    match data_type {
        DataType::Map(_, _) | DataType::Interval(arrow_schema::IntervalUnit::MonthDayNano) => false,
        DataType::List(field)
        | DataType::LargeList(field)
        | DataType::FixedSizeList(field, _)
        | DataType::ListView(field)
        | DataType::LargeListView(field) => is_orderable_field(field),
        DataType::Struct(fields) => fields.iter().all(|field| is_orderable_field(field)),
        DataType::Dictionary(_, value) => is_orderable(value),
        _ => true,
    }
}

fn can_cast_to_variant(field: &Field, in_list: bool) -> bool {
    if is_variant_storage_field(field) {
        return true;
    }
    match field.data_type() {
        DataType::Null => !in_list,
        DataType::Boolean
        | DataType::Int8
        | DataType::Int16
        | DataType::Int32
        | DataType::Int64
        | DataType::UInt8
        | DataType::UInt16
        | DataType::UInt32
        | DataType::UInt64
        | DataType::Float16
        | DataType::Float32
        | DataType::Float64
        | DataType::Decimal128(_, _)
        | DataType::Decimal256(_, _)
        | DataType::Utf8
        | DataType::LargeUtf8
        | DataType::Utf8View
        | DataType::Binary
        | DataType::LargeBinary
        | DataType::BinaryView
        | DataType::FixedSizeBinary(_)
        | DataType::Date32
        | DataType::Date64
        | DataType::Timestamp(_, _)
        | DataType::Time32(_)
        | DataType::Time64(_) => true,
        DataType::List(elem)
        | DataType::LargeList(elem)
        | DataType::FixedSizeList(elem, _)
        | DataType::ListView(elem)
        | DataType::LargeListView(elem) => can_cast_to_variant(elem, true),
        DataType::Dictionary(_, value) => {
            can_cast_to_variant(&Field::new("", value.as_ref().clone(), true), in_list)
        }
        _ => false,
    }
}

fn unique_struct_field_names(data_type: &DataType) -> DataType {
    match data_type {
        DataType::Struct(fields) => {
            let mut seen = HashSet::with_capacity(fields.len());
            let mut out = Vec::with_capacity(fields.len());
            for (idx, f) in fields.iter().enumerate() {
                let child_dt = unique_struct_field_names(f.data_type());
                let name = if seen.insert(f.name().clone()) {
                    f.name().clone()
                } else {
                    format!("__sail_dup_{idx}_{}", f.name())
                };
                out.push(Arc::new(
                    f.as_ref().clone().with_name(name).with_data_type(child_dt),
                ));
            }
            DataType::Struct(out.into())
        }
        DataType::List(f) => DataType::List(Arc::new(
            f.as_ref()
                .clone()
                .with_data_type(unique_struct_field_names(f.data_type())),
        )),
        DataType::LargeList(f) => DataType::LargeList(Arc::new(
            f.as_ref()
                .clone()
                .with_data_type(unique_struct_field_names(f.data_type())),
        )),
        DataType::Map(f, sorted) => DataType::Map(
            Arc::new(
                f.as_ref()
                    .clone()
                    .with_data_type(unique_struct_field_names(f.data_type())),
            ),
            *sorted,
        ),
        other => other.clone(),
    }
}

fn relax_struct_nullability_for_cast(from: &DataType, to: &DataType) -> DataType {
    if sail_common_datafusion::variant::is_marked_variant_storage_type(from)
        && sail_common_datafusion::variant::is_marked_variant_storage_type(to)
    {
        return from.clone();
    }
    match (from, to) {
        (DataType::Struct(src), DataType::Struct(dst)) => {
            let fields = dst
                .iter()
                .map(|t| {
                    if let Some(s) = src.iter().find(|sf| sf.name() == t.name()) {
                        let dt = relax_struct_nullability_for_cast(s.data_type(), t.data_type());
                        let nullable = s.is_nullable() || t.is_nullable();
                        Arc::new(
                            t.as_ref()
                                .clone()
                                .with_data_type(dt)
                                .with_nullable(nullable),
                        )
                    } else {
                        Arc::new(t.as_ref().clone().with_nullable(true))
                    }
                })
                .collect();
            DataType::Struct(fields)
        }
        (DataType::List(s), DataType::List(t)) => {
            let dt = relax_struct_nullability_for_cast(s.data_type(), t.data_type());
            let nullable = s.is_nullable() || t.is_nullable();
            DataType::List(Arc::new(
                t.as_ref()
                    .clone()
                    .with_data_type(dt)
                    .with_nullable(nullable),
            ))
        }
        (DataType::LargeList(s), DataType::LargeList(t)) => {
            let dt = relax_struct_nullability_for_cast(s.data_type(), t.data_type());
            let nullable = s.is_nullable() || t.is_nullable();
            DataType::LargeList(Arc::new(
                t.as_ref()
                    .clone()
                    .with_data_type(dt)
                    .with_nullable(nullable),
            ))
        }
        (DataType::Map(s, sorted), DataType::Map(t, _)) => {
            let dt = relax_struct_nullability_for_cast(s.data_type(), t.data_type());
            DataType::Map(Arc::new(t.as_ref().clone().with_data_type(dt)), *sorted)
        }
        _ => to.clone(),
    }
}

fn build_rename_target_type(from: &DataType, to: &DataType) -> DataType {
    if sail_common_datafusion::variant::is_marked_variant_storage_type(from)
        && sail_common_datafusion::variant::is_marked_variant_storage_type(to)
    {
        return from.clone();
    }
    match (from, to) {
        (DataType::Struct(src), DataType::Struct(dst)) if src.len() == dst.len() => {
            let fields = src
                .iter()
                .zip(dst.iter())
                .map(|(s, t)| {
                    let dt = build_rename_target_type(s.data_type(), t.data_type());
                    Arc::new(s.as_ref().clone().with_name(t.name()).with_data_type(dt))
                })
                .collect();
            DataType::Struct(fields)
        }
        (DataType::List(s), DataType::List(t)) => {
            DataType::List(Arc::new(s.as_ref().clone().with_data_type(
                build_rename_target_type(s.data_type(), t.data_type()),
            )))
        }
        (DataType::LargeList(s), DataType::LargeList(t)) => DataType::LargeList(Arc::new(
            s.as_ref()
                .clone()
                .with_data_type(build_rename_target_type(s.data_type(), t.data_type())),
        )),
        (DataType::Map(s, sorted), DataType::Map(t, _)) => DataType::Map(
            Arc::new(
                s.as_ref()
                    .clone()
                    .with_data_type(build_rename_target_type(s.data_type(), t.data_type())),
            ),
            *sorted,
        ),
        _ => from.clone(),
    }
}

fn cast_struct_positionally(expr: Expr, from: &DataType, to: &DataType, is_try: bool) -> Expr {
    let target = relax_struct_nullability_for_cast(from, &unique_struct_field_names(to));
    let renamed_type = build_rename_target_type(from, &target);
    let prepare_for_cast = &target != to && renamed_type != target;
    let renamed = if &renamed_type != from || prepare_for_cast {
        let arguments = if prepare_for_cast {
            vec![expr, lit(true)]
        } else {
            vec![expr]
        };
        ScalarUDF::new_from_impl(StructRename::new(renamed_type.clone())).call(arguments)
    } else {
        expr
    };
    let converted = if renamed_type == target {
        renamed
    } else if is_try {
        try_cast(renamed, target.clone())
    } else {
        cast(renamed, target.clone())
    };
    if &target != to {
        ScalarUDF::new_from_impl(StructRename::new(to.clone())).call(vec![converted])
    } else {
        converted
    }
}

fn requires_nested_struct_cast(source: &DataType, target: &DataType) -> bool {
    match (source, target) {
        (DataType::Struct(src), DataType::Struct(dst)) => {
            src.len() != dst.len()
                || src.iter().zip(dst.iter()).any(|(s, d)| {
                    s.name() != d.name()
                        || requires_nested_struct_cast(s.data_type(), d.data_type())
                })
        }
        (DataType::List(s), DataType::List(t))
        | (DataType::LargeList(s), DataType::LargeList(t))
        | (DataType::ListView(s), DataType::ListView(t))
        | (DataType::LargeListView(s), DataType::LargeListView(t)) => {
            requires_nested_struct_cast(s.data_type(), t.data_type())
        }
        (DataType::FixedSizeList(s, sn), DataType::FixedSizeList(t, tn)) if sn == tn => {
            requires_nested_struct_cast(s.data_type(), t.data_type())
        }
        (DataType::Map(s, _), DataType::Map(t, _)) => {
            requires_nested_struct_cast(s.data_type(), t.data_type())
        }
        _ => false,
    }
}

fn nested_struct_fields_subset(source: &DataType, target: &DataType) -> bool {
    match (source, target) {
        (DataType::Struct(src), DataType::Struct(dst)) => src.iter().all(|s| {
            dst.iter()
                .find(|d| d.name() == s.name())
                .is_some_and(|d| nested_struct_fields_subset(s.data_type(), d.data_type()))
        }),
        (DataType::List(s), DataType::List(t))
        | (DataType::LargeList(s), DataType::LargeList(t))
        | (DataType::ListView(s), DataType::ListView(t))
        | (DataType::LargeListView(s), DataType::LargeListView(t)) => {
            nested_struct_fields_subset(s.data_type(), t.data_type())
        }
        (DataType::FixedSizeList(s, sn), DataType::FixedSizeList(t, tn)) if sn == tn => {
            nested_struct_fields_subset(s.data_type(), t.data_type())
        }
        (DataType::Map(s, _), DataType::Map(t, _)) => match (s.data_type(), t.data_type()) {
            (DataType::Struct(sf), DataType::Struct(tf)) if sf.len() == 2 && tf.len() == 2 => {
                nested_struct_fields_subset(sf[0].data_type(), tf[0].data_type())
                    && nested_struct_fields_subset(sf[1].data_type(), tf[1].data_type())
            }
            _ => false,
        },
        _ => true,
    }
}

fn strict_store_assignment_compatible(write_type: &DataType, target_type: &DataType) -> bool {
    write_type == target_type
        || decimal_wider_than(target_type, write_type)
        || decimal_tighter_than(write_type, target_type)
        || legal_numeric_precedence(write_type, target_type)
        || (matches!(write_type, DataType::Date32 | DataType::Date64)
            && matches!(target_type, DataType::Timestamp(_, _)))
        || (matches!(write_type, DataType::Timestamp(_, _))
            && matches!(target_type, DataType::Timestamp(_, _)))
        || (!matches!(write_type, DataType::Null)
            && !write_type.is_nested()
            && matches!(
                target_type,
                DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View
            ))
        || (matches!(write_type, DataType::Interval(_))
            && matches!(
                target_type,
                DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View
            ))
        || (matches!(
            write_type,
            DataType::Timestamp(TimeUnit::Microsecond, Some(_))
        ) && matches!(target_type, DataType::Int64))
        || (matches!(write_type, DataType::Int64)
            && matches!(
                target_type,
                DataType::Timestamp(TimeUnit::Microsecond, Some(_))
            ))
        || matches!(
            (write_type, target_type),
            (DataType::Interval(a), DataType::Interval(b)) if a == b
        )
}

fn decimal_parts(data_type: &DataType) -> Option<(u8, i8)> {
    match data_type {
        DataType::Decimal32(p, s)
        | DataType::Decimal64(p, s)
        | DataType::Decimal128(p, s)
        | DataType::Decimal256(p, s) => Some((*p, *s)),
        _ => None,
    }
}

fn integral_decimal_precision(data_type: &DataType) -> Option<u8> {
    match data_type {
        DataType::Int8 | DataType::UInt8 => Some(3),
        DataType::Int16 | DataType::UInt16 => Some(5),
        DataType::Int32 | DataType::UInt32 => Some(10),
        DataType::Int64 | DataType::UInt64 => Some(20),
        _ => None,
    }
}

fn decimal_wider_than(target_type: &DataType, write_type: &DataType) -> bool {
    let Some((tp, ts)) = decimal_parts(target_type) else {
        return false;
    };
    let write_decimal = decimal_parts(write_type)
        .or_else(|| integral_decimal_precision(write_type).map(|p| (p, 0)));
    let Some((wp, ws)) = write_decimal else {
        return false;
    };
    i16::from(tp) - i16::from(ts) >= i16::from(wp) - i16::from(ws) && ts >= ws
}

fn decimal_tighter_than(write_type: &DataType, target_type: &DataType) -> bool {
    let Some((wp, ws)) = decimal_parts(write_type) else {
        return false;
    };
    if let Some((tp, ts)) = decimal_parts(target_type) {
        return i16::from(wp) - i16::from(ws) <= i16::from(tp) - i16::from(ts) && ws <= ts;
    }
    integral_decimal_precision(target_type).is_some_and(|tp| wp < tp && ws == 0)
}

fn legal_numeric_precedence(write_type: &DataType, target_type: &DataType) -> bool {
    let rank = |dt: &DataType| match dt {
        DataType::Int8 => Some(0),
        DataType::Int16 => Some(1),
        DataType::Int32 => Some(2),
        DataType::Int64 => Some(3),
        DataType::Float16 | DataType::Float32 => Some(4),
        DataType::Float64 => Some(5),
        _ => None,
    };
    if let (Some(wr), Some(tr)) = (rank(write_type), rank(target_type)) {
        return wr < tr;
    }
    let ubits = |dt: &DataType| match dt {
        DataType::UInt8 => Some(8),
        DataType::UInt16 => Some(16),
        DataType::UInt32 => Some(32),
        DataType::UInt64 => Some(64),
        _ => None,
    };
    let sbits = |dt: &DataType| match dt {
        DataType::Int8 => Some(8),
        DataType::Int16 => Some(16),
        DataType::Int32 => Some(32),
        DataType::Int64 => Some(64),
        _ => None,
    };
    if let (Some(wu), Some(ts)) = (ubits(write_type), sbits(target_type)) {
        return wu < ts;
    }
    if let (Some(wu), Some(tu)) = (ubits(write_type), ubits(target_type)) {
        return wu < tu;
    }
    false
}
