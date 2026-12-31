// SPDX-License-Identifier: Apache-2.0

use std::collections::HashSet;

use arrow_schema::{DataType, Field, FieldRef, Fields, IntervalUnit, Schema};
use datafusion_common::{Result, plan_err};
use sail_common::utils::string::{spark_case_insensitive_name_eq, spark_case_insensitive_name_key};
use sail_common_datafusion::catalog::{CatalogPartitionField, TableColumnStatus};
use sail_common_datafusion::variant::is_variant_storage_field;

use crate::services::command::write::replace::types::compatible_delta_write_type;
use crate::services::command::write::replace::{ReplaceMatchingContext, delta_write_widening};

pub(in crate::services::command::write::replace) fn validate_replace_matching(
    ctx: &ReplaceMatchingContext<'_>,
    input_schema: &Schema,
) -> Result<()> {
    if !ctx.by_name && input_schema.fields().len() < ctx.target_columns.len() {
        return plan_err!(
            "[DELTA_INSERT_COLUMN_ARITY_MISMATCH] Not enough data columns for REPLACE USING or REPLACE ON"
        );
    }
    let has_partitions =
        !ctx.partition_by.is_empty() || ctx.target_columns.iter().any(|c| c.is_partition);
    if !ctx.sql_insert && !ctx.by_name && has_partitions && ctx.config.dynamic_partition_overwrite {
        return plan_err!(
            "[DELTA_DYNAMIC_PARTITION_OVERWRITE_INCOMPATIBLE_REPLACE_ON_OR_USING] Cannot combine replaceUsing or replaceOn and dynamic partition overwrite"
        );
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
                return plan_err!(
                    "[UNRESOLVED_INSERT_REPLACE_USING_COLUMN] Column `{key}` cannot be resolved in {relation}"
                );
            }
        }
        let Some(target) = ctx
            .target_columns
            .iter()
            .position(|c| matches(&c.name, key))
        else {
            return plan_err!(
                "[UNRESOLVED_INSERT_REPLACE_USING_COLUMN] Column `{key}` cannot be resolved in table"
            );
        };
        let mut sources = input_schema
            .fields()
            .iter()
            .enumerate()
            .filter(|(_, field)| matches(field.name(), key));
        let Some((source, _)) = sources.next() else {
            return plan_err!(
                "[UNRESOLVED_INSERT_REPLACE_USING_COLUMN] Column `{key}` cannot be resolved in query"
            );
        };
        if sources.next().is_some() {
            return plan_err!("[AMBIGUOUS_REFERENCE] Reference `{key}` is ambiguous in query");
        }
        if !is_orderable_field(&ctx.target_columns[target].field()) {
            return plan_err!(
                "[DATATYPE_MISMATCH.INVALID_ORDERING_TYPE] REPLACE USING cannot compare column `{key}` of type {}",
                ctx.target_columns[target].data_type
            );
        }
        if !ctx.by_name && source != target {
            misaligned.push(format!("`{key}`"));
        }
    }
    if !misaligned.is_empty() {
        return plan_err!(
            "[INSERT_REPLACE_USING_DISALLOW_MISALIGNED_COLUMNS] Columns {} must have the same ordinal position in the table and source",
            misaligned.join(", ")
        );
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
            return plan_err!(
                "[DELTA_PARTITION_COLUMN_NOT_FOUND] Partition column `{}` not found in schema",
                column.name
            );
        }
        if supplied.is_empty() && !ctx.target_columns.iter().any(generated) {
            return plan_err!("Cannot write a schema with an empty group");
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
            return plan_err!(
                "[DELTA_NON_PARTITION_COLUMN_ABSENT.ALL_PARTITION_COLUMNS] Data written into Delta needs to contain at least one non-partitioned column"
            );
        }
        let widening = delta_write_widening(
            ctx.session_ctx,
            ctx.format,
            ctx.table_properties,
            ctx.merge_schema,
        )?;
        for field in input_schema.fields() {
            if has_untyped_collection_element(field.data_type(), false) {
                return plan_err!(
                    "[DELTA_COMPLEX_TYPE_COLUMN_CONTAINS_NULL_TYPE] Found nested NullType in column `{}`",
                    field.name()
                );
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
                return plan_err!(
                    "[DELTA_FAILED_TO_MERGE_FIELDS] Failed to merge fields '{}' and '{}'",
                    column.name,
                    field.name()
                );
            }
        }
    }
    Ok(())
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

fn is_orderable_field(field: &Field) -> bool {
    !is_variant_storage_field(field) && is_orderable(field.data_type())
}

fn is_orderable(data_type: &DataType) -> bool {
    match data_type {
        DataType::Map(_, _) | DataType::Interval(IntervalUnit::MonthDayNano) => false,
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

fn validate_no_duplicate_delta_fields(fields: &Fields) -> Result<()> {
    let mut seen = HashSet::with_capacity(fields.len());
    for field in fields {
        let key = spark_case_insensitive_name_key(field.name());
        if !seen.insert(key) {
            return plan_err!(
                "[DELTA_DUPLICATE_COLUMNS_FOUND] Found duplicate column(s) in schema: {}",
                field.name()
            );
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

fn column_is_partition(col: &TableColumnStatus, partition_by: &[CatalogPartitionField]) -> bool {
    col.is_partition
        || partition_by
            .iter()
            .any(|p| spark_case_insensitive_name_eq(&p.column, &col.name))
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
