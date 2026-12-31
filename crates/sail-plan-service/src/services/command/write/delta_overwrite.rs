// SPDX-License-Identifier: Apache-2.0

use std::collections::HashMap;
use std::sync::Arc;

use arrow_schema::{DataType, Field, Schema};
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_expr::expressions::Column;
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::projection::{ProjectionExec, ProjectionExpr};
use datafusion::prelude::SessionContext;
use datafusion_common::DataFusionError;
use sail_common::utils::string::{spark_case_insensitive_name_eq, spark_case_insensitive_name_key};
use sail_common_datafusion::catalog::TableColumnStatus;
use sail_common_datafusion::datasource::{
    DataSourceRegistry, DeltaCheckConstraintExpr, DeltaConstraintViolation,
};
use sail_common_datafusion::error::WriteValidationError;
use sail_common_datafusion::extension::SessionExtensionAccessor;
use sail_common_datafusion::lakesource::LakeSource;
use sail_common_datafusion::variant::is_variant_storage_field;
use sail_plan_backend::kernel::build_physical_cast_by_name;
use sail_sql_analyzer::parser::{SqlExprOutline, parse_sql_expr_outline};

use crate::config::ServicePlanConfig;
use crate::services::command::write::insert::normalize::find_option_ci;

pub(crate) fn has_delta_txn_retry_options(options: &[(String, String)]) -> bool {
    find_option_ci(options, &["txnAppId"]).is_some()
        && find_option_ci(options, &["txnVersion"]).is_some()
}

pub(crate) fn datafusion_err_to_retry_validation_error(
    err: DataFusionError,
) -> Result<WriteValidationError, DataFusionError> {
    match err {
        DataFusionError::Plan(msg) => Ok(WriteValidationError::Analysis(msg)),
        DataFusionError::Configuration(msg) => Ok(WriteValidationError::InvalidArgument(msg)),
        other => Err(other),
    }
}

pub(crate) fn delta_overwrite_field(field: &Field) -> datafusion_common::Result<Option<Field>> {
    match field.data_type() {
        DataType::Null => Ok(None),
        DataType::Struct(fields) => {
            let mut children = Vec::new();
            for child in fields {
                if let Some(child) = delta_overwrite_field(child)? {
                    children.push(child);
                }
            }
            if children.is_empty() {
                return Err(DataFusionError::Plan(
                    "Cannot write a schema with an empty group".to_string(),
                ));
            }
            Ok(Some(
                field
                    .clone()
                    .with_data_type(DataType::Struct(children.into())),
            ))
        }
        _ => Ok(Some(field.clone())),
    }
}

fn has_untyped_collection_element(data_type: &DataType, in_collection: bool) -> bool {
    match data_type {
        DataType::Null => in_collection,
        DataType::Struct(fields) => fields
            .iter()
            .any(|field| has_untyped_collection_element(field.data_type(), in_collection)),
        DataType::List(f)
        | DataType::LargeList(f)
        | DataType::FixedSizeList(f, _)
        | DataType::Map(f, _) => has_untyped_collection_element(f.data_type(), true),
        _ => false,
    }
}

pub(crate) fn validate_delta_v1_overwrite_columns(
    input_schema: &Schema,
    columns: &[TableColumnStatus],
    properties: &[(String, String)],
) -> datafusion_common::Result<()> {
    let defaults_enabled = properties.iter().any(|(k, v)| {
        k.eq_ignore_ascii_case("delta.feature.allowColumnDefaults")
            && v.eq_ignore_ascii_case("supported")
    });
    for field in input_schema.fields() {
        let _ = delta_overwrite_field(field)?;
    }
    let supplied: Vec<&arrow_schema::FieldRef> = input_schema
        .fields()
        .iter()
        .filter(|f| !f.data_type().is_null())
        .collect();
    let dropped_nulls = supplied.len() != input_schema.fields().len();
    let is_computed = |c: &TableColumnStatus| {
        (c.generated_always_as.is_some()
            || c.identity.is_some()
            || (defaults_enabled && c.default.is_some()))
            && (!dropped_nulls
                || !input_schema
                    .fields()
                    .iter()
                    .any(|f| spark_case_insensitive_name_eq(f.name(), &c.name)))
    };
    if let Some(column) = columns.iter().filter(|c| c.is_partition).find(|c| {
        !is_computed(c)
            && !supplied
                .iter()
                .any(|f| spark_case_insensitive_name_eq(f.name(), &c.name))
    }) {
        return Err(DataFusionError::Plan(format!(
            "[DELTA_PARTITION_COLUMN_NOT_FOUND] Partition column `{}` not found in schema",
            column.name
        )));
    }
    if supplied.is_empty() && !columns.iter().any(is_computed) {
        return Err(DataFusionError::Plan(
            "Cannot write a schema with an empty group".to_string(),
        ));
    }
    if columns.iter().any(|c| c.is_partition)
        && supplied.iter().all(|f| {
            columns
                .iter()
                .any(|c| c.is_partition && spark_case_insensitive_name_eq(f.name(), &c.name))
        })
        && !columns.iter().any(|c| !c.is_partition && is_computed(c))
    {
        let reason = if dropped_nulls {
            "NULL_TYPE_COLUMNS_DROPPED"
        } else {
            "ALL_PARTITION_COLUMNS"
        };
        return Err(DataFusionError::Plan(format!(
            "[DELTA_NON_PARTITION_COLUMN_ABSENT.{reason}] Data written into Delta needs to contain at least one non-partitioned column"
        )));
    }
    for field in input_schema.fields() {
        if has_untyped_collection_element(field.data_type(), false) {
            return Err(DataFusionError::Plan(format!(
                "[DELTA_COMPLEX_TYPE_COLUMN_CONTAINS_NULL_TYPE] Found nested NullType in column `{}`",
                field.name()
            )));
        }
    }
    Ok(())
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

fn delta_changed_field_paths(
    stored: &DataType,
    supplied: &DataType,
    path: &[String],
    changes: &mut Vec<Vec<String>>,
) {
    let mut descend = |name: &str, left: &Field, right: &Field| {
        let mut nested = path.to_vec();
        nested.push(name.to_string());
        delta_changed_field_paths(left.data_type(), right.data_type(), &nested, changes);
    };
    match (stored, supplied) {
        (DataType::Struct(left), DataType::Struct(right)) => {
            for field in left {
                if let Some(other) = right.iter().find(|f| f.name() == field.name()) {
                    descend(field.name(), field, other);
                }
            }
        }
        (
            DataType::List(l) | DataType::LargeList(l),
            DataType::List(r) | DataType::LargeList(r),
        ) => descend("element", l, r),
        (DataType::Map(l, _), DataType::Map(r, _)) => {
            delta_changed_field_paths(l.data_type(), r.data_type(), path, changes)
        }
        _ if !same_delta_column_type(stored, supplied) => changes.push(path.to_vec()),
        _ => {}
    }
}

fn parse_sql_expr(sql: &str) -> datafusion_common::Result<SqlExprOutline> {
    parse_sql_expr_outline(sql)
        .map_err(|e| DataFusionError::Plan(format!("failed to parse expression `{sql}`: {e}")))
}

fn delta_expression_uses_path(
    expr: &SqlExprOutline,
    root_type: &DataType,
    path: &[String],
) -> bool {
    let Some((root, mut remaining)) = path.split_first() else {
        return false;
    };
    let references = |expr: &SqlExprOutline| delta_expression_uses_path(expr, root_type, path);
    let mut indexes = Vec::new();
    let mut current = expr;
    while let SqlExprOutline::ExtractValue {
        child,
        extraction,
        string_key,
    } = current
    {
        if references(extraction) {
            return true;
        }
        indexes.push((string_key.as_deref(), true));
        current = child;
    }
    let parts = match current {
        SqlExprOutline::Attribute(parts) => parts,
        SqlExprOutline::Lambda { param_roots, body } => {
            let shadowed = param_roots
                .iter()
                .any(|id| spark_case_insensitive_name_eq(id, root));
            return !shadowed && references(body);
        }
        SqlExprOutline::Compound(children) => {
            return children.iter().any(references);
        }
        SqlExprOutline::Subquery | SqlExprOutline::ExtractValue { .. } => return false,
    };
    let Some((attribute, rest)) = parts.split_first() else {
        return false;
    };
    if !spark_case_insensitive_name_eq(attribute, root) {
        return false;
    }
    let mut data_type = root_type;
    let mut projected_arrays = 0usize;
    let fields = rest.iter().map(|id| (Some(id.as_str()), false));
    for (name, subscript) in fields.chain(indexes.into_iter().rev()) {
        if subscript && projected_arrays > 0 {
            projected_arrays -= 1;
            continue;
        }
        if !subscript {
            while let DataType::List(field) | DataType::LargeList(field) = data_type {
                let Some((_, tail)) = remaining.split_first() else {
                    return true;
                };
                remaining = tail;
                data_type = field.data_type();
                projected_arrays += 1;
            }
        }
        let Some((part, tail)) = remaining.split_first() else {
            return true;
        };
        remaining = tail;
        match data_type {
            DataType::Struct(fields) => {
                if name.is_some_and(|name| !spark_case_insensitive_name_eq(part, name)) {
                    return false;
                }
                let Some(field) = fields.iter().find(|field| field.name() == part) else {
                    return true;
                };
                data_type = field.data_type();
            }
            DataType::List(field) | DataType::LargeList(field) => data_type = field.data_type(),
            DataType::Map(entries, _) => {
                let DataType::Struct(fields) = entries.data_type() else {
                    return true;
                };
                let Some(value) = fields.get(1) else {
                    return true;
                };
                if value.name() != part {
                    return true;
                }
                data_type = value.data_type();
            }
            _ => return true,
        }
    }
    true
}

fn validate_delta_dependent_expression(
    expression: &str,
    changes: &[Vec<String>],
    columns: &[TableColumnStatus],
    error: &str,
) -> datafusion_common::Result<()> {
    let expr = parse_sql_expr(expression)?;
    for path in changes {
        if let Some((root, _)) = path.split_first()
            && let Some(column) = columns.iter().find(|column| &column.name == root)
            && delta_expression_uses_path(&expr, &column.data_type, path)
        {
            return Err(DataFusionError::Plan(format!(
                "[{error}] Cannot change the type of column `{}` referenced by expression `{expression}`",
                path.join(".")
            )));
        }
    }
    Ok(())
}

/// Validates that every column and struct field path referenced in `expr` exists in `schema`
/// (case-insensitively), rejecting missing dependencies before nullable padding.
fn validate_expr_dependencies_in_schema(
    expr: &SqlExprOutline,
    schema: &Schema,
    lambda_params: &[String],
) -> datafusion_common::Result<()> {
    let mut indexes: Vec<Option<&str>> = Vec::new();
    let mut current = expr;
    while let SqlExprOutline::ExtractValue {
        child,
        extraction,
        string_key,
    } = current
    {
        validate_expr_dependencies_in_schema(extraction, schema, lambda_params)?;
        indexes.push(string_key.as_deref());
        current = child;
    }
    match current {
        SqlExprOutline::Attribute(parts) => {
            let Some((root, rest)) = parts.split_first() else {
                return Ok(());
            };
            let root_str = root.as_str();
            if lambda_params
                .iter()
                .any(|p| spark_case_insensitive_name_eq(p, root_str))
            {
                return Ok(());
            }
            let Some(field) = schema
                .fields()
                .iter()
                .find(|f| spark_case_insensitive_name_eq(f.name(), root_str))
            else {
                return Err(DataFusionError::Plan(format!(
                    "[UNRESOLVED_COLUMN] Column `{root_str}` is missing from the schema"
                )));
            };
            let mut dt = field.data_type();
            for part in rest
                .iter()
                .map(|id| Some(id.as_str()))
                .chain(indexes.into_iter().rev())
            {
                match dt {
                    DataType::Struct(children) => {
                        let Some(part_name) = part else {
                            break;
                        };
                        let Some(child) = children
                            .iter()
                            .find(|f| spark_case_insensitive_name_eq(f.name(), part_name))
                        else {
                            return Err(DataFusionError::Plan(format!(
                                "[UNRESOLVED_COLUMN] Field `{part_name}` is missing from the schema"
                            )));
                        };
                        dt = child.data_type();
                    }
                    DataType::List(elem)
                    | DataType::LargeList(elem)
                    | DataType::FixedSizeList(elem, _) => {
                        dt = elem.data_type();
                        if let Some(part_name) = part
                            && let DataType::Struct(children) = dt
                        {
                            let Some(child) = children
                                .iter()
                                .find(|f| spark_case_insensitive_name_eq(f.name(), part_name))
                            else {
                                return Err(DataFusionError::Plan(format!(
                                    "[UNRESOLVED_COLUMN] Field `{part_name}` is missing from the schema"
                                )));
                            };
                            dt = child.data_type();
                        }
                    }
                    DataType::Map(entries, _) => {
                        if let DataType::Struct(kv) = entries.data_type()
                            && let Some(val) = kv.get(1)
                        {
                            dt = val.data_type();
                        } else {
                            break;
                        }
                    }
                    _ => break,
                }
            }
            Ok(())
        }
        SqlExprOutline::Lambda { param_roots, body } => {
            let mut next = lambda_params.to_vec();
            next.extend(param_roots.iter().cloned());
            validate_expr_dependencies_in_schema(body, schema, &next)
        }
        SqlExprOutline::Compound(children) => {
            for child in children {
                validate_expr_dependencies_in_schema(child, schema, lambda_params)?;
            }
            Ok(())
        }
        SqlExprOutline::Subquery | SqlExprOutline::ExtractValue { .. } => Ok(()),
    }
}

/// Validates subscript field extractions (`a['x']`, `a[0].x`) against the null-dropped overwrite
/// schema so missing struct fields accessed by subscript are rejected while dotted accesses
/// (`a.x`) remain allowed via omitted-struct-field padding.
fn validate_subscripts_in_cleaned_schema(
    expr: &SqlExprOutline,
    cleaned_schema: &Schema,
    lambda_params: &[String],
    check_constraint_name: Option<&str>,
) -> datafusion_common::Result<()> {
    fn infer_expr_type(
        expr: &SqlExprOutline,
        schema: &Schema,
        lambda_params: &[String],
    ) -> Option<DataType> {
        match expr {
            SqlExprOutline::Attribute(parts) => {
                let (root, rest) = parts.split_first()?;
                if lambda_params
                    .iter()
                    .any(|p| spark_case_insensitive_name_eq(p, root))
                {
                    return None;
                }
                let mut dt = schema
                    .fields()
                    .iter()
                    .find(|f| spark_case_insensitive_name_eq(f.name(), root))?
                    .data_type()
                    .clone();
                for part in rest {
                    match dt {
                        DataType::Struct(children) => {
                            dt = children
                                .iter()
                                .find(|f| spark_case_insensitive_name_eq(f.name(), part))?
                                .data_type()
                                .clone();
                        }
                        DataType::List(elem)
                        | DataType::LargeList(elem)
                        | DataType::FixedSizeList(elem, _) => {
                            if let DataType::Struct(children) = elem.data_type() {
                                dt = children
                                    .iter()
                                    .find(|f| spark_case_insensitive_name_eq(f.name(), part))?
                                    .data_type()
                                    .clone();
                            } else {
                                return None;
                            }
                        }
                        DataType::Map(entries, _) => {
                            if let DataType::Struct(kv) = entries.data_type()
                                && let Some(val) = kv.get(1)
                            {
                                dt = val.data_type().clone();
                            } else {
                                return None;
                            }
                        }
                        _ => return None,
                    }
                }
                Some(dt)
            }
            SqlExprOutline::ExtractValue {
                child, string_key, ..
            } => {
                let child_dt = infer_expr_type(child, schema, lambda_params)?;
                match child_dt {
                    DataType::Struct(children) => {
                        if let Some(k) = string_key.as_deref() {
                            children
                                .iter()
                                .find(|f| spark_case_insensitive_name_eq(f.name(), k))
                                .map(|f| f.data_type().clone())
                        } else {
                            None
                        }
                    }
                    DataType::List(elem)
                    | DataType::LargeList(elem)
                    | DataType::FixedSizeList(elem, _) => Some(elem.data_type().clone()),
                    DataType::Map(entries, _) => {
                        if let DataType::Struct(kv) = entries.data_type() {
                            kv.get(1).map(|v| v.data_type().clone())
                        } else {
                            None
                        }
                    }
                    _ => None,
                }
            }
            _ => None,
        }
    }

    match expr {
        SqlExprOutline::ExtractValue {
            child,
            extraction,
            string_key,
        } => {
            validate_subscripts_in_cleaned_schema(
                child,
                cleaned_schema,
                lambda_params,
                check_constraint_name,
            )?;
            validate_subscripts_in_cleaned_schema(
                extraction,
                cleaned_schema,
                lambda_params,
                check_constraint_name,
            )?;
            if let Some(key) = string_key.as_deref()
                && let Some(DataType::Struct(children)) =
                    infer_expr_type(child, cleaned_schema, lambda_params)
                && !children
                    .iter()
                    .any(|f| spark_case_insensitive_name_eq(f.name(), key))
            {
                return if let Some(name) = check_constraint_name {
                    Err(DataFusionError::Plan(format!(
                        "[DELTA_INVALID_CHECK_CONSTRAINT_REFERENCES] CHECK constraint `{name}`: missing or ambiguous field: {key}"
                    )))
                } else {
                    Err(DataFusionError::Plan(format!(
                        "missing or ambiguous field: {key}"
                    )))
                };
            }
            Ok(())
        }
        SqlExprOutline::Lambda { param_roots, body } => {
            let mut next = lambda_params.to_vec();
            next.extend(param_roots.iter().cloned());
            validate_subscripts_in_cleaned_schema(
                body,
                cleaned_schema,
                &next,
                check_constraint_name,
            )
        }
        SqlExprOutline::Compound(children) => {
            for child in children {
                validate_subscripts_in_cleaned_schema(
                    child,
                    cleaned_schema,
                    lambda_params,
                    check_constraint_name,
                )?;
            }
            Ok(())
        }
        SqlExprOutline::Attribute(_) | SqlExprOutline::Subquery => Ok(()),
    }
}

pub(crate) fn compatible_delta_write_type(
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

pub(crate) fn validate_delta_write_types(
    context: &SessionContext,
    input_schema: &Schema,
    columns: &[TableColumnStatus],
    properties: &[(String, String)],
    merge_schema: bool,
) -> datafusion_common::Result<()> {
    let widening_enabled = merge_schema
        && properties.iter().any(|(k, v)| {
            k.eq_ignore_ascii_case("delta.enableTypeWidening")
                && v.trim().eq_ignore_ascii_case("true")
        });
    let lake_source = if widening_enabled {
        context
            .extension::<DataSourceRegistry>()
            .ok()
            .and_then(|reg| reg.get_lake_source("delta").ok())
    } else {
        None
    };
    let widening = lake_source.as_deref();
    for field in input_schema.fields() {
        if let Some(column) = columns
            .iter()
            .find(|c| spark_case_insensitive_name_eq(&c.name, field.name()))
            && !compatible_delta_write_type(&column.field(), field.as_ref(), merge_schema, widening)
        {
            return Err(DataFusionError::Plan(format!(
                "[DELTA_FAILED_TO_MERGE_FIELDS] Failed to merge fields '{}' and '{}'",
                column.name,
                field.name()
            )));
        }
    }
    Ok(())
}

/// Validates a full Delta V1 overwrite input against target columns and constraints before
/// padding missing nullable fields:
/// 1. Writer column / partition / empty-group / nested-NullType validation.
/// 2. Exact-case dependency type change checks for CHECKs and generated columns.
/// 3. Omitted generated column dependency presence check before padding.
/// 4. Post-generation, pre-CHECK untyped-Null field dropping and subscript validation.
/// 5. Compatible write type validation when column expressions are present.
pub(crate) fn validate_delta_v1_full_overwrite(
    context: &SessionContext,
    original_schema: &Schema,
    columns: &[TableColumnStatus],
    properties: &[(String, String)],
    check_constraints: &[DeltaCheckConstraintExpr],
    merge_schema: bool,
) -> datafusion_common::Result<()> {
    validate_delta_v1_overwrite_columns(original_schema, columns, properties)?;

    let defaults_enabled = properties.iter().any(|(k, v)| {
        k.eq_ignore_ascii_case("delta.feature.allowColumnDefaults")
            && v.eq_ignore_ascii_case("supported")
    });
    let mut supplied: HashMap<String, &Field> = HashMap::new();
    for field in original_schema.fields() {
        supplied.insert(
            spark_case_insensitive_name_key(field.name()),
            field.as_ref(),
        );
    }

    // Compare original spellings exactly when detecting dependency type changes.
    let mut changed = Vec::new();
    for column in columns {
        if let Some(source) = supplied.get(&spark_case_insensitive_name_key(&column.name))
            && source.name() == &column.name
        {
            delta_changed_field_paths(
                &column.data_type,
                source.data_type(),
                std::slice::from_ref(&column.name),
                &mut changed,
            );
        }
    }
    if !changed.is_empty() {
        // Also inspect raw `delta.constraints.*` properties in case check_constraints was empty.
        let mut raw_check_exprs: Vec<String> = check_constraints
            .iter()
            .filter(|c| matches!(c.violation, DeltaConstraintViolation::Check))
            .map(|c| c.expression.clone())
            .collect();
        for (k, v) in properties {
            if k.len() > "delta.constraints.".len()
                && k[.."delta.constraints.".len()].eq_ignore_ascii_case("delta.constraints.")
                && !raw_check_exprs.iter().any(|e| e == v)
            {
                raw_check_exprs.push(v.clone());
            }
        }
        for expr_sql in &raw_check_exprs {
            validate_delta_dependent_expression(
                expr_sql,
                &changed,
                columns,
                "DELTA_CONSTRAINT_DATA_TYPE_MISMATCH",
            )?;
        }
        for column in columns {
            if let Some(expression) = &column.generated_always_as {
                validate_delta_dependent_expression(
                    expression,
                    &changed,
                    columns,
                    "DELTA_GENERATED_COLUMNS_DATA_TYPE_MISMATCH",
                )?;
            }
        }
    }

    // Resolve omitted generation expressions against incoming fields + defaults before padding.
    let mut unpadded_fields = Vec::new();
    let mut omitted_gen_exprs = Vec::new();
    let mut supplied_gen_exprs = Vec::new();
    for column in columns {
        if let Some(input_field) = supplied.get(&spark_case_insensitive_name_key(&column.name)) {
            if input_field.data_type().is_null() {
                unpadded_fields.push(column.field());
            } else {
                unpadded_fields.push((*input_field).clone().with_name(&column.name));
            }
            if let Some(gen_sql) = &column.generated_always_as {
                supplied_gen_exprs.push(gen_sql.as_str());
            }
        } else if let Some(gen_sql) = &column.generated_always_as {
            omitted_gen_exprs.push(gen_sql.as_str());
        } else if column.identity.is_some() || (defaults_enabled && column.default.is_some()) {
            unpadded_fields.push(column.field());
        }
    }
    if !omitted_gen_exprs.is_empty() {
        let unpadded_schema = Schema::new(unpadded_fields);
        for gen_sql in omitted_gen_exprs {
            let parsed = parse_sql_expr(gen_sql)?;
            validate_expr_dependencies_in_schema(&parsed, &unpadded_schema, &[])?;
        }
    }

    // Build the null-dropped schema for supplied generated expressions and CHECK constraints:
    // untyped Null struct fields are dropped (not padded for subscripts), while top-level
    // omitted or untyped-Null columns fall back to target column types.
    let mut cleaned_fields = Vec::with_capacity(columns.len());
    for column in columns {
        if let Some(input_field) = supplied.get(&spark_case_insensitive_name_key(&column.name)) {
            if let Some(cleaned) = delta_overwrite_field(input_field)? {
                cleaned_fields.push(cleaned.with_name(&column.name));
            } else {
                cleaned_fields.push(column.field());
            }
        } else {
            cleaned_fields.push(column.field());
        }
    }
    let cleaned_schema = Schema::new(cleaned_fields);
    for gen_sql in supplied_gen_exprs {
        let parsed = parse_sql_expr(gen_sql)?;
        validate_subscripts_in_cleaned_schema(&parsed, &cleaned_schema, &[], None)?;
    }
    for check in check_constraints {
        if matches!(check.violation, DeltaConstraintViolation::Check) {
            let parsed = parse_sql_expr(&check.expression)?;
            validate_subscripts_in_cleaned_schema(
                &parsed,
                &cleaned_schema,
                &[],
                Some(&check.name),
            )?;
        }
    }

    let has_column_expressions = columns.iter().any(|c| {
        c.generated_always_as.is_some()
            || c.identity.is_some()
            || (defaults_enabled && c.default.is_some())
    });
    if has_column_expressions {
        validate_delta_write_types(context, original_schema, columns, properties, merge_schema)?;
    }
    Ok(())
}

/// Computes the merged Arrow DataType for a Delta write column: all target struct fields in
/// target order (so dotted CHECKs and writes see missing nullable fields as NULL), plus any
/// additional source fields when `merge_schema` is true, and dropping untyped `Null` fields.
pub(crate) fn merged_delta_nested_type(
    source_type: &DataType,
    target_type: &DataType,
    merge_schema: bool,
) -> DataType {
    match (source_type, target_type) {
        (DataType::Struct(src_fields), DataType::Struct(tgt_fields)) => {
            let mut out = Vec::with_capacity(tgt_fields.len() + src_fields.len());
            for tgt in tgt_fields {
                if let Some(src) = src_fields
                    .iter()
                    .find(|s| spark_case_insensitive_name_eq(s.name(), tgt.name()))
                {
                    if src.data_type().is_null() {
                        out.push(Arc::new(tgt.as_ref().clone().with_nullable(true)));
                    } else {
                        let merged_dt = merged_delta_nested_type(
                            src.data_type(),
                            tgt.data_type(),
                            merge_schema,
                        );
                        out.push(Arc::new(
                            tgt.as_ref()
                                .clone()
                                .with_data_type(merged_dt)
                                .with_nullable(tgt.is_nullable() || src.is_nullable()),
                        ));
                    }
                } else {
                    out.push(Arc::new(tgt.as_ref().clone().with_nullable(true)));
                }
            }
            if merge_schema {
                for src in src_fields {
                    if !src.data_type().is_null()
                        && !tgt_fields
                            .iter()
                            .any(|t| spark_case_insensitive_name_eq(t.name(), src.name()))
                    {
                        out.push(Arc::clone(src));
                    }
                }
            }
            DataType::Struct(out.into())
        }
        (DataType::List(s), DataType::List(t) | DataType::LargeList(t)) => {
            let dt = merged_delta_nested_type(s.data_type(), t.data_type(), merge_schema);
            DataType::List(Arc::new(t.as_ref().clone().with_data_type(dt)))
        }
        (DataType::LargeList(s), DataType::List(t) | DataType::LargeList(t)) => {
            let dt = merged_delta_nested_type(s.data_type(), t.data_type(), merge_schema);
            DataType::LargeList(Arc::new(t.as_ref().clone().with_data_type(dt)))
        }
        (DataType::Map(s, sorted), DataType::Map(t, _)) => {
            let dt = merged_delta_nested_type(s.data_type(), t.data_type(), merge_schema);
            DataType::Map(Arc::new(t.as_ref().clone().with_data_type(dt)), *sorted)
        }
        (DataType::Null, target) => target.clone(),
        _ => source_type.clone(),
    }
}

/// Normalizes top-level and nested struct field names to match `columns` case-insensitively and
/// pads missing nullable nested struct fields (including inside List/Map) so CHECK constraints
/// and Delta writes receive target-aligned structs.
pub(crate) fn align_delta_overwrite_structs(
    config: &ServicePlanConfig,
    input: Arc<dyn ExecutionPlan>,
    columns: &[TableColumnStatus],
    merge_schema: bool,
) -> datafusion_common::Result<Arc<dyn ExecutionPlan>> {
    let schema = input.schema();
    let mut changed = false;
    let mut exprs = Vec::with_capacity(schema.fields().len());
    let mut out_fields = Vec::with_capacity(schema.fields().len());
    for (idx, field) in schema.fields().iter().enumerate() {
        let col_expr: Arc<dyn PhysicalExpr> = Arc::new(Column::new(field.name(), idx));
        if let Some(target) = columns
            .iter()
            .find(|c| spark_case_insensitive_name_eq(&c.name, field.name()))
        {
            let target_field = target.field();
            let merged_dt = if is_variant_storage_field(&target_field)
                || is_variant_storage_field(field.as_ref())
            {
                field.data_type().clone()
            } else {
                merged_delta_nested_type(field.data_type(), target_field.data_type(), merge_schema)
            };
            if merged_dt != *field.data_type() || target.name != *field.name() {
                changed = true;
            }
            let out_expr = if merged_dt != *field.data_type() {
                build_physical_cast_by_name(
                    col_expr,
                    merged_dt.clone(),
                    false,
                    false,
                    config.ansi_mode,
                    &config.session_timezone,
                )
            } else {
                col_expr
            };
            let out_field = if merged_dt == *target_field.data_type() {
                target_field
            } else {
                field
                    .as_ref()
                    .clone()
                    .with_name(target.name.clone())
                    .with_data_type(merged_dt)
            };
            exprs.push(ProjectionExpr::new(out_expr, target.name.clone()));
            out_fields.push(Arc::new(out_field));
        } else {
            exprs.push(ProjectionExpr::new(col_expr, field.name().clone()));
            out_fields.push(Arc::clone(field));
        }
    }
    if !changed {
        return Ok(input);
    }
    let out_schema = Schema::new(out_fields);
    Ok(Arc::new(ProjectionExec::try_new_with_schema_metadata(
        exprs,
        input,
        &out_schema,
    )?))
}
