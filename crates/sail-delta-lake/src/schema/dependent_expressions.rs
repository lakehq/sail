// SPDX-License-Identifier: Apache-2.0

use std::collections::HashMap;

use sail_common::spec;

use crate::schema::delta_col_eq;
use crate::spec::{
    ColumnMetadataKey, DataType, DeltaError as DeltaTableError, DeltaResult, MetadataValue,
    StructType,
};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum DependentMutation {
    Drop,
    Rename,
    DdlTypeChange,
    ReplaceColumnsTypeChange,
    WriteTypeEvolution,
}

pub(crate) fn validate_no_dependent_expressions(
    schema: &StructType,
    configuration: &HashMap<String, String>,
    changed_path: &[String],
    mutation: DependentMutation,
    co_dropped_paths: &[Vec<String>],
) -> DeltaResult<()> {
    if matches!(
        mutation,
        DependentMutation::DdlTypeChange | DependentMutation::WriteTypeEvolution
    ) && let Some(root_field) = changed_path
        .first()
        .and_then(|root| schema.field_ignore_case(root))
        && root_field
            .metadata()
            .contains_key(ColumnMetadataKey::GenerationExpression.as_ref())
    {
        return Err(DeltaTableError::schema(format!(
            "[DELTA_GENERATED_COLUMNS_EXPR_TYPE_MISMATCH] Column '{}' is a generated column (or contains a generated column) and its data type cannot be changed",
            root_field.name()
        )));
    }

    let changed_norm = normalize_path_against_schema(schema, changed_path);
    if changed_norm.is_empty() {
        return Ok(());
    }
    let co_dropped_norm: Vec<Vec<String>> = co_dropped_paths
        .iter()
        .map(|p| normalize_path_against_schema(schema, p))
        .collect();

    let mut constraints: Vec<(&str, &str)> = configuration
        .iter()
        .filter_map(|(k, v)| {
            if k.to_lowercase().starts_with("delta.constraints.") {
                let name = k.get("delta.constraints.".len()..).unwrap_or(k.as_str());
                Some((name, v.as_str()))
            } else {
                None
            }
        })
        .collect();
    constraints.sort_by_key(|(a, _)| *a);

    for (constraint_name, sql) in constraints {
        let refs = extract_referenced_paths(sql, schema)?;
        if refs.iter().any(|r| paths_overlap(&changed_norm, r)) {
            let msg = match mutation {
                DependentMutation::Drop
                | DependentMutation::Rename
                | DependentMutation::DdlTypeChange
                | DependentMutation::ReplaceColumnsTypeChange => format!(
                    "[DELTA_CONSTRAINT_DEPENDENT_COLUMN_CHANGE] Cannot change column '{}' because CHECK constraint '{}' ({sql}) depends on it",
                    changed_norm.join("."),
                    constraint_name
                ),
                DependentMutation::WriteTypeEvolution => format!(
                    "[DELTA_CONSTRAINT_DATA_TYPE_MISMATCH] Cannot widen column '{}' because CHECK constraint '{}' ({sql}) depends on it",
                    changed_norm.join("."),
                    constraint_name
                ),
            };
            return Err(DeltaTableError::schema(msg));
        }
    }

    if matches!(mutation, DependentMutation::ReplaceColumnsTypeChange) {
        return Ok(());
    }

    for field in schema.fields() {
        let Some(MetadataValue::String(gen_sql)) = field
            .metadata()
            .get(ColumnMetadataKey::GenerationExpression.as_ref())
        else {
            continue;
        };
        if matches!(mutation, DependentMutation::Drop)
            && matches!(changed_norm.as_slice(), [single] if delta_col_eq(single, field.name()))
        {
            continue;
        }
        if co_dropped_norm
            .iter()
            .any(|p| matches!(p.as_slice(), [single] if delta_col_eq(single, field.name())))
        {
            continue;
        }
        let refs = extract_referenced_paths(gen_sql, schema)?;
        if refs.iter().any(|r| paths_overlap(&changed_norm, r)) {
            let msg = match mutation {
                DependentMutation::Drop
                | DependentMutation::Rename
                | DependentMutation::DdlTypeChange
                | DependentMutation::ReplaceColumnsTypeChange => format!(
                    "[DELTA_GENERATED_COLUMNS_DEPENDENT_COLUMN_CHANGE] Cannot change column '{}' because generated column '{}' ({gen_sql}) depends on it",
                    changed_norm.join("."),
                    field.name()
                ),
                DependentMutation::WriteTypeEvolution => format!(
                    "[DELTA_GENERATED_COLUMNS_DATA_TYPE_MISMATCH] Cannot widen column '{}' because generated column '{}' ({gen_sql}) depends on it",
                    changed_norm.join("."),
                    field.name()
                ),
            };
            return Err(DeltaTableError::schema(msg));
        }
    }

    Ok(())
}

fn paths_overlap(changed: &[String], referenced: &[String]) -> bool {
    !changed.is_empty()
        && !referenced.is_empty()
        && changed
            .iter()
            .zip(referenced.iter())
            .all(|(a, b)| delta_col_eq(a, b))
}

fn normalize_path_against_schema(schema: &StructType, path: &[String]) -> Vec<String> {
    let Some((first, rest)) = path.split_first() else {
        return Vec::new();
    };
    let Some(root_field) = schema.field_ignore_case(first) else {
        return path.to_vec();
    };
    let mut normalized = vec![root_field.name().clone()];
    let mut curr_dt = root_field.data_type();
    for seg in rest {
        match curr_dt {
            DataType::Struct(st) => {
                if let Some(f) = st.field_ignore_case(seg) {
                    normalized.push(f.name().clone());
                    curr_dt = f.data_type();
                } else {
                    normalized.push(seg.clone());
                }
            }
            DataType::Array(arr) => {
                if delta_col_eq(seg, "element") {
                    normalized.push("element".to_string());
                    curr_dt = arr.element_type();
                } else if let DataType::Struct(elem_st) = arr.element_type()
                    && let Some(f) = elem_st.field_ignore_case(seg)
                {
                    normalized.push("element".to_string());
                    normalized.push(f.name().clone());
                    curr_dt = f.data_type();
                } else {
                    normalized.push(seg.clone());
                }
            }
            DataType::Map(map) => {
                if delta_col_eq(seg, "key") {
                    normalized.push("key".to_string());
                    curr_dt = map.key_type();
                } else if delta_col_eq(seg, "value") {
                    normalized.push("value".to_string());
                    curr_dt = map.value_type();
                } else {
                    normalized.push(seg.clone());
                }
            }
            _ => normalized.push(seg.clone()),
        }
    }
    normalized
}

fn extract_referenced_paths(sql: &str, schema: &StructType) -> DeltaResult<Vec<Vec<String>>> {
    let ast = sail_sql_analyzer::parser::parse_expression(sql).map_err(|e| {
        DeltaTableError::schema(format!(
            "Failed to parse dependent SQL expression '{sql}': {e}"
        ))
    })?;
    let expr = sail_sql_analyzer::expression::from_ast_expression(ast).map_err(|e| {
        DeltaTableError::schema(format!(
            "Failed to analyze dependent SQL expression '{sql}': {e}"
        ))
    })?;
    let mut bound_lambda_vars = Vec::new();
    let mut out = Vec::new();
    walk_expr(&expr, schema, &mut bound_lambda_vars, &mut out);
    Ok(out)
}

fn is_bound_lambda_var(name: &str, bound_lambda_vars: &[String]) -> bool {
    bound_lambda_vars.iter().any(|v| delta_col_eq(v, name))
}

fn resolve_attribute_chain<'a>(
    parts: &[spec::Identifier],
    schema: &'a StructType,
    bound_lambda_vars: &[String],
    out: &mut Vec<Vec<String>>,
) -> Option<(Vec<String>, &'a DataType)> {
    let first = parts.first()?.as_ref();
    if is_bound_lambda_var(first, bound_lambda_vars) {
        return None;
    }

    let (mut path, mut curr_dt, rem) = if let Some(field) = schema.field_ignore_case(first) {
        (
            vec![field.name().clone()],
            field.data_type(),
            parts.get(1..).unwrap_or(&[]),
        )
    } else if let Some(second) = parts.get(1)
        && let Some(field) = schema.field_ignore_case(second.as_ref())
    {
        (
            vec![field.name().clone()],
            field.data_type(),
            parts.get(2..).unwrap_or(&[]),
        )
    } else {
        return None;
    };

    for ident in rem {
        let seg = ident.as_ref();
        match curr_dt {
            DataType::Struct(st) => {
                if let Some(field) = st.field_ignore_case(seg) {
                    path.push(field.name().clone());
                    curr_dt = field.data_type();
                } else {
                    out.push(path);
                    return None;
                }
            }
            DataType::Array(arr) => {
                if let DataType::Struct(elem_st) = arr.element_type()
                    && let Some(field) = elem_st.field_ignore_case(seg)
                {
                    path.push("element".to_string());
                    path.push(field.name().clone());
                    curr_dt = field.data_type();
                } else {
                    out.push(path);
                    return None;
                }
            }
            DataType::Map(map) => {
                let mut key_path = path.clone();
                key_path.push("key".to_string());
                out.push(key_path);
                path.push("value".to_string());
                curr_dt = map.value_type();
            }
            _ => {
                out.push(path);
                return None;
            }
        }
    }

    Some((path, curr_dt))
}

fn literal_utf8(expr: &spec::Expr) -> Option<&str> {
    match expr {
        spec::Expr::Literal(spec::Literal::Utf8 { value: Some(s) }) => Some(s.as_str()),
        _ => None,
    }
}

fn walk_extract_chain(
    expr: &spec::Expr,
    schema: &StructType,
    bound_lambda_vars: &mut Vec<String>,
    out: &mut Vec<Vec<String>>,
) {
    let mut extractions: Vec<&spec::Expr> = Vec::new();
    let mut base = expr;
    while let spec::Expr::UnresolvedExtractValue { child, extraction } = base {
        extractions.push(extraction.as_ref());
        base = child.as_ref();
    }
    extractions.reverse();

    let spec::Expr::UnresolvedAttribute { name, .. } = base else {
        walk_expr(base, schema, bound_lambda_vars, out);
        for ext in extractions {
            walk_expr(ext, schema, bound_lambda_vars, out);
        }
        return;
    };

    let Some((mut path, mut curr_dt)) =
        resolve_attribute_chain(name.parts(), schema, bound_lambda_vars, out)
    else {
        for ext in extractions {
            walk_expr(ext, schema, bound_lambda_vars, out);
        }
        return;
    };

    for (idx, ext) in extractions.iter().enumerate() {
        match curr_dt {
            DataType::Struct(st) => {
                if let Some(field_name) = literal_utf8(ext)
                    && let Some(field) = st.field_ignore_case(field_name)
                {
                    path.push(field.name().clone());
                    curr_dt = field.data_type();
                } else {
                    walk_expr(ext, schema, bound_lambda_vars, out);
                    for rem in extractions.get(idx + 1..).unwrap_or(&[]) {
                        walk_expr(rem, schema, bound_lambda_vars, out);
                    }
                    out.push(path);
                    return;
                }
            }
            DataType::Array(arr) => {
                if let Some(field_name) = literal_utf8(ext)
                    && let DataType::Struct(elem_st) = arr.element_type()
                    && let Some(field) = elem_st.field_ignore_case(field_name)
                {
                    path.push("element".to_string());
                    path.push(field.name().clone());
                    curr_dt = field.data_type();
                } else {
                    walk_expr(ext, schema, bound_lambda_vars, out);
                    path.push("element".to_string());
                    curr_dt = arr.element_type();
                }
            }
            DataType::Map(map) => {
                walk_expr(ext, schema, bound_lambda_vars, out);
                let mut key_path = path.clone();
                key_path.push("key".to_string());
                out.push(key_path);
                path.push("value".to_string());
                curr_dt = map.value_type();
            }
            _ => {
                walk_expr(ext, schema, bound_lambda_vars, out);
                for rem in extractions.get(idx + 1..).unwrap_or(&[]) {
                    walk_expr(rem, schema, bound_lambda_vars, out);
                }
                out.push(path);
                return;
            }
        }
    }

    out.push(path);
}

fn walk_expr(
    expr: &spec::Expr,
    schema: &StructType,
    bound_lambda_vars: &mut Vec<String>,
    out: &mut Vec<Vec<String>>,
) {
    match expr {
        spec::Expr::UnresolvedAttribute { name, .. } => {
            if let Some((path, _)) =
                resolve_attribute_chain(name.parts(), schema, bound_lambda_vars, out)
            {
                out.push(path);
            }
        }
        spec::Expr::UnresolvedExtractValue { .. } => {
            walk_extract_chain(expr, schema, bound_lambda_vars, out);
        }
        spec::Expr::LambdaFunction {
            function,
            arguments,
        } => {
            let saved_len = bound_lambda_vars.len();
            for arg in arguments {
                for part in arg.name.parts() {
                    bound_lambda_vars.push(part.as_ref().to_string());
                }
            }
            walk_expr(function, schema, bound_lambda_vars, out);
            bound_lambda_vars.truncate(saved_len);
        }
        spec::Expr::UnresolvedFunction(func) => {
            for arg in &func.arguments {
                walk_expr(arg, schema, bound_lambda_vars, out);
            }
            for (_, arg) in &func.named_arguments {
                walk_expr(arg, schema, bound_lambda_vars, out);
            }
            if let Some(filter) = &func.filter {
                walk_expr(filter, schema, bound_lambda_vars, out);
            }
            if let Some(order_by) = &func.order_by {
                for sort in order_by {
                    walk_expr(&sort.child, schema, bound_lambda_vars, out);
                }
            }
        }
        spec::Expr::CallFunction { arguments, .. }
        | spec::Expr::CommonInlineUserDefinedFunction(spec::CommonInlineUserDefinedFunction {
            arguments,
            ..
        })
        | spec::Expr::Rollup(arguments)
        | spec::Expr::Cube(arguments) => {
            for arg in arguments {
                walk_expr(arg, schema, bound_lambda_vars, out);
            }
        }
        spec::Expr::GroupingSets(sets) => {
            for set in sets {
                for arg in set {
                    walk_expr(arg, schema, bound_lambda_vars, out);
                }
            }
        }
        spec::Expr::Alias { expr, .. }
        | spec::Expr::Cast { expr, .. }
        | spec::Expr::NamedArgument { value: expr, .. }
        | spec::Expr::IsFalse(expr)
        | spec::Expr::IsNotFalse(expr)
        | spec::Expr::IsTrue(expr)
        | spec::Expr::IsNotTrue(expr)
        | spec::Expr::IsNull(expr)
        | spec::Expr::IsNotNull(expr)
        | spec::Expr::IsUnknown(expr)
        | spec::Expr::IsNotUnknown(expr)
        | spec::Expr::Table { expr }
        | spec::Expr::IdentifierClause { expr } => {
            walk_expr(expr, schema, bound_lambda_vars, out);
        }
        spec::Expr::SortOrder(sort) => {
            walk_expr(&sort.child, schema, bound_lambda_vars, out);
        }
        spec::Expr::Window {
            window_function,
            window,
        } => {
            walk_expr(window_function, schema, bound_lambda_vars, out);
            if let spec::Window::Unnamed {
                cluster_by,
                partition_by,
                order_by,
                frame,
            } = window
            {
                for e in cluster_by {
                    walk_expr(e, schema, bound_lambda_vars, out);
                }
                for e in partition_by {
                    walk_expr(e, schema, bound_lambda_vars, out);
                }
                for s in order_by {
                    walk_expr(&s.child, schema, bound_lambda_vars, out);
                }
                if let Some(frame) = frame {
                    for bound in [&frame.lower, &frame.upper] {
                        if let spec::WindowFrameBoundary::Preceding(e)
                        | spec::WindowFrameBoundary::Following(e)
                        | spec::WindowFrameBoundary::Value(e) = bound
                        {
                            walk_expr(e, schema, bound_lambda_vars, out);
                        }
                    }
                }
            }
        }
        spec::Expr::UpdateFields {
            struct_expression,
            value_expression,
            ..
        } => {
            walk_expr(struct_expression, schema, bound_lambda_vars, out);
            if let Some(val) = value_expression {
                walk_expr(val, schema, bound_lambda_vars, out);
            }
        }
        spec::Expr::InList { expr, list, .. } => {
            walk_expr(expr, schema, bound_lambda_vars, out);
            for item in list {
                walk_expr(item, schema, bound_lambda_vars, out);
            }
        }
        spec::Expr::InSubquery { expr, .. } => {
            walk_expr(expr, schema, bound_lambda_vars, out);
        }
        spec::Expr::Subquery {
            in_subquery_values, ..
        } => {
            for item in in_subquery_values {
                walk_expr(item, schema, bound_lambda_vars, out);
            }
        }
        spec::Expr::Between {
            expr, low, high, ..
        } => {
            walk_expr(expr, schema, bound_lambda_vars, out);
            walk_expr(low, schema, bound_lambda_vars, out);
            walk_expr(high, schema, bound_lambda_vars, out);
        }
        spec::Expr::IsDistinctFrom { left, right }
        | spec::Expr::IsNotDistinctFrom { left, right }
        | spec::Expr::SimilarTo {
            expr: left,
            pattern: right,
            ..
        } => {
            walk_expr(left, schema, bound_lambda_vars, out);
            walk_expr(right, schema, bound_lambda_vars, out);
        }
        spec::Expr::UnresolvedStar {
            target,
            wildcard_options,
            ..
        } => {
            match target {
                None => {
                    for field in schema.fields() {
                        if !is_bound_lambda_var(field.name(), bound_lambda_vars) {
                            out.push(vec![field.name().clone()]);
                        }
                    }
                }
                Some(target_name) => {
                    if let Some((path, target_dt)) =
                        resolve_attribute_chain(target_name.parts(), schema, bound_lambda_vars, out)
                    {
                        if let DataType::Struct(st) = target_dt {
                            for child in st.fields() {
                                let mut child_path = path.clone();
                                child_path.push(child.name().clone());
                                out.push(child_path);
                            }
                        } else {
                            out.push(path);
                        }
                    }
                }
            }
            if let Some(replace_columns) = &wildcard_options.replace_columns {
                for replace in replace_columns {
                    walk_expr(&replace.expression, schema, bound_lambda_vars, out);
                }
            }
        }
        spec::Expr::Literal(_)
        | spec::Expr::UnresolvedRegex { .. }
        | spec::Expr::UnresolvedNamedLambdaVariable(_)
        | spec::Expr::DefaultColumnValue
        | spec::Expr::Placeholder(_)
        | spec::Expr::ScalarSubquery { .. }
        | spec::Expr::Exists { .. }
        | spec::Expr::UnresolvedDate { .. }
        | spec::Expr::UnresolvedTime { .. }
        | spec::Expr::UnresolvedTimestamp { .. } => {}
    }
}
