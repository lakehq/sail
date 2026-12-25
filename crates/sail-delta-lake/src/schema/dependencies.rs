// SPDX-License-Identifier: Apache-2.0

use std::collections::HashMap;

use datafusion_common::{DataFusionError, Result, plan_err};
use sail_common::spec::{Expr, Literal};
use sail_common::utils::string::spark_case_insensitive_name_eq;
use sail_sql_analyzer::expression::from_ast_expression;
use sail_sql_analyzer::parser::parse_expression;

use super::manager::is_check_constraint_property;
use crate::spec::{ColumnMetadataKey, DataType, MetadataValue, StructField, StructType};

/// Widening can change an expression's result for old rows, for example hash(INT)
/// and hash(BIGINT) return different values for the same number.
pub(crate) fn check_type_change(
    configuration: &HashMap<String, String>,
    schema: &StructType,
    table_name: Option<&[String]>,
    path: &[String],
) -> Result<()> {
    for (key, expression) in configuration {
        if is_check_constraint_property(key) && depends_on(expression, schema, table_name, path)? {
            return plan_err!(
                "[DELTA_CONSTRAINT_DEPENDENT_COLUMN_CHANGE] Cannot alter column {} because it is referenced by CHECK constraint {key} ({expression})",
                path.join(".")
            );
        }
    }
    let mut ancestors = Vec::new();
    check_field_invariants(schema, &mut ancestors, schema, table_name, path)?;
    for field in schema.fields() {
        if let Some(MetadataValue::String(expression)) =
            field.get_config_value(&ColumnMetadataKey::GenerationExpression)
            && depends_on(expression, schema, table_name, path)?
        {
            return plan_err!(
                "[DELTA_GENERATED_COLUMNS_DEPENDENT_COLUMN_CHANGE] Cannot alter column {} because it is referenced by generated column {} ({expression})",
                path.join("."),
                field.name()
            );
        }
    }
    Ok(())
}

fn check_field_invariants(
    fields: &StructType,
    ancestors: &mut Vec<String>,
    root_schema: &StructType,
    table_name: Option<&[String]>,
    path: &[String],
) -> Result<()> {
    for field in fields.fields() {
        ancestors.push(field.name().clone());
        if let Some(value) = field.get_config_value(&ColumnMetadataKey::Invariants) {
            let display_path = ancestors.join(".");
            let expression = parse_invariant_expression(value, &display_path)?;
            if depends_on(&expression, root_schema, table_name, path)? {
                return plan_err!(
                    "[DELTA_CONSTRAINT_DEPENDENT_COLUMN_CHANGE] Cannot alter column {} because it is referenced by invariant on {display_path} ({expression})",
                    path.join(".")
                );
            }
        }
        check_data_type_invariants(field.data_type(), ancestors, root_schema, table_name, path)?;
        ancestors.pop();
    }
    Ok(())
}

fn check_data_type_invariants(
    data_type: &DataType,
    ancestors: &mut Vec<String>,
    root_schema: &StructType,
    table_name: Option<&[String]>,
    path: &[String],
) -> Result<()> {
    match data_type {
        DataType::Struct(children) => {
            check_field_invariants(children, ancestors, root_schema, table_name, path)?;
        }
        DataType::Array(array) => {
            ancestors.push("element".to_string());
            check_data_type_invariants(
                array.element_type(),
                ancestors,
                root_schema,
                table_name,
                path,
            )?;
            ancestors.pop();
        }
        DataType::Map(map) => {
            ancestors.push("key".to_string());
            check_data_type_invariants(map.key_type(), ancestors, root_schema, table_name, path)?;
            ancestors.pop();
            ancestors.push("value".to_string());
            check_data_type_invariants(map.value_type(), ancestors, root_schema, table_name, path)?;
            ancestors.pop();
        }
        DataType::Primitive(_) | DataType::Variant(_) => {}
    }
    Ok(())
}

fn parse_invariant_expression(value: &MetadataValue, display_path: &str) -> Result<String> {
    let unrecognized = || {
        DataFusionError::Plan(format!(
            "[DELTA_UNRECOGNIZED_INVARIANT] Unrecognized invariant on column `{display_path}`: {value}"
        ))
    };
    let MetadataValue::String(raw) = value else {
        return Err(unrecognized());
    };
    let parsed: serde_json::Value = serde_json::from_str(raw).map_err(|_| unrecognized())?;
    let serde_json::Value::Object(outer) = parsed else {
        return Err(unrecognized());
    };
    if outer.len() != 1 {
        return Err(unrecognized());
    }
    let Some(serde_json::Value::Object(inner)) = outer.get("expression") else {
        return Err(unrecognized());
    };
    if inner.len() != 1 {
        return Err(unrecognized());
    }
    let Some(serde_json::Value::String(sql)) = inner.get("expression") else {
        return Err(unrecognized());
    };
    if sql.trim().is_empty() {
        return Err(unrecognized());
    }
    Ok(sql.clone())
}

fn depends_on(
    expression: &str,
    schema: &StructType,
    table_name: Option<&[String]>,
    path: &[String],
) -> Result<bool> {
    let expr = parse_expression(expression)
        .and_then(from_ast_expression)
        .map_err(|e| {
            DataFusionError::Plan(format!(
                "Cannot check Delta column dependencies in expression '{expression}': {e}"
            ))
        })?;
    let mut bound = Vec::new();
    Ok(references_path(&expr, schema, table_name, path, &mut bound))
}

fn references_path<'a>(
    expr: &'a Expr,
    schema: &StructType,
    table_name: Option<&[String]>,
    path: &[String],
    bound: &mut Vec<&'a str>,
) -> bool {
    match expr {
        Expr::UnresolvedAttribute { .. } | Expr::UnresolvedExtractValue { .. } => {
            references_access(expr, schema, table_name, path, bound)
        }
        Expr::UnresolvedFunction(function) => {
            function
                .arguments
                .iter()
                .any(|arg| references_path(arg, schema, table_name, path, bound))
                || function
                    .named_arguments
                    .iter()
                    .any(|(_, arg)| references_path(arg, schema, table_name, path, bound))
                || function
                    .filter
                    .as_deref()
                    .is_some_and(|filter| references_path(filter, schema, table_name, path, bound))
                || function
                    .order_by
                    .iter()
                    .flatten()
                    .any(|order| references_path(&order.child, schema, table_name, path, bound))
        }
        Expr::CallFunction { arguments, .. } => arguments
            .iter()
            .any(|arg| references_path(arg, schema, table_name, path, bound)),
        Expr::LambdaFunction {
            function,
            arguments,
        } => {
            let prev_len = bound.len();
            for arg in arguments {
                if let [part] = arg.name.parts() {
                    bound.push(part.as_ref());
                }
            }
            let result = references_path(function, schema, table_name, path, bound);
            bound.truncate(prev_len);
            result
        }
        Expr::Alias { expr, .. }
        | Expr::Cast { expr, .. }
        | Expr::NamedArgument { value: expr, .. }
        | Expr::IsFalse(expr)
        | Expr::IsNotFalse(expr)
        | Expr::IsTrue(expr)
        | Expr::IsNotTrue(expr)
        | Expr::IsNull(expr)
        | Expr::IsNotNull(expr)
        | Expr::IsUnknown(expr)
        | Expr::IsNotUnknown(expr) => references_path(expr, schema, table_name, path, bound),
        Expr::Between {
            expr, low, high, ..
        } => {
            references_path(expr, schema, table_name, path, bound)
                || references_path(low, schema, table_name, path, bound)
                || references_path(high, schema, table_name, path, bound)
        }
        Expr::InList { expr, list, .. } => {
            references_path(expr, schema, table_name, path, bound)
                || list
                    .iter()
                    .any(|item| references_path(item, schema, table_name, path, bound))
        }
        Expr::IsDistinctFrom { left, right } | Expr::IsNotDistinctFrom { left, right } => {
            references_path(left, schema, table_name, path, bound)
                || references_path(right, schema, table_name, path, bound)
        }
        Expr::SimilarTo { expr, pattern, .. } => {
            references_path(expr, schema, table_name, path, bound)
                || references_path(pattern, schema, table_name, path, bound)
        }
        Expr::Literal(_)
        | Expr::UnresolvedDate { .. }
        | Expr::UnresolvedTime { .. }
        | Expr::UnresolvedTimestamp { .. }
        | Expr::UnresolvedNamedLambdaVariable(_) => false,
        // Other forms (e.g. subqueries) are not supported Delta scalar
        // expressions. Do not assume that they are independent of this field.
        _ => true,
    }
}

#[derive(Clone, Copy)]
enum Access<'a> {
    Field(&'a str),
    Subscript(&'a Expr),
    ArrayIndex,
    CollectionIndex,
}

fn collection_accessor<'a>(expr: &'a Expr) -> Option<(&'a Expr, &'a Expr, Access<'a>)> {
    let Expr::UnresolvedFunction(function) = expr else {
        return None;
    };
    if function.is_distinct
        || !function.named_arguments.is_empty()
        || function.filter.is_some()
        || function.order_by.is_some()
    {
        return None;
    }
    let [collection, selector] = function.arguments.as_slice() else {
        return None;
    };
    let [name] = function.function_name.parts() else {
        return None;
    };
    let access = if name.as_ref().eq_ignore_ascii_case("element_at")
        || name.as_ref().eq_ignore_ascii_case("try_element_at")
    {
        Access::CollectionIndex
    } else if name.as_ref().eq_ignore_ascii_case("get") {
        Access::ArrayIndex
    } else {
        return None;
    };
    Some((collection, selector, access))
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum AccessResolution {
    Unresolved,
    Independent,
    Dependent,
}

fn lookup_field<'a>(fields: &'a StructType, name: &str) -> Option<&'a StructField> {
    fields.field(name).or_else(|| {
        fields
            .fields()
            .find(|field| spark_case_insensitive_name_eq(field.name(), name))
    })
}

/// Follow a chain of struct fields and subscripts before comparing paths.
/// For example, m[1].x uses m.key and m.value.x, but leaves m.value.y independent.
fn references_access<'a>(
    mut expr: &'a Expr,
    schema: &StructType,
    table_name: Option<&[String]>,
    path: &[String],
    bound: &mut Vec<&'a str>,
) -> bool {
    let mut extractions = Vec::new();
    loop {
        if let Expr::UnresolvedExtractValue { child, extraction } = expr {
            if references_path(extraction, schema, table_name, path, bound) {
                return true;
            }
            extractions.push(Access::Subscript(extraction));
            expr = child;
        } else if let Some((collection, selector, access)) = collection_accessor(expr) {
            if references_path(selector, schema, table_name, path, bound) {
                return true;
            }
            extractions.push(access);
            expr = collection;
        } else {
            break;
        }
    }
    let Expr::UnresolvedAttribute { name, .. } = expr else {
        return references_path(expr, schema, table_name, path, bound);
    };
    let parts: Vec<&str> = name.parts().iter().map(|part| part.as_ref()).collect();
    let Some(&first) = parts.first() else {
        return true;
    };
    if bound.iter().any(|param| param.eq_ignore_ascii_case(first)) {
        return false;
    }
    extractions.reverse();

    // If a leading prefix matches the current table qualifier, check it directly.
    let mut table_qualified_resolved = false;
    if let Some(table_parts) = table_name {
        let max_prefix = table_parts.len().min(parts.len().saturating_sub(1));
        for prefix_len in (1..=max_prefix).rev() {
            let suffix = &table_parts[table_parts.len() - prefix_len..];
            if parts[..prefix_len]
                .iter()
                .zip(suffix)
                .all(|(left, right)| spark_case_insensitive_name_eq(left, right))
            {
                match eval_access_chain(&parts[prefix_len..], &extractions, schema, path) {
                    AccessResolution::Dependent => return true,
                    AccessResolution::Independent => {
                        table_qualified_resolved = true;
                        break;
                    }
                    AccessResolution::Unresolved => {}
                }
            }
        }
    }

    match eval_access_chain(&parts, &extractions, schema, path) {
        AccessResolution::Dependent => return true,
        AccessResolution::Independent => return false,
        AccessResolution::Unresolved => {}
    }

    if table_qualified_resolved {
        return false;
    }

    // Stored SQL can carry a 1..=3 part table qualifier that does not match the
    // current table name (for example after a rename or when opened by path).
    // Stop at the shortest qualifier prefix whose remaining path resolves.
    let max_skip = 3.min(parts.len().saturating_sub(1));
    for skip in 1..=max_skip {
        match eval_access_chain(&parts[skip..], &extractions, schema, path) {
            AccessResolution::Dependent => return true,
            AccessResolution::Independent => return false,
            AccessResolution::Unresolved => {}
        }
    }
    true
}

fn eval_access_chain(
    parts: &[&str],
    extractions: &[Access<'_>],
    schema: &StructType,
    path: &[String],
) -> AccessResolution {
    let mut target = path.iter();
    let mut current: Option<&DataType> = None;
    let mut projected_array = false;
    let mut matches_target = true;
    let part_accesses = parts.iter().copied().map(Access::Field);
    for access in part_accesses.chain(extractions.iter().copied()) {
        let field_name = match access {
            Access::Field(name) => Some(name),
            Access::Subscript(Expr::Literal(Literal::Utf8 { value: Some(name) })) => {
                Some(name.as_str())
            }
            Access::Subscript(_) | Access::ArrayIndex | Access::CollectionIndex => None,
        };
        let is_array_index = matches!(
            access,
            Access::Subscript(_) | Access::ArrayIndex | Access::CollectionIndex
        );
        // Both a.x[0] and a[0].x can access a.element.x, and string selectors on
        // ARRAY<STRUCT<...>> keep projecting through the array wrapper until indexed.
        if projected_array {
            if field_name.is_some() && matches!(current, Some(DataType::Struct(_))) {
                // Keep projecting fields through the array of structs.
            } else if is_array_index {
                projected_array = false;
                continue;
            } else {
                return AccessResolution::Unresolved;
            }
        }
        if field_name.is_some()
            && let Some(DataType::Array(array)) = current
            && matches!(array.element_type(), DataType::Struct(_))
        {
            if matches_target {
                target.next();
            }
            projected_array = true;
            current = Some(array.element_type());
        }
        let segment = if matches_target { target.next() } else { None };
        let fields = match current {
            None => schema,
            Some(DataType::Struct(fields)) => fields,
            Some(DataType::Array(array)) => {
                if is_array_index {
                    current = Some(array.element_type());
                    continue;
                }
                return AccessResolution::Unresolved;
            }
            Some(DataType::Map(map)) => {
                if matches!(access, Access::ArrayIndex) {
                    return AccessResolution::Unresolved;
                }
                // Both m.foo, m['foo'], and element_at(m, 'foo') look up a key and return the map value.
                if matches_target && segment.is_some_and(|s| s == "key") {
                    return AccessResolution::Dependent;
                }
                current = Some(map.value_type());
                continue;
            }
            Some(DataType::Variant(_)) => continue,
            Some(DataType::Primitive(_)) => return AccessResolution::Unresolved,
        };
        let Some(name) = field_name else {
            return if matches_target && matches!(access, Access::Subscript(_)) {
                AccessResolution::Dependent
            } else {
                AccessResolution::Unresolved
            };
        };
        if let Some(segment) = segment {
            // A stored expression can predate the current case-sensitivity setting.
            // Respect exact sibling names first, then allow a folded reference.
            if segment != name
                && (fields.field(name).is_some() || !spark_case_insensitive_name_eq(segment, name))
            {
                matches_target = false;
            }
        }
        let field = if matches_target {
            segment
                .and_then(|segment| fields.field(segment))
                .or_else(|| lookup_field(fields, name))
        } else {
            lookup_field(fields, name)
        };
        let Some(field) = field else {
            return AccessResolution::Unresolved;
        };
        current = Some(field.data_type());
    }
    if matches_target {
        AccessResolution::Dependent
    } else {
        AccessResolution::Independent
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use datafusion_common::Result;

    use super::{check_type_change, depends_on};
    use crate::spec::{
        ArrayType, ColumnMetadataKey, DataType, MapType, MetadataValue, PrimitiveType, StructField,
        StructType,
    };

    fn int_field(name: &str) -> StructField {
        StructField::new(name, DataType::Primitive(PrimitiveType::Integer), true)
    }

    fn path(segments: &[&str]) -> Vec<String> {
        segments.iter().map(|s| (*s).to_string()).collect()
    }

    #[test]
    fn array_of_nested_structs_tracks_string_field_projections() -> Result<()> {
        let inner = DataType::Struct(Box::new(StructType::new_unchecked(vec![
            int_field("x"),
            int_field("y"),
        ])));
        let element = DataType::Struct(Box::new(StructType::new_unchecked(vec![
            StructField::new("nested", inner, true),
            int_field("other"),
        ])));
        let schema = StructType::new_unchecked(vec![StructField::new(
            "a",
            DataType::Array(Box::new(ArrayType::new(element, true))),
            true,
        )]);

        for expr in [
            "a['nested']['x']",
            "a['nested']['x'][0]",
            "a['nested'][0]['x']",
            "a[0]['nested']['x']",
            "a.nested['x']",
            "a.nested['x'][0]",
            "a.nested.x",
            "a.nested.x[0]",
            "a['nested'].x",
        ] {
            assert!(
                depends_on(expr, &schema, None, &path(&["a", "element", "nested", "x"]))?,
                "{expr} should depend on a.element.nested.x"
            );
            assert!(
                !depends_on(expr, &schema, None, &path(&["a", "element", "nested", "y"]))?,
                "{expr} should not depend on a.element.nested.y"
            );
            assert!(
                !depends_on(expr, &schema, None, &path(&["a", "element", "other"]))?,
                "{expr} should not depend on a.element.other"
            );
        }
        Ok(())
    }

    #[test]
    fn array_of_struct_containing_array_of_struct_tracks_indices_and_projections() -> Result<()> {
        let inner_elem = DataType::Struct(Box::new(StructType::new_unchecked(vec![
            int_field("x"),
            int_field("y"),
        ])));
        let outer_elem =
            DataType::Struct(Box::new(StructType::new_unchecked(vec![StructField::new(
                "b",
                DataType::Array(Box::new(ArrayType::new(inner_elem, true))),
                true,
            )])));
        let schema = StructType::new_unchecked(vec![StructField::new(
            "a",
            DataType::Array(Box::new(ArrayType::new(outer_elem, true))),
            true,
        )]);

        for expr in [
            "a.b[0].x",
            "a.b[0]['x']",
            "a['b'][0]['x']",
            "a['b'][0][1]['x']",
            "a[0].b[1].x",
        ] {
            assert!(
                depends_on(
                    expr,
                    &schema,
                    None,
                    &path(&["a", "element", "b", "element", "x"])
                )?,
                "{expr} should depend on a.element.b.element.x"
            );
            assert!(
                !depends_on(
                    expr,
                    &schema,
                    None,
                    &path(&["a", "element", "b", "element", "y"])
                )?,
                "{expr} should not depend on a.element.b.element.y"
            );
        }
        Ok(())
    }

    #[test]
    fn legacy_field_invariants_block_dependent_type_changes() -> Result<()> {
        let invariant = MetadataValue::String(
            r#"{"expression":{"expression":"hash(s.x) = 1765031574"}}"#.to_string(),
        );
        let top_level_schema = StructType::new_unchecked(vec![
            StructField::new(
                "s",
                DataType::Struct(Box::new(StructType::new_unchecked(vec![
                    int_field("x"),
                    int_field("y"),
                ]))),
                true,
            )
            .with_metadata([(
                ColumnMetadataKey::Invariants.as_ref().to_string(),
                invariant.clone(),
            )]),
        ]);

        let config = HashMap::new();
        check_type_change(&config, &top_level_schema, None, &path(&["s", "y"]))?;
        let err = check_type_change(&config, &top_level_schema, None, &path(&["s", "x"]))
            .err()
            .map(|e| e.to_string())
            .unwrap_or_default();
        assert!(
            err.contains("DELTA_CONSTRAINT_DEPENDENT_COLUMN_CHANGE"),
            "{err}"
        );

        let nested_schema = StructType::new_unchecked(vec![StructField::new(
            "s",
            DataType::Struct(Box::new(StructType::new_unchecked(vec![
                int_field("x").with_metadata([(
                    ColumnMetadataKey::Invariants.as_ref().to_string(),
                    invariant,
                )]),
                int_field("y"),
            ]))),
            true,
        )]);
        check_type_change(&config, &nested_schema, None, &path(&["s", "y"]))?;
        let err = check_type_change(&config, &nested_schema, None, &path(&["s", "x"]))
            .err()
            .map(|e| e.to_string())
            .unwrap_or_default();
        assert!(
            err.contains("DELTA_CONSTRAINT_DEPENDENT_COLUMN_CHANGE"),
            "{err}"
        );

        let invalid_schema = StructType::new_unchecked(vec![int_field("x").with_metadata([(
            ColumnMetadataKey::Invariants.as_ref().to_string(),
            MetadataValue::String("not-json".to_string()),
        )])]);
        let err = check_type_change(&config, &invalid_schema, None, &path(&["x"]))
            .err()
            .map(|e| e.to_string())
            .unwrap_or_default();
        assert!(err.contains("DELTA_UNRECOGNIZED_INVARIANT"), "{err}");

        let array_invariant = MetadataValue::String(
            r#"{"expression":{"expression":"hash(a[0].x) = 1765031574"}}"#.to_string(),
        );
        let array_schema = StructType::new_unchecked(vec![StructField::new(
            "a",
            DataType::Array(Box::new(ArrayType::new(
                DataType::Struct(Box::new(StructType::new_unchecked(vec![
                    int_field("x").with_metadata([(
                        ColumnMetadataKey::Invariants.as_ref().to_string(),
                        array_invariant,
                    )]),
                    int_field("y"),
                ]))),
                true,
            ))),
            true,
        )]);
        check_type_change(&config, &array_schema, None, &path(&["a", "element", "y"]))?;
        let err = check_type_change(&config, &array_schema, None, &path(&["a", "element", "x"]))
            .err()
            .map(|e| e.to_string())
            .unwrap_or_default();
        assert!(
            err.contains("DELTA_CONSTRAINT_DEPENDENT_COLUMN_CHANGE") && err.contains("a.element.x"),
            "{err}"
        );

        let map_key_invariant = MetadataValue::String(
            r#"{"expression":{"expression":"hash(m[1].x) = 1765031574"}}"#.to_string(),
        );
        let map_value_invariant = MetadataValue::String(
            r#"{"expression":{"expression":"hash(m[1].v) = 1765031574"}}"#.to_string(),
        );
        let map_schema = StructType::new_unchecked(vec![StructField::new(
            "m",
            DataType::Map(Box::new(MapType::new(
                DataType::Struct(Box::new(StructType::new_unchecked(vec![
                    int_field("k").with_metadata([(
                        ColumnMetadataKey::Invariants.as_ref().to_string(),
                        map_key_invariant,
                    )]),
                ]))),
                DataType::Struct(Box::new(StructType::new_unchecked(vec![
                    int_field("x"),
                    int_field("v").with_metadata([(
                        ColumnMetadataKey::Invariants.as_ref().to_string(),
                        map_value_invariant,
                    )]),
                    int_field("other"),
                ]))),
                true,
            ))),
            true,
        )]);
        check_type_change(&config, &map_schema, None, &path(&["m", "value", "other"]))?;
        let err = check_type_change(&config, &map_schema, None, &path(&["m", "value", "x"]))
            .err()
            .map(|e| e.to_string())
            .unwrap_or_default();
        assert!(
            err.contains("DELTA_CONSTRAINT_DEPENDENT_COLUMN_CHANGE") && err.contains("m.key.k"),
            "{err}"
        );
        let err = check_type_change(&config, &map_schema, None, &path(&["m", "value", "v"]))
            .err()
            .map(|e| e.to_string())
            .unwrap_or_default();
        assert!(
            err.contains("DELTA_CONSTRAINT_DEPENDENT_COLUMN_CHANGE") && err.contains("m.value.v"),
            "{err}"
        );
        Ok(())
    }

    #[test]
    fn table_qualified_references_resolve_against_schema() -> Result<()> {
        let s_field = StructField::new(
            "s",
            DataType::Struct(Box::new(StructType::new_unchecked(vec![
                int_field("x"),
                int_field("y"),
            ]))),
            true,
        );
        let schema = StructType::new_unchecked(vec![s_field.clone(), int_field("t")]);
        let table = path(&["cat", "db", "t"]);

        for expr in [
            "hash(t.s.x) = 1765031574",
            "hash(db.t.s.x) = 1765031574",
            "hash(cat.db.t.s.x) = 1765031574",
            "hash(t.s['x']) = 1765031574",
        ] {
            for table_name in [Some(table.as_slice()), None] {
                assert!(
                    depends_on(expr, &schema, table_name, &path(&["s", "x"]))?,
                    "{expr} should depend on s.x (table_name={table_name:?})"
                );
                assert!(
                    !depends_on(expr, &schema, table_name, &path(&["s", "y"]))?,
                    "{expr} should not depend on s.y (table_name={table_name:?})"
                );
            }
        }

        // Unrecognized roots are treated conservatively as dependent.
        assert!(depends_on(
            "hash(unknown_col) = 0",
            &schema,
            None,
            &path(&["s", "x"])
        )?);

        // When a struct column `s` and top-level column `x` coexist, `s.x` depends on
        // top-level `x` only if the table itself is named `s`, and `t.s.x` never depends
        // on top-level `x`.
        let shadow_schema = StructType::new_unchecked(vec![s_field, int_field("x")]);
        let other_table = path(&["default", "t"]);
        let same_table = path(&["default", "s"]);
        assert!(!depends_on(
            "hash(s.x) = 1765031574",
            &shadow_schema,
            Some(&other_table),
            &path(&["x"])
        )?);
        assert!(!depends_on(
            "hash(t.s.x) = 1765031574",
            &shadow_schema,
            Some(&other_table),
            &path(&["x"])
        )?);
        assert!(!depends_on(
            "hash(t.s.x) = 1765031574",
            &shadow_schema,
            None,
            &path(&["x"])
        )?);
        assert!(depends_on(
            "hash(s.x) = 1765031574",
            &shadow_schema,
            Some(&same_table),
            &path(&["x"])
        )?);
        Ok(())
    }

    #[test]
    fn lambda_parameters_do_not_shadow_unrelated_table_columns() -> Result<()> {
        let schema = StructType::new_unchecked(vec![
            int_field("x"),
            int_field("y"),
            int_field("z"),
            StructField::new(
                "a",
                DataType::Array(Box::new(ArrayType::new(
                    DataType::Struct(Box::new(StructType::new_unchecked(vec![int_field("x")]))),
                    true,
                ))),
                true,
            ),
        ]);
        let table = path(&["default", "t"]);

        assert!(!depends_on(
            "exists(array(1), x -> x > 0)",
            &schema,
            Some(&table),
            &path(&["x"])
        )?);
        assert!(!depends_on(
            "exists(array(1), X -> x + y > 0)",
            &schema,
            Some(&table),
            &path(&["x"])
        )?);
        assert!(depends_on(
            "exists(array(1), x -> x + y > 0)",
            &schema,
            Some(&table),
            &path(&["y"])
        )?);
        assert!(!depends_on(
            "exists(array(1), x -> exists(array(2), y -> x + y + z > 0))",
            &schema,
            Some(&table),
            &path(&["x"])
        )?);
        assert!(!depends_on(
            "exists(array(1), x -> exists(array(2), y -> x + y + z > 0))",
            &schema,
            Some(&table),
            &path(&["y"])
        )?);
        assert!(depends_on(
            "exists(array(1), x -> exists(array(2), y -> x + y + z > 0))",
            &schema,
            Some(&table),
            &path(&["z"])
        )?);
        assert!(depends_on(
            "exists(array(1), x -> t.x > 0)",
            &schema,
            Some(&table),
            &path(&["x"])
        )?);
        assert!(depends_on(
            "exists(a, e -> e.x > 0)",
            &schema,
            Some(&table),
            &path(&["a", "element", "x"])
        )?);

        // Lambda parameter lookup is ASCII case-insensitive, so a Unicode-cased
        // parameter like `É` does not shadow a distinct table column `é`.
        let unicode_schema = StructType::new_unchecked(vec![int_field("é")]);
        assert!(depends_on(
            "exists(array(1), `É` -> hash(`é`) = 1765031574)",
            &unicode_schema,
            Some(&table),
            &path(&["é"])
        )?);
        assert!(!depends_on(
            "exists(array(1), `É` -> `É` > 0)",
            &unicode_schema,
            Some(&table),
            &path(&["é"])
        )?);
        Ok(())
    }

    #[test]
    fn collection_accessors_preserve_trailing_field_selectors() -> Result<()> {
        let xy = DataType::Struct(Box::new(StructType::new_unchecked(vec![
            int_field("x"),
            int_field("y"),
        ])));
        let nested_elem = DataType::Struct(Box::new(StructType::new_unchecked(vec![
            StructField::new("nested", xy.clone(), true),
            StructField::new(
                "b",
                DataType::Array(Box::new(ArrayType::new(xy.clone(), true))),
                true,
            ),
            int_field("other"),
        ])));
        let schema = StructType::new_unchecked(vec![
            StructField::new(
                "a",
                DataType::Array(Box::new(ArrayType::new(xy.clone(), true))),
                true,
            ),
            StructField::new(
                "n",
                DataType::Array(Box::new(ArrayType::new(nested_elem, true))),
                true,
            ),
            StructField::new(
                "m",
                DataType::Map(Box::new(MapType::new(
                    DataType::Primitive(PrimitiveType::Integer),
                    xy,
                    true,
                ))),
                true,
            ),
            int_field("idx"),
        ]);
        let table = path(&["default", "t"]);

        for expr in [
            "hash(element_at(a, 1).x)",
            "hash(try_element_at(a, 1).x)",
            "hash(get(a, 0).x)",
            "hash(element_at(t.a, 1).x)",
            "hash(element_at(a, idx).x)",
        ] {
            assert!(
                depends_on(expr, &schema, Some(&table), &path(&["a", "element", "x"]))?,
                "{expr} should depend on a.element.x"
            );
            assert!(
                !depends_on(expr, &schema, Some(&table), &path(&["a", "element", "y"]))?,
                "{expr} should not depend on a.element.y"
            );
        }
        assert!(depends_on(
            "hash(element_at(a, idx).x)",
            &schema,
            Some(&table),
            &path(&["idx"])
        )?);

        for expr in [
            "hash(element_at(n, 1).nested.x)",
            "hash(element_at(n.nested, 1).x)",
            "hash(get(n.nested, 0).x)",
            "hash(try_element_at(n['nested'], 1)['x'])",
        ] {
            assert!(
                depends_on(
                    expr,
                    &schema,
                    Some(&table),
                    &path(&["n", "element", "nested", "x"])
                )?,
                "{expr} should depend on n.element.nested.x"
            );
            assert!(
                !depends_on(
                    expr,
                    &schema,
                    Some(&table),
                    &path(&["n", "element", "nested", "y"])
                )?,
                "{expr} should not depend on n.element.nested.y"
            );
            assert!(
                !depends_on(
                    expr,
                    &schema,
                    Some(&table),
                    &path(&["n", "element", "other"])
                )?,
                "{expr} should not depend on n.element.other"
            );
        }

        for expr in [
            "hash(element_at(element_at(n, 1).b, 1).x)",
            "hash(get(element_at(n, 1).b, 0).x)",
        ] {
            assert!(
                depends_on(
                    expr,
                    &schema,
                    Some(&table),
                    &path(&["n", "element", "b", "element", "x"])
                )?,
                "{expr} should depend on n.element.b.element.x"
            );
            assert!(
                !depends_on(
                    expr,
                    &schema,
                    Some(&table),
                    &path(&["n", "element", "b", "element", "y"])
                )?,
                "{expr} should not depend on n.element.b.element.y"
            );
        }

        for expr in ["hash(element_at(m, 1).x)", "hash(try_element_at(m, 1).x)"] {
            assert!(
                depends_on(expr, &schema, Some(&table), &path(&["m", "key"]))?,
                "{expr} should depend on m.key"
            );
            assert!(
                depends_on(expr, &schema, Some(&table), &path(&["m", "value", "x"]))?,
                "{expr} should depend on m.value.x"
            );
            assert!(
                !depends_on(expr, &schema, Some(&table), &path(&["m", "value", "y"]))?,
                "{expr} should not depend on m.value.y"
            );
        }
        Ok(())
    }
}
