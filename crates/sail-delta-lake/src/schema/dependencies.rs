// SPDX-License-Identifier: Apache-2.0

use std::collections::HashMap;

use datafusion_common::{DataFusionError, Result, plan_err};
use sail_common::spec::{Expr, Literal};
use sail_common::utils::string::spark_case_insensitive_name_eq;
use sail_sql_analyzer::expression::from_ast_expression;
use sail_sql_analyzer::parser::parse_expression;

use super::manager::is_check_constraint_property;
use crate::spec::{ColumnMetadataKey, DataType, MetadataValue, StructType};

/// Widening can change an expression's result for old rows, for example hash(INT)
/// and hash(BIGINT) return different values for the same number.
pub(crate) fn check_type_change(
    configuration: &HashMap<String, String>,
    schema: &StructType,
    path: &[String],
) -> Result<()> {
    for (key, expression) in configuration {
        if is_check_constraint_property(key) && depends_on(expression, schema, path)? {
            return plan_err!(
                "[DELTA_CONSTRAINT_DEPENDENT_COLUMN_CHANGE] Cannot alter column {} because it is referenced by CHECK constraint {key} ({expression})",
                path.join(".")
            );
        }
    }
    for field in schema.fields() {
        if let Some(MetadataValue::String(expression)) =
            field.get_config_value(&ColumnMetadataKey::GenerationExpression)
            && depends_on(expression, schema, path)?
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

fn depends_on(expression: &str, schema: &StructType, path: &[String]) -> Result<bool> {
    let expr = parse_expression(expression)
        .and_then(from_ast_expression)
        .map_err(|e| {
            DataFusionError::Plan(format!(
                "Cannot check Delta column dependencies in expression '{expression}': {e}"
            ))
        })?;
    Ok(references_path(&expr, schema, path))
}

fn references_path(expr: &Expr, schema: &StructType, path: &[String]) -> bool {
    let references = |expr| references_path(expr, schema, path);
    match expr {
        Expr::UnresolvedAttribute { .. } | Expr::UnresolvedExtractValue { .. } => {
            references_access(expr, schema, path)
        }
        Expr::UnresolvedFunction(function) => {
            function.arguments.iter().any(references)
                || function
                    .named_arguments
                    .iter()
                    .any(|(_, expr)| references(expr))
                || function.filter.as_deref().is_some_and(references)
                || function
                    .order_by
                    .iter()
                    .flatten()
                    .any(|order| references(&order.child))
        }
        Expr::CallFunction { arguments, .. } => arguments.iter().any(references),
        Expr::Alias { expr, .. }
        | Expr::Cast { expr, .. }
        | Expr::NamedArgument { value: expr, .. }
        | Expr::LambdaFunction { function: expr, .. }
        | Expr::IsFalse(expr)
        | Expr::IsNotFalse(expr)
        | Expr::IsTrue(expr)
        | Expr::IsNotTrue(expr)
        | Expr::IsNull(expr)
        | Expr::IsNotNull(expr)
        | Expr::IsUnknown(expr)
        | Expr::IsNotUnknown(expr) => references(expr),
        Expr::Between {
            expr, low, high, ..
        } => references(expr) || references(low) || references(high),
        Expr::InList { expr, list, .. } => references(expr) || list.iter().any(references),
        Expr::IsDistinctFrom { left, right } | Expr::IsNotDistinctFrom { left, right } => {
            references(left) || references(right)
        }
        Expr::SimilarTo { expr, pattern, .. } => references(expr) || references(pattern),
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

/// Follow a chain of struct fields and subscripts before comparing paths.
/// For example, m[1].x uses m.key and m.value.x, but leaves m.value.y independent.
fn references_access(mut expr: &Expr, schema: &StructType, path: &[String]) -> bool {
    enum Access<'a> {
        Field(&'a str),
        Subscript(&'a Expr),
    }

    let mut extractions = Vec::new();
    while let Expr::UnresolvedExtractValue { child, extraction } = expr {
        if references_path(extraction, schema, path) {
            return true;
        }
        extractions.push(Access::Subscript(extraction));
        expr = child;
    }
    let Expr::UnresolvedAttribute { name, .. } = expr else {
        return references_path(expr, schema, path);
    };
    let mut target = path.iter();
    let mut current: Option<&DataType> = None;
    let mut projected_array = false;
    let parts = name.parts().iter().map(|part| Access::Field(part.as_ref()));
    for access in parts.chain(extractions.into_iter().rev()) {
        let field_name = match access {
            Access::Field(name) => Some(name),
            Access::Subscript(Expr::Literal(Literal::Utf8 { value: Some(name) })) => {
                Some(name.as_str())
            }
            Access::Subscript(_) => None,
        };
        // Both a.x[0] and a[0].x can access a.element.x, and string selectors on
        // ARRAY<STRUCT<...>> keep projecting through the array wrapper until indexed.
        if projected_array {
            if field_name.is_some() && matches!(current, Some(DataType::Struct(_))) {
                // Keep projecting fields through the array of structs.
            } else if matches!(access, Access::Subscript(_)) {
                projected_array = false;
                continue;
            } else {
                return true;
            }
        }
        if field_name.is_some()
            && let Some(DataType::Array(array)) = current
            && matches!(array.element_type(), DataType::Struct(_))
        {
            if target.next().is_none() {
                return true;
            }
            projected_array = true;
            current = Some(array.element_type());
        }
        let Some(segment) = target.next() else {
            return true;
        };
        let fields = match current {
            None => schema,
            Some(DataType::Struct(fields)) => fields,
            Some(DataType::Array(array)) => {
                if matches!(access, Access::Subscript(_)) {
                    current = Some(array.element_type());
                    continue;
                }
                return true;
            }
            Some(DataType::Map(map)) => {
                // Both m.foo and m['foo'] look up a key and return the map value.
                if segment == "key" {
                    return true;
                }
                current = Some(map.value_type());
                continue;
            }
            Some(DataType::Primitive(_) | DataType::Variant(_)) => return true,
        };
        let Some(name) = field_name else {
            return true;
        };
        // A stored expression can predate the current case-sensitivity setting.
        // Respect exact sibling names first, then allow a folded reference.
        if segment != name
            && (fields.field(name).is_some() || !spark_case_insensitive_name_eq(segment, name))
        {
            return false;
        }
        current = fields.field(segment).map(|field| field.data_type());
    }
    // Either path may be a prefix of the other.
    true
}

#[cfg(test)]
mod tests {
    use datafusion_common::Result;

    use super::depends_on;
    use crate::spec::{ArrayType, DataType, PrimitiveType, StructField, StructType};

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
                depends_on(expr, &schema, &path(&["a", "element", "nested", "x"]))?,
                "{expr} should depend on a.element.nested.x"
            );
            assert!(
                !depends_on(expr, &schema, &path(&["a", "element", "nested", "y"]))?,
                "{expr} should not depend on a.element.nested.y"
            );
            assert!(
                !depends_on(expr, &schema, &path(&["a", "element", "other"]))?,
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
                depends_on(expr, &schema, &path(&["a", "element", "b", "element", "x"]))?,
                "{expr} should depend on a.element.b.element.x"
            );
            assert!(
                !depends_on(expr, &schema, &path(&["a", "element", "b", "element", "y"]))?,
                "{expr} should not depend on a.element.b.element.y"
            );
        }
        Ok(())
    }
}
