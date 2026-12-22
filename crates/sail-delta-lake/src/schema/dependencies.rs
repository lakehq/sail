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
    let mut projected_arrays = 0;
    let parts = name.parts().iter().map(|part| Access::Field(part.as_ref()));
    for access in parts.chain(extractions.into_iter().rev()) {
        // Both a.x[0] and a[0].x can access a.element.x.
        if matches!(access, Access::Field(_)) {
            while let Some(DataType::Array(array)) = current {
                projected_arrays += 1;
                target.next();
                current = Some(array.element_type());
            }
        } else if projected_arrays > 0 {
            projected_arrays -= 1;
            continue;
        }
        let Some(segment) = target.next() else {
            return true;
        };
        let fields = match current {
            None => schema,
            Some(DataType::Struct(fields)) => fields,
            Some(DataType::Array(array)) => {
                current = Some(array.element_type());
                continue;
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
        let name = match access {
            Access::Field(name) => name,
            Access::Subscript(Expr::Literal(Literal::Utf8 { value: Some(name) })) => name,
            Access::Subscript(_) => return true,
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
