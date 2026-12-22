// SPDX-License-Identifier: Apache-2.0

use std::collections::HashMap;

use datafusion_common::{DataFusionError, Result, plan_err};
use sail_common::spec::Expr;
use sail_common::utils::string::spark_case_insensitive_name_eq;
use sail_sql_analyzer::expression::from_ast_expression;
use sail_sql_analyzer::parser::parse_expression;

use super::manager::is_check_constraint_property;
use crate::spec::{ColumnMetadataKey, MetadataValue, StructType};

/// Widening can change an expression's result for old rows, for example hash(INT)
/// and hash(BIGINT) return different values for the same number.
pub(crate) fn check_type_change(
    configuration: &HashMap<String, String>,
    schema: &StructType,
    path: &[String],
) -> Result<()> {
    for (key, expression) in configuration {
        if is_check_constraint_property(key) && depends_on(expression, path)? {
            return plan_err!(
                "[DELTA_CONSTRAINT_DEPENDENT_COLUMN_CHANGE] Cannot alter column {} because it is referenced by CHECK constraint {key} ({expression})",
                path.join(".")
            );
        }
    }
    for field in schema.fields() {
        if let Some(MetadataValue::String(expression)) =
            field.get_config_value(&ColumnMetadataKey::GenerationExpression)
            && depends_on(expression, path)?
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

fn depends_on(expression: &str, path: &[String]) -> Result<bool> {
    let expr = parse_expression(expression)
        .and_then(from_ast_expression)
        .map_err(|e| {
            DataFusionError::Plan(format!(
                "Cannot check Delta column dependencies in expression '{expression}': {e}"
            ))
        })?;
    Ok(references_path(&expr, path))
}

fn references_path(expr: &Expr, path: &[String]) -> bool {
    let references = |expr| references_path(expr, path);
    match expr {
        // A reference to an enclosing struct or collection also depends on its
        // descendants. Unrelated sibling fields can still change independently.
        Expr::UnresolvedAttribute { name, .. } => name
            .parts()
            .iter()
            .zip(path)
            .all(|(part, target)| spark_case_insensitive_name_eq(part.as_ref(), target)),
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
        Expr::UnresolvedExtractValue { child, extraction } => {
            references(child) || references(extraction)
        }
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
