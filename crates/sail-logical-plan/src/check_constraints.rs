// SPDX-License-Identifier: Apache-2.0

use datafusion_common::Result;
use datafusion_expr::{Expr, LogicalPlan, LogicalPlanBuilder, ScalarUDF, lit, when};
pub use sail_common_datafusion::datasource::{DeltaCheckConstraintExpr, DeltaConstraintViolation};
use sail_function::scalar::misc::raise_error::RaiseError;

const CONSTRAINT_VALID: i8 = 1;

pub fn apply_delta_check_constraint_filter(
    plan: LogicalPlan,
    constraints: &[DeltaCheckConstraintExpr],
    should_validate: Option<Expr>,
) -> Result<LogicalPlan> {
    if constraints.is_empty() {
        return Ok(plan);
    }

    let predicate = delta_check_constraint_predicate(constraints, should_validate)?;
    LogicalPlanBuilder::from(plan).filter(predicate)?.build()
}

pub fn delta_check_constraint_predicate(
    constraints: &[DeltaCheckConstraintExpr],
    should_validate: Option<Expr>,
) -> Result<Expr> {
    let mut validation = build_delta_check_constraint_validation(constraints)?;
    if let Some(should_validate) = should_validate {
        validation = when(should_validate, validation).otherwise(lit(CONSTRAINT_VALID))?;
    }
    Ok(validation.eq(lit(CONSTRAINT_VALID)))
}

fn build_delta_check_constraint_validation(
    constraints: &[DeltaCheckConstraintExpr],
) -> Result<Expr> {
    // Keep the short-circuiting CASE non-Boolean so an error branch cannot be
    // expanded into eagerly evaluated AND/OR predicates by expression simplification.
    let mut validation = lit(CONSTRAINT_VALID);
    for constraint in constraints.iter().rev() {
        let message = match &constraint.violation {
            DeltaConstraintViolation::Check => format!(
                "[DELTA_VIOLATE_CONSTRAINT_WITH_VALUES] CHECK constraint {} ({}) violated.",
                constraint.name, constraint.expression
            ),
            DeltaConstraintViolation::NotNull { column } => format!(
                "[DELTA_NOT_NULL_CONSTRAINT_VIOLATED] NOT NULL constraint violated for column: {column}"
            ),
            DeltaConstraintViolation::ReplaceWhere => format!(
                "[DELTA_REPLACE_WHERE_MISMATCH] Written data does not conform to partial table overwrite condition or constraint '{}'.",
                constraint.expression
            ),
            DeltaConstraintViolation::Invariant { column } => format!(
                "[DELTA_VIOLATE_CONSTRAINT_WITH_VALUES] CHECK constraint {column} ({}) violated.",
                constraint.expression
            ),
        };
        let raise = ScalarUDF::from(RaiseError::new()).call(vec![lit(message)]);
        validation =
            when(Expr::IsTrue(Box::new(constraint.expr.clone())), validation).otherwise(raise)?;
    }
    Ok(validation)
}
