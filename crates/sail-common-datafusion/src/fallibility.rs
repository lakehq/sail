// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use arrow::datatypes::{DataType, Field, Schema};
use datafusion::functions::core::nullif::NullIfFunc;
use datafusion::physical_expr::expressions::{
    BinaryExpr as PhysicalBinaryExpr, CaseExpr as PhysicalCaseExpr, CastExpr as PhysicalCastExpr,
    Column as PhysicalColumn, Literal as PhysicalLiteral, NegativeExpr as PhysicalNegativeExpr,
    NotExpr as PhysicalNotExpr, TryCastExpr as PhysicalTryCastExpr,
};
use datafusion::physical_expr::{HigherOrderFunctionExpr, PhysicalExpr, ScalarFunctionExpr};
use datafusion_common::{Column, DFSchema, ScalarValue};
use datafusion_expr::expr::{BinaryExpr, Case, Cast, HigherOrderFunction, ScalarFunction};
use datafusion_expr::{
    Expr, ExprSchemable, HigherOrderUDF, Operator, ScalarUDF, ScalarUDFImpl, Volatility,
};

use crate::data_type::{
    CastSemantics, is_positive_finite_scalar, is_safe_divisor_scalar, is_zero_scalar,
    unwrap_dictionary_and_ree,
};
use crate::udf::{MetadataPreservingScalarUdf, PreserveTypeMetadataUdf, SailBarrier};

/// Call-site argument metadata passed to [`SailScalarUdfFallibility::can_fail`].
pub struct ScalarUdfFallibilityArgs<'a> {
    pub arg_types: &'a [DataType],
    pub arg_nullable: &'a [bool],
    pub scalar_args: &'a [Option<&'a ScalarValue>],
    pub ansi_mode: bool,
}

/// Trait implemented by Sail scalar UDFs that can raise runtime execution errors on valid schemas.
pub trait SailScalarUdfFallibility: ScalarUDFImpl {
    /// Matches Spark's opt-in `Expression.throwable` (`raise_error` / `assert_true`).
    fn is_throwable(&self) -> bool {
        false
    }

    /// Returns `true` when evaluating this UDF on row values matching `args` can raise an error.
    fn can_fail(&self, args: &ScalarUdfFallibilityArgs<'_>) -> bool;
}

pub type UdfFallibilityOverride = fn(&ScalarUDF, &ScalarUdfFallibilityArgs<'_>) -> Option<bool>;

pub type LogicalColumnResolver<'a> = &'a dyn Fn(&Column) -> Option<(&'a Expr, &'a DFSchema)>;

pub type PhysicalColumnResolver<'a> =
    &'a dyn Fn(usize) -> Option<(&'a Arc<dyn PhysicalExpr>, &'a Schema)>;

fn peel_udf_wrappers(mut udf: &ScalarUDF) -> &ScalarUDF {
    while let Some(wrapper) = udf.inner().downcast_ref::<MetadataPreservingScalarUdf>() {
        udf = wrapper.inner_udf().as_ref();
    }
    udf
}

fn is_comparison_op(op: Operator) -> bool {
    matches!(
        op,
        Operator::Eq
            | Operator::NotEq
            | Operator::Lt
            | Operator::LtEq
            | Operator::Gt
            | Operator::GtEq
            | Operator::IsDistinctFrom
            | Operator::IsNotDistinctFrom
    )
}

fn is_implicit_float_decimal_comparison_cast(src_dt: &DataType, dst_dt: &DataType) -> bool {
    matches!(
        (
            unwrap_dictionary_and_ree(src_dt),
            unwrap_dictionary_and_ree(dst_dt)
        ),
        (
            DataType::Float32,
            DataType::Decimal128(14, 7) | DataType::Decimal128(30, 15)
        ) | (DataType::Float64, DataType::Decimal128(30, 15))
    )
}

fn is_window_ranking_column_name(name: &str) -> bool {
    name.starts_with("rank(")
        || name.starts_with("dense_rank(")
        || name.starts_with("row_number(")
        || name.starts_with("ntile(")
}

fn decimal_precision_scale(dt: &DataType) -> Option<(u8, i8)> {
    match unwrap_dictionary_and_ree(dt) {
        DataType::Decimal32(p, s)
        | DataType::Decimal64(p, s)
        | DataType::Decimal128(p, s)
        | DataType::Decimal256(p, s) => Some((*p, *s)),
        _ => None,
    }
}

fn primitive_max_digits(dt: &DataType) -> Option<(i32, i32)> {
    match unwrap_dictionary_and_ree(dt) {
        DataType::Boolean => Some((1, 0)),
        DataType::Int8 | DataType::UInt8 => Some((3, 0)),
        DataType::Int16 | DataType::UInt16 => Some((5, 0)),
        DataType::Int32 | DataType::UInt32 => Some((10, 0)),
        DataType::Int64 => Some((19, 0)),
        DataType::UInt64 => Some((20, 0)),
        DataType::Decimal32(p, s)
        | DataType::Decimal64(p, s)
        | DataType::Decimal128(p, s)
        | DataType::Decimal256(p, s) => Some((i32::from(*p) - i32::from(*s), i32::from(*s).max(0))),
        _ => None,
    }
}

fn is_negative_finite_scalar(scalar: &ScalarValue) -> bool {
    use arrow::datatypes::i256;
    match scalar {
        ScalarValue::Int8(Some(v)) => *v < 0,
        ScalarValue::Int16(Some(v)) => *v < 0,
        ScalarValue::Int32(Some(v)) => *v < 0,
        ScalarValue::Int64(Some(v)) => *v < 0,
        ScalarValue::Decimal32(Some(v), _, _) => *v < 0,
        ScalarValue::Decimal64(Some(v), _, _) => *v < 0,
        ScalarValue::Decimal128(Some(v), _, _) => *v < 0,
        ScalarValue::Decimal256(Some(v), _, _) => *v < i256::ZERO,
        ScalarValue::Float16(Some(v)) => {
            let f = v.to_f32();
            f.is_finite() && f < 0.0
        }
        ScalarValue::Float32(Some(v)) => v.is_finite() && *v < 0.0,
        ScalarValue::Float64(Some(v)) => v.is_finite() && *v < 0.0,
        _ => false,
    }
}

fn is_non_negative_finite_scalar(scalar: &ScalarValue) -> bool {
    is_zero_scalar(scalar) || is_positive_finite_scalar(scalar)
}

fn is_non_positive_finite_scalar(scalar: &ScalarValue) -> bool {
    is_zero_scalar(scalar) || is_negative_finite_scalar(scalar)
}

fn is_lossless_numeric_guard_cast(src_dt: &DataType, dst_dt: &DataType) -> bool {
    let s = unwrap_dictionary_and_ree(src_dt);
    let d = unwrap_dictionary_and_ree(dst_dt);
    if s == d {
        return true;
    }
    if let (Some((si, sf)), Some((di, df))) = (primitive_max_digits(s), primitive_max_digits(d)) {
        return di >= si && df >= sf && (d.is_floating() || !s.is_unsigned_integer() || di > si);
    }
    matches!(
        (s, d),
        (
            DataType::Int8
                | DataType::Int16
                | DataType::Int32
                | DataType::UInt8
                | DataType::UInt16
                | DataType::UInt32
                | DataType::Float16
                | DataType::Float32,
            DataType::Float64
        ) | (
            DataType::Int8
                | DataType::Int16
                | DataType::UInt8
                | DataType::UInt16
                | DataType::Float16,
            DataType::Float32
        )
    )
}

// ============================================================================
// Logical Expr Fallibility
// ============================================================================

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
enum LogicalGuardKind {
    NonZero(Expr),
    Positive(Expr),
    Negative(Expr),
}

fn peel_logical_numeric_cast<'a>(mut expr: &'a Expr, schema: &DFSchema) -> &'a Expr {
    while let Expr::Cast(Cast { expr: inner, field }) = expr {
        let Ok(src_dt) = inner.get_type(schema) else {
            break;
        };
        if is_lossless_numeric_guard_cast(&src_dt, field.data_type()) {
            expr = inner.as_ref();
        } else {
            break;
        }
    }
    expr
}

fn extract_logical_literal(mut expr: &Expr) -> Option<&ScalarValue> {
    loop {
        match expr {
            Expr::Literal(sv, _) => return Some(sv),
            Expr::Cast(c) => expr = c.expr.as_ref(),
            Expr::TryCast(c) => expr = c.expr.as_ref(),
            Expr::Alias(a) => expr = a.expr.as_ref(),
            _ => return None,
        }
    }
}

fn extract_logical_positive_guards(
    cond: &Expr,
    schema: &DFSchema,
    out: &mut Vec<LogicalGuardKind>,
) {
    match cond {
        Expr::Alias(a) => extract_logical_positive_guards(&a.expr, schema, out),
        Expr::Not(inner) => extract_logical_negated_guards(inner, schema, out),
        Expr::BinaryExpr(BinaryExpr { left, op, right }) => match op {
            Operator::And => {
                extract_logical_positive_guards(left, schema, out);
                extract_logical_positive_guards(right, schema, out);
            }
            Operator::NotEq => {
                if extract_logical_literal(right).is_some_and(is_zero_scalar) {
                    out.push(LogicalGuardKind::NonZero(
                        peel_logical_numeric_cast(left, schema).clone(),
                    ));
                } else if extract_logical_literal(left).is_some_and(is_zero_scalar) {
                    out.push(LogicalGuardKind::NonZero(
                        peel_logical_numeric_cast(right, schema).clone(),
                    ));
                }
            }
            Operator::Gt => {
                if extract_logical_literal(right).is_some_and(is_non_negative_finite_scalar) {
                    out.push(LogicalGuardKind::Positive(
                        peel_logical_numeric_cast(left, schema).clone(),
                    ));
                } else if extract_logical_literal(left).is_some_and(is_non_positive_finite_scalar) {
                    out.push(LogicalGuardKind::Negative(
                        peel_logical_numeric_cast(right, schema).clone(),
                    ));
                }
            }
            Operator::GtEq => {
                if extract_logical_literal(right).is_some_and(is_positive_finite_scalar) {
                    out.push(LogicalGuardKind::Positive(
                        peel_logical_numeric_cast(left, schema).clone(),
                    ));
                } else if extract_logical_literal(left).is_some_and(is_negative_finite_scalar) {
                    out.push(LogicalGuardKind::Negative(
                        peel_logical_numeric_cast(right, schema).clone(),
                    ));
                }
            }
            Operator::Lt => {
                if extract_logical_literal(right).is_some_and(is_non_positive_finite_scalar) {
                    out.push(LogicalGuardKind::Negative(
                        peel_logical_numeric_cast(left, schema).clone(),
                    ));
                } else if extract_logical_literal(left).is_some_and(is_non_negative_finite_scalar) {
                    out.push(LogicalGuardKind::Positive(
                        peel_logical_numeric_cast(right, schema).clone(),
                    ));
                }
            }
            Operator::LtEq => {
                if extract_logical_literal(right).is_some_and(is_negative_finite_scalar) {
                    out.push(LogicalGuardKind::Negative(
                        peel_logical_numeric_cast(left, schema).clone(),
                    ));
                } else if extract_logical_literal(left).is_some_and(is_positive_finite_scalar) {
                    out.push(LogicalGuardKind::Positive(
                        peel_logical_numeric_cast(right, schema).clone(),
                    ));
                }
            }
            _ => {}
        },
        _ => {}
    }
}

fn extract_logical_negated_guards(cond: &Expr, schema: &DFSchema, out: &mut Vec<LogicalGuardKind>) {
    match cond {
        Expr::Alias(a) => extract_logical_negated_guards(&a.expr, schema, out),
        Expr::Not(inner) => extract_logical_positive_guards(inner, schema, out),
        Expr::BinaryExpr(BinaryExpr { left, op, right }) => {
            if *op == Operator::Eq {
                if extract_logical_literal(right).is_some_and(is_zero_scalar) {
                    out.push(LogicalGuardKind::NonZero(
                        peel_logical_numeric_cast(left, schema).clone(),
                    ));
                } else if extract_logical_literal(left).is_some_and(is_zero_scalar) {
                    out.push(LogicalGuardKind::NonZero(
                        peel_logical_numeric_cast(right, schema).clone(),
                    ));
                }
            } else if *op == Operator::Or {
                extract_logical_negated_guards(left, schema, out);
                extract_logical_negated_guards(right, schema, out);
            }
        }
        _ => {}
    }
}

fn logical_guards_prove_nonzero(
    target: &Expr,
    schema: &DFSchema,
    guards: &[LogicalGuardKind],
) -> bool {
    let peeled = peel_logical_numeric_cast(target, schema);
    guards.iter().any(|g| match g {
        LogicalGuardKind::NonZero(e)
        | LogicalGuardKind::Positive(e)
        | LogicalGuardKind::Negative(e) => e == peeled || e == target,
    })
}

fn logical_guards_prove_safe_divisor(
    divisor: &Expr,
    divisor_dt: &DataType,
    schema: &DFSchema,
    guards: &[LogicalGuardKind],
) -> bool {
    let peeled_divisor = match divisor {
        Expr::Case(Case {
            expr: None,
            when_then_expr,
            else_expr: Some(else_e),
        }) if when_then_expr.len() == 1
            && when_then_expr
                .first()
                .is_some_and(|(w, _)| logical_when_contradicted_by_guards(w, schema, guards)) =>
        {
            else_e.as_ref()
        }
        other => other,
    };
    let peeled = peel_logical_numeric_cast(peeled_divisor, schema);
    let is_signed_int = matches!(
        unwrap_dictionary_and_ree(divisor_dt),
        DataType::Int8 | DataType::Int16 | DataType::Int32 | DataType::Int64
    );
    guards.iter().any(|g| match g {
        LogicalGuardKind::Positive(e) => e == peeled || e == peeled_divisor,
        LogicalGuardKind::Negative(e) | LogicalGuardKind::NonZero(e) => {
            !is_signed_int && (e == peeled || e == peeled_divisor)
        }
    })
}

fn logical_when_contradicted_by_guards(
    when_expr: &Expr,
    schema: &DFSchema,
    guards: &[LogicalGuardKind],
) -> bool {
    match when_expr {
        Expr::Alias(a) => logical_when_contradicted_by_guards(&a.expr, schema, guards),
        Expr::BinaryExpr(BinaryExpr { left, op, right }) if *op == Operator::Eq => {
            if extract_logical_literal(right).is_some_and(is_zero_scalar) {
                logical_guards_prove_nonzero(left, schema, guards)
            } else if extract_logical_literal(left).is_some_and(is_zero_scalar) {
                logical_guards_prove_nonzero(right, schema, guards)
            } else {
                false
            }
        }
        _ => false,
    }
}

fn logical_expr_max_decimal_digits(
    expr: &Expr,
    schema: &DFSchema,
    depth: u8,
) -> Option<(i32, i32)> {
    if depth > 8 {
        return None;
    }
    match expr {
        Expr::Alias(a) => logical_expr_max_decimal_digits(&a.expr, schema, depth + 1),
        Expr::Column(_) | Expr::Literal(_, _) => {
            let dt = expr.get_type(schema).ok()?;
            primitive_max_digits(&dt)
        }
        Expr::Cast(Cast { expr: inner, field }) => {
            let (ii, ifrac) = logical_expr_max_decimal_digits(inner, schema, depth + 1)?;
            let (di, dfrac) = primitive_max_digits(field.data_type())?;
            (di >= ii && dfrac >= ifrac).then_some((ii, dfrac))
        }
        Expr::BinaryExpr(BinaryExpr { left, op, right }) => {
            let (li, lf) = logical_expr_max_decimal_digits(left, schema, depth + 1)?;
            let (ri, rf) = logical_expr_max_decimal_digits(right, schema, depth + 1)?;
            match op {
                Operator::Plus | Operator::Minus => Some((li.max(ri) + 1, lf.max(rf))),
                _ => None,
            }
        }
        _ => {
            let dt = expr.get_type(schema).ok()?;
            primitive_max_digits(&dt)
        }
    }
}

fn is_logical_nullif_zero(expr: &Expr) -> bool {
    let Expr::ScalarFunction(sf) = expr else {
        return false;
    };
    let udf = peel_udf_wrappers(&sf.func);
    udf.inner().is::<NullIfFunc>()
        && sf
            .args
            .get(1)
            .and_then(extract_logical_literal)
            .is_some_and(is_zero_scalar)
}

/// Evaluates whether logical `expr` can fail at runtime under `ansi_mode`, optionally resolving
/// column references through child projections (`col_resolver`).
pub fn logical_expr_can_fail_with(
    expr: &Expr,
    schema: &DFSchema,
    ansi_mode: bool,
    udf_override: Option<UdfFallibilityOverride>,
    col_resolver: Option<LogicalColumnResolver<'_>>,
) -> bool {
    if let Some(resolve) = col_resolver
        && let Some((substituted, child_schema)) = substitute_logical_columns(expr, resolve)
    {
        let mut guards = Vec::new();
        return logical_can_fail_rec(
            &substituted,
            child_schema,
            ansi_mode,
            udf_override,
            None,
            &mut guards,
            false,
            0,
        );
    }
    let mut guards = Vec::new();
    logical_can_fail_rec(
        expr,
        schema,
        ansi_mode,
        udf_override,
        col_resolver,
        &mut guards,
        false,
        0,
    )
}

fn substitute_logical_columns<'a>(
    expr: &Expr,
    resolve: LogicalColumnResolver<'a>,
) -> Option<(Expr, &'a DFSchema)> {
    use datafusion_common::tree_node::{Transformed, TreeNode as _};

    let mut target_schema: Option<&'a DFSchema> = None;
    let mut any_resolved = false;
    let mut mismatch = false;
    let transformed = expr
        .clone()
        .transform_up(|node| match node {
            Expr::Column(ref col) => {
                if let Some((resolved, child_schema)) = resolve(col) {
                    if let Some(prev) = target_schema {
                        if !std::ptr::eq(prev, child_schema) {
                            mismatch = true;
                            return Ok(Transformed::no(node));
                        }
                    } else {
                        target_schema = Some(child_schema);
                    }
                    any_resolved = true;
                    Ok(Transformed::yes(resolved.clone()))
                } else {
                    mismatch = true;
                    Ok(Transformed::no(node))
                }
            }
            other => Ok(Transformed::no(other)),
        })
        .ok()?;
    if !any_resolved || mismatch {
        return None;
    }
    Some((transformed.data, target_schema?))
}

fn logical_can_fail_rec(
    expr: &Expr,
    schema: &DFSchema,
    ansi_mode: bool,
    udf_override: Option<UdfFallibilityOverride>,
    col_resolver: Option<LogicalColumnResolver<'_>>,
    guards: &mut Vec<LogicalGuardKind>,
    in_comparison_operand: bool,
    col_depth: u8,
) -> bool {
    match expr {
        Expr::Alias(a) => logical_can_fail_rec(
            &a.expr,
            schema,
            ansi_mode,
            udf_override,
            col_resolver,
            guards,
            in_comparison_operand,
            col_depth,
        ),
        Expr::Column(col) => {
            if col_depth < 4
                && let Some(resolve) = col_resolver
                && let Some((resolved_expr, child_schema)) = resolve(col)
            {
                let mut child_guards = Vec::new();
                return logical_can_fail_rec(
                    resolved_expr,
                    child_schema,
                    ansi_mode,
                    udf_override,
                    None,
                    &mut child_guards,
                    in_comparison_operand,
                    col_depth + 1,
                );
            }
            false
        }
        Expr::Literal(_, _)
        | Expr::OuterReferenceColumn(_, _)
        | Expr::ScalarVariable(_, _)
        | Expr::Placeholder(_)
        | Expr::LambdaVariable(_) => false,
        Expr::TryCast(tc) => logical_can_fail_rec(
            &tc.expr,
            schema,
            ansi_mode,
            udf_override,
            col_resolver,
            guards,
            false,
            col_depth,
        ),
        Expr::Cast(Cast { expr: inner, field }) => {
            if logical_can_fail_rec(
                inner,
                schema,
                ansi_mode,
                udf_override,
                col_resolver,
                guards,
                false,
                col_depth,
            ) {
                return true;
            }
            let Ok((_, src_field)) = inner.to_field(schema) else {
                return true;
            };
            if in_comparison_operand
                && is_implicit_float_decimal_comparison_cast(
                    src_field.data_type(),
                    field.data_type(),
                )
            {
                return false;
            }
            if matches!(
                (src_field.data_type(), field.data_type()),
                (DataType::UInt64, DataType::Int32 | DataType::Int64)
            ) && matches!(inner.as_ref(), Expr::Column(c) if is_window_ranking_column_name(&c.name))
            {
                return false;
            }
            if let Some((dst_p, dst_s)) = decimal_precision_scale(field.data_type())
                && dst_s >= 0
                && let Some((max_int, _)) = logical_expr_max_decimal_digits(inner, schema, 0)
                && i32::from(dst_p) - i32::from(dst_s) >= max_int
            {
                return false;
            }
            CastSemantics::classify(src_field.as_ref(), field.as_ref(), None).can_fail(true, false)
        }
        Expr::Negative(inner) => {
            if logical_can_fail_rec(
                inner,
                schema,
                ansi_mode,
                udf_override,
                col_resolver,
                guards,
                false,
                col_depth,
            ) {
                return true;
            }
            let Ok(dt) = inner.get_type(schema) else {
                return ansi_mode;
            };
            matches!(
                unwrap_dictionary_and_ree(&dt),
                DataType::Duration(_) | DataType::Interval(_)
            ) || (ansi_mode
                && matches!(
                    unwrap_dictionary_and_ree(&dt),
                    DataType::Int8 | DataType::Int16 | DataType::Int32 | DataType::Int64
                ))
        }
        Expr::Case(Case {
            expr: base,
            when_then_expr,
            else_expr,
        }) => {
            if let Some(b) = base
                && logical_can_fail_rec(
                    b,
                    schema,
                    ansi_mode,
                    udf_override,
                    col_resolver,
                    guards,
                    false,
                    col_depth,
                )
            {
                return true;
            }
            let saved_len = guards.len();
            let mut failed = false;
            for (w, t) in when_then_expr {
                if logical_can_fail_rec(
                    w,
                    schema,
                    ansi_mode,
                    udf_override,
                    col_resolver,
                    guards,
                    false,
                    col_depth,
                ) {
                    failed = true;
                    break;
                }
                if base.is_none() && logical_when_contradicted_by_guards(w, schema, guards) {
                    continue;
                }
                let branch_saved = guards.len();
                if base.is_none() {
                    extract_logical_positive_guards(w, schema, guards);
                }
                let then_failed = logical_can_fail_rec(
                    t,
                    schema,
                    ansi_mode,
                    udf_override,
                    col_resolver,
                    guards,
                    false,
                    col_depth,
                );
                guards.truncate(branch_saved);
                if then_failed {
                    failed = true;
                    break;
                }
                if base.is_none() {
                    extract_logical_negated_guards(w, schema, guards);
                } else if let Some(b) = base
                    && extract_logical_literal(w).is_some_and(is_zero_scalar)
                {
                    guards.push(LogicalGuardKind::NonZero(
                        peel_logical_numeric_cast(b, schema).clone(),
                    ));
                }
            }
            if !failed && let Some(e) = else_expr {
                failed = logical_can_fail_rec(
                    e,
                    schema,
                    ansi_mode,
                    udf_override,
                    col_resolver,
                    guards,
                    false,
                    col_depth,
                );
            }
            guards.truncate(saved_len);
            failed
        }
        Expr::BinaryExpr(BinaryExpr { left, op, right }) => {
            let cmp_operand = is_comparison_op(*op);
            if logical_can_fail_rec(
                left,
                schema,
                ansi_mode,
                udf_override,
                col_resolver,
                guards,
                cmp_operand,
                col_depth,
            ) {
                return true;
            }
            let saved_len = guards.len();
            if *op == Operator::And {
                extract_logical_positive_guards(left, schema, guards);
            } else if *op == Operator::Or {
                extract_logical_negated_guards(left, schema, guards);
            }
            let right_failed = logical_can_fail_rec(
                right,
                schema,
                ansi_mode,
                udf_override,
                col_resolver,
                guards,
                cmp_operand,
                col_depth,
            );
            let op_failed = if right_failed {
                true
            } else {
                match op {
                    Operator::Divide | Operator::Modulo => {
                        let rhs_dt = right.get_type(schema).unwrap_or(DataType::Int64);
                        let raw_dt = unwrap_dictionary_and_ree(&rhs_dt);
                        !(matches!(
                            raw_dt,
                            DataType::Float16 | DataType::Float32 | DataType::Float64
                        ) || extract_logical_literal(right).is_some_and(is_safe_divisor_scalar)
                            || (!raw_dt.is_signed_integer() && is_logical_nullif_zero(right))
                            || logical_guards_prove_safe_divisor(right, raw_dt, schema, guards))
                    }
                    Operator::Plus | Operator::Minus | Operator::Multiply => {
                        let is_iv = |dt: &DataType| {
                            matches!(
                                unwrap_dictionary_and_ree(dt),
                                DataType::Duration(_) | DataType::Interval(_)
                            )
                        };
                        left.get_type(schema).map_or(true, |dt| is_iv(&dt))
                            || right.get_type(schema).map_or(true, |dt| is_iv(&dt))
                    }
                    _ => false,
                }
            };
            guards.truncate(saved_len);
            op_failed
        }
        Expr::ScalarFunction(ScalarFunction { func, args }) => {
            if func.inner().is::<SailBarrier>() {
                return args.first().is_some_and(|inner| {
                    logical_can_fail_rec(
                        inner,
                        schema,
                        ansi_mode,
                        udf_override,
                        col_resolver,
                        guards,
                        in_comparison_operand,
                        col_depth,
                    )
                });
            }
            if func.inner().is::<PreserveTypeMetadataUdf>() {
                return args.first().is_some_and(|inner| {
                    logical_can_fail_rec(
                        inner,
                        schema,
                        ansi_mode,
                        udf_override,
                        col_resolver,
                        guards,
                        in_comparison_operand,
                        col_depth,
                    )
                });
            }
            for arg in args {
                if logical_can_fail_rec(
                    arg,
                    schema,
                    ansi_mode,
                    udf_override,
                    col_resolver,
                    guards,
                    false,
                    col_depth,
                ) {
                    return true;
                }
            }
            let peeled = peel_udf_wrappers(func);
            let mut arg_types = Vec::with_capacity(args.len());
            let mut arg_nullable = Vec::with_capacity(args.len());
            let mut scalar_args = Vec::with_capacity(args.len());
            for arg in args {
                match arg.to_field(schema) {
                    Ok((_, f)) => {
                        arg_types.push(f.data_type().clone());
                        arg_nullable.push(f.is_nullable());
                    }
                    Err(_) => {
                        arg_types.push(DataType::Null);
                        arg_nullable.push(true);
                    }
                }
                scalar_args.push(extract_logical_literal(arg));
            }
            let call_args = ScalarUdfFallibilityArgs {
                arg_types: &arg_types,
                arg_nullable: &arg_nullable,
                scalar_args: &scalar_args,
                ansi_mode,
            };
            if let Some(resolver) = udf_override
                && let Some(can_fail) = resolver(peeled, &call_args)
            {
                return can_fail;
            }
            builtin_udf_can_fail(peeled, &call_args)
        }
        Expr::HigherOrderFunction(HigherOrderFunction { func, .. }) => {
            if higher_order_udf_can_fail(func, ansi_mode) {
                return true;
            }
            use datafusion_common::tree_node::{TreeNode as _, TreeNodeRecursion};
            let mut child_failed = false;
            let _ = expr.apply_children(|child| {
                if logical_can_fail_rec(
                    child,
                    schema,
                    ansi_mode,
                    udf_override,
                    col_resolver,
                    guards,
                    false,
                    col_depth,
                ) {
                    child_failed = true;
                    Ok(TreeNodeRecursion::Stop)
                } else {
                    Ok(TreeNodeRecursion::Continue)
                }
            });
            child_failed
        }
        _ => {
            use datafusion_common::tree_node::{TreeNode as _, TreeNodeRecursion};
            let mut child_failed = false;
            let _ = expr.apply_children(|child| {
                if logical_can_fail_rec(
                    child,
                    schema,
                    ansi_mode,
                    udf_override,
                    col_resolver,
                    guards,
                    false,
                    col_depth,
                ) {
                    child_failed = true;
                    Ok(TreeNodeRecursion::Stop)
                } else {
                    Ok(TreeNodeRecursion::Continue)
                }
            });
            child_failed
        }
    }
}

// ============================================================================
// Physical Expr Fallibility & Volatility
// ============================================================================

#[derive(Clone, Debug)]
enum PhysicalGuardKind {
    NonZero(Arc<dyn PhysicalExpr>),
    Positive(Arc<dyn PhysicalExpr>),
    Negative(Arc<dyn PhysicalExpr>),
}

fn peel_physical_numeric_cast<'a>(
    mut expr: &'a Arc<dyn PhysicalExpr>,
    schema: &Schema,
) -> &'a Arc<dyn PhysicalExpr> {
    while let Some(cast) = expr.downcast_ref::<PhysicalCastExpr>() {
        let Ok(src_dt) = cast.expr().data_type(schema) else {
            break;
        };
        if is_lossless_numeric_guard_cast(&src_dt, cast.cast_type()) {
            expr = cast.expr();
        } else {
            break;
        }
    }
    expr
}

fn extract_physical_literal(mut expr: &Arc<dyn PhysicalExpr>) -> Option<&ScalarValue> {
    loop {
        if let Some(lit) = expr.downcast_ref::<PhysicalLiteral>() {
            return Some(lit.value());
        }
        if let Some(c) = expr.downcast_ref::<PhysicalCastExpr>() {
            expr = c.expr();
            continue;
        }
        if let Some(c) = expr.downcast_ref::<PhysicalTryCastExpr>() {
            expr = c.expr();
            continue;
        }
        return None;
    }
}

fn extract_physical_positive_guards(
    cond: &Arc<dyn PhysicalExpr>,
    schema: &Schema,
    out: &mut Vec<PhysicalGuardKind>,
) {
    if let Some(not_e) = cond.downcast_ref::<PhysicalNotExpr>() {
        extract_physical_negated_guards(not_e.arg(), schema, out);
        return;
    }
    let Some(bin) = cond.downcast_ref::<PhysicalBinaryExpr>() else {
        return;
    };
    let (left, right) = (bin.left(), bin.right());
    match bin.op() {
        Operator::And => {
            extract_physical_positive_guards(left, schema, out);
            extract_physical_positive_guards(right, schema, out);
        }
        Operator::NotEq => {
            if extract_physical_literal(right).is_some_and(is_zero_scalar) {
                out.push(PhysicalGuardKind::NonZero(Arc::clone(
                    peel_physical_numeric_cast(left, schema),
                )));
            } else if extract_physical_literal(left).is_some_and(is_zero_scalar) {
                out.push(PhysicalGuardKind::NonZero(Arc::clone(
                    peel_physical_numeric_cast(right, schema),
                )));
            }
        }
        Operator::Gt => {
            if extract_physical_literal(right).is_some_and(is_non_negative_finite_scalar) {
                out.push(PhysicalGuardKind::Positive(Arc::clone(
                    peel_physical_numeric_cast(left, schema),
                )));
            } else if extract_physical_literal(left).is_some_and(is_non_positive_finite_scalar) {
                out.push(PhysicalGuardKind::Negative(Arc::clone(
                    peel_physical_numeric_cast(right, schema),
                )));
            }
        }
        Operator::GtEq => {
            if extract_physical_literal(right).is_some_and(is_positive_finite_scalar) {
                out.push(PhysicalGuardKind::Positive(Arc::clone(
                    peel_physical_numeric_cast(left, schema),
                )));
            } else if extract_physical_literal(left).is_some_and(is_negative_finite_scalar) {
                out.push(PhysicalGuardKind::Negative(Arc::clone(
                    peel_physical_numeric_cast(right, schema),
                )));
            }
        }
        Operator::Lt => {
            if extract_physical_literal(right).is_some_and(is_non_positive_finite_scalar) {
                out.push(PhysicalGuardKind::Negative(Arc::clone(
                    peel_physical_numeric_cast(left, schema),
                )));
            } else if extract_physical_literal(left).is_some_and(is_non_negative_finite_scalar) {
                out.push(PhysicalGuardKind::Positive(Arc::clone(
                    peel_physical_numeric_cast(right, schema),
                )));
            }
        }
        Operator::LtEq => {
            if extract_physical_literal(right).is_some_and(is_negative_finite_scalar) {
                out.push(PhysicalGuardKind::Negative(Arc::clone(
                    peel_physical_numeric_cast(left, schema),
                )));
            } else if extract_physical_literal(left).is_some_and(is_positive_finite_scalar) {
                out.push(PhysicalGuardKind::Positive(Arc::clone(
                    peel_physical_numeric_cast(right, schema),
                )));
            }
        }
        _ => {}
    }
}

fn extract_physical_negated_guards(
    cond: &Arc<dyn PhysicalExpr>,
    schema: &Schema,
    out: &mut Vec<PhysicalGuardKind>,
) {
    if let Some(not_e) = cond.downcast_ref::<PhysicalNotExpr>() {
        extract_physical_positive_guards(not_e.arg(), schema, out);
        return;
    }
    let Some(bin) = cond.downcast_ref::<PhysicalBinaryExpr>() else {
        return;
    };
    let (left, right) = (bin.left(), bin.right());
    if *bin.op() == Operator::Eq {
        if extract_physical_literal(right).is_some_and(is_zero_scalar) {
            out.push(PhysicalGuardKind::NonZero(Arc::clone(
                peel_physical_numeric_cast(left, schema),
            )));
        } else if extract_physical_literal(left).is_some_and(is_zero_scalar) {
            out.push(PhysicalGuardKind::NonZero(Arc::clone(
                peel_physical_numeric_cast(right, schema),
            )));
        }
    } else if *bin.op() == Operator::Or {
        extract_physical_negated_guards(left, schema, out);
        extract_physical_negated_guards(right, schema, out);
    }
}

fn physical_guards_prove_nonzero(
    target: &Arc<dyn PhysicalExpr>,
    schema: &Schema,
    guards: &[PhysicalGuardKind],
) -> bool {
    let peeled = peel_physical_numeric_cast(target, schema);
    guards.iter().any(|g| match g {
        PhysicalGuardKind::NonZero(e)
        | PhysicalGuardKind::Positive(e)
        | PhysicalGuardKind::Negative(e) => e.eq(peeled) || e.eq(target),
    })
}

fn physical_when_contradicted_by_guards(
    when_expr: &Arc<dyn PhysicalExpr>,
    schema: &Schema,
    guards: &[PhysicalGuardKind],
) -> bool {
    let Some(bin) = when_expr.downcast_ref::<PhysicalBinaryExpr>() else {
        return false;
    };
    if *bin.op() != Operator::Eq {
        return false;
    }
    if extract_physical_literal(bin.right()).is_some_and(is_zero_scalar) {
        physical_guards_prove_nonzero(bin.left(), schema, guards)
    } else if extract_physical_literal(bin.left()).is_some_and(is_zero_scalar) {
        physical_guards_prove_nonzero(bin.right(), schema, guards)
    } else {
        false
    }
}

fn physical_guards_prove_safe_divisor(
    divisor: &Arc<dyn PhysicalExpr>,
    divisor_dt: &DataType,
    schema: &Schema,
    guards: &[PhysicalGuardKind],
) -> bool {
    let mut peeled_divisor = divisor;
    if let Some(case_e) = divisor.downcast_ref::<PhysicalCaseExpr>()
        && case_e.expr().is_none()
        && case_e.when_then_expr().len() == 1
        && let Some(else_e) = case_e.else_expr()
        && case_e
            .when_then_expr()
            .first()
            .is_some_and(|(w, _)| physical_when_contradicted_by_guards(w, schema, guards))
    {
        peeled_divisor = else_e;
    }
    let peeled = peel_physical_numeric_cast(peeled_divisor, schema);
    let is_signed_int = matches!(
        unwrap_dictionary_and_ree(divisor_dt),
        DataType::Int8 | DataType::Int16 | DataType::Int32 | DataType::Int64
    );
    guards.iter().any(|g| match g {
        PhysicalGuardKind::Positive(e) => e.eq(peeled) || e.eq(peeled_divisor),
        PhysicalGuardKind::Negative(e) | PhysicalGuardKind::NonZero(e) => {
            !is_signed_int && (e.eq(peeled) || e.eq(peeled_divisor))
        }
    })
}

fn physical_expr_max_decimal_digits(
    expr: &Arc<dyn PhysicalExpr>,
    schema: &Schema,
    depth: u8,
) -> Option<(i32, i32)> {
    if depth > 8 {
        return None;
    }
    if let Some(cast) = expr.downcast_ref::<PhysicalCastExpr>() {
        let (ii, ifrac) = physical_expr_max_decimal_digits(cast.expr(), schema, depth + 1)?;
        let (di, dfrac) = primitive_max_digits(cast.cast_type())?;
        return (di >= ii && dfrac >= ifrac).then_some((ii, dfrac));
    }
    if let Some(bin) = expr.downcast_ref::<PhysicalBinaryExpr>() {
        let (li, lf) = physical_expr_max_decimal_digits(bin.left(), schema, depth + 1)?;
        let (ri, rf) = physical_expr_max_decimal_digits(bin.right(), schema, depth + 1)?;
        return match bin.op() {
            Operator::Plus | Operator::Minus => Some((li.max(ri) + 1, lf.max(rf))),
            _ => None,
        };
    }
    let dt = expr.data_type(schema).ok()?;
    primitive_max_digits(&dt)
}

fn is_physical_nullif_zero(expr: &Arc<dyn PhysicalExpr>) -> bool {
    let Some(sf) = expr.downcast_ref::<ScalarFunctionExpr>() else {
        return false;
    };
    let udf = peel_udf_wrappers(sf.fun());
    udf.inner().is::<NullIfFunc>()
        && sf
            .args()
            .get(1)
            .and_then(extract_physical_literal)
            .is_some_and(is_zero_scalar)
}

/// Returns `true` if physical `expr` contains any volatile scalar function call.
pub fn physical_expr_is_volatile(expr: &Arc<dyn PhysicalExpr>) -> bool {
    use datafusion_common::tree_node::TreeNode as _;

    expr.exists(|node| {
        if let Some(sf) = node.downcast_ref::<ScalarFunctionExpr>() {
            return Ok(sf.fun().signature().volatility == Volatility::Volatile);
        }
        if let Some(hof) = node.downcast_ref::<HigherOrderFunctionExpr>() {
            return Ok(hof.fun().signature().volatility == Volatility::Volatile);
        }
        Ok(false)
    })
    .unwrap_or(false)
}

/// Evaluates whether physical `expr` can fail at runtime under `ansi_mode`, optionally resolving
/// column indices through a 1-level child `ProjectionExec`.
pub fn physical_expr_can_fail_with(
    expr: &Arc<dyn PhysicalExpr>,
    schema: &Schema,
    ansi_mode: bool,
    udf_override: Option<UdfFallibilityOverride>,
    col_resolver: Option<PhysicalColumnResolver<'_>>,
) -> bool {
    if let Some(resolve) = col_resolver
        && let Some((substituted, child_schema)) = substitute_physical_columns(expr, resolve)
    {
        let mut guards = Vec::new();
        return physical_can_fail_rec(
            &substituted,
            child_schema,
            ansi_mode,
            udf_override,
            None,
            &mut guards,
            false,
            0,
        );
    }
    let mut guards = Vec::new();
    physical_can_fail_rec(
        expr,
        schema,
        ansi_mode,
        udf_override,
        col_resolver,
        &mut guards,
        false,
        0,
    )
}

fn substitute_physical_columns<'a>(
    expr: &Arc<dyn PhysicalExpr>,
    resolve: PhysicalColumnResolver<'a>,
) -> Option<(Arc<dyn PhysicalExpr>, &'a Schema)> {
    use datafusion_common::tree_node::{Transformed, TreeNode as _};

    let mut target_schema: Option<&'a Schema> = None;
    let mut any_resolved = false;
    let mut mismatch = false;
    let transformed = Arc::clone(expr)
        .transform_up(|node| {
            if let Some(col) = node.downcast_ref::<PhysicalColumn>() {
                if let Some((resolved, child_schema)) = resolve(col.index()) {
                    if let Some(prev) = target_schema {
                        if !std::ptr::eq(prev, child_schema) {
                            mismatch = true;
                            return Ok(Transformed::no(node));
                        }
                    } else {
                        target_schema = Some(child_schema);
                    }
                    any_resolved = true;
                    Ok(Transformed::yes(Arc::clone(resolved)))
                } else {
                    mismatch = true;
                    Ok(Transformed::no(node))
                }
            } else {
                Ok(Transformed::no(node))
            }
        })
        .ok()?;
    if !any_resolved || mismatch {
        return None;
    }
    Some((transformed.data, target_schema?))
}

fn physical_can_fail_rec(
    expr: &Arc<dyn PhysicalExpr>,
    schema: &Schema,
    ansi_mode: bool,
    udf_override: Option<UdfFallibilityOverride>,
    col_resolver: Option<PhysicalColumnResolver<'_>>,
    guards: &mut Vec<PhysicalGuardKind>,
    in_comparison_operand: bool,
    col_depth: u8,
) -> bool {
    if let Some(col) = expr.downcast_ref::<PhysicalColumn>() {
        if col_depth < 4
            && let Some(resolve) = col_resolver
            && let Some((resolved_expr, child_schema)) = resolve(col.index())
        {
            let mut child_guards = Vec::new();
            return physical_can_fail_rec(
                resolved_expr,
                child_schema,
                ansi_mode,
                udf_override,
                None,
                &mut child_guards,
                in_comparison_operand,
                col_depth + 1,
            );
        }
        return false;
    }
    if expr.is::<PhysicalLiteral>() {
        return false;
    }
    if let Some(tc) = expr.downcast_ref::<PhysicalTryCastExpr>() {
        return physical_can_fail_rec(
            tc.expr(),
            schema,
            ansi_mode,
            udf_override,
            col_resolver,
            guards,
            false,
            col_depth,
        );
    }
    if let Some(cast) = expr.downcast_ref::<PhysicalCastExpr>() {
        if physical_can_fail_rec(
            cast.expr(),
            schema,
            ansi_mode,
            udf_override,
            col_resolver,
            guards,
            false,
            col_depth,
        ) {
            return true;
        }
        if cast.cast_options().safe {
            return false;
        }
        let Ok(src_field) = cast.expr().return_field(schema) else {
            return true;
        };
        let dst_field = cast
            .return_field(schema)
            .unwrap_or_else(|_| Arc::new(Field::new("cast", cast.cast_type().clone(), true)));
        if in_comparison_operand
            && is_implicit_float_decimal_comparison_cast(
                src_field.data_type(),
                dst_field.data_type(),
            )
        {
            return false;
        }
        if matches!(
            (src_field.data_type(), dst_field.data_type()),
            (DataType::UInt64, DataType::Int32 | DataType::Int64)
        ) && cast
            .expr()
            .downcast_ref::<PhysicalColumn>()
            .is_some_and(|c| is_window_ranking_column_name(c.name()))
        {
            return false;
        }
        if let Some((dst_p, dst_s)) = decimal_precision_scale(dst_field.data_type())
            && dst_s >= 0
            && let Some((max_int, _)) = physical_expr_max_decimal_digits(cast.expr(), schema, 0)
            && i32::from(dst_p) - i32::from(dst_s) >= max_int
        {
            return false;
        }
        return CastSemantics::classify(src_field.as_ref(), dst_field.as_ref(), None)
            .can_fail(true, false);
    }
    if let Some(neg) = expr.downcast_ref::<PhysicalNegativeExpr>() {
        if physical_can_fail_rec(
            neg.arg(),
            schema,
            ansi_mode,
            udf_override,
            col_resolver,
            guards,
            false,
            col_depth,
        ) {
            return true;
        }
        let Ok(dt) = neg.arg().data_type(schema) else {
            return ansi_mode;
        };
        return matches!(
            unwrap_dictionary_and_ree(&dt),
            DataType::Duration(_) | DataType::Interval(_)
        ) || (ansi_mode
            && matches!(
                unwrap_dictionary_and_ree(&dt),
                DataType::Int8 | DataType::Int16 | DataType::Int32 | DataType::Int64
            ));
    }
    if let Some(case_e) = expr.downcast_ref::<PhysicalCaseExpr>() {
        if let Some(b) = case_e.expr()
            && physical_can_fail_rec(
                b,
                schema,
                ansi_mode,
                udf_override,
                col_resolver,
                guards,
                false,
                col_depth,
            )
        {
            return true;
        }
        let saved_len = guards.len();
        let mut failed = false;
        for (w, t) in case_e.when_then_expr() {
            if physical_can_fail_rec(
                w,
                schema,
                ansi_mode,
                udf_override,
                col_resolver,
                guards,
                false,
                col_depth,
            ) {
                failed = true;
                break;
            }
            if case_e.expr().is_none() && physical_when_contradicted_by_guards(w, schema, guards) {
                continue;
            }
            let branch_saved = guards.len();
            if case_e.expr().is_none() {
                extract_physical_positive_guards(w, schema, guards);
            }
            let then_failed = physical_can_fail_rec(
                t,
                schema,
                ansi_mode,
                udf_override,
                col_resolver,
                guards,
                false,
                col_depth,
            );
            guards.truncate(branch_saved);
            if then_failed {
                failed = true;
                break;
            }
            if case_e.expr().is_none() {
                extract_physical_negated_guards(w, schema, guards);
            } else if let Some(b) = case_e.expr()
                && extract_physical_literal(w).is_some_and(is_zero_scalar)
            {
                guards.push(PhysicalGuardKind::NonZero(Arc::clone(
                    peel_physical_numeric_cast(b, schema),
                )));
            }
        }
        if !failed && let Some(e) = case_e.else_expr() {
            failed = physical_can_fail_rec(
                e,
                schema,
                ansi_mode,
                udf_override,
                col_resolver,
                guards,
                false,
                col_depth,
            );
        }
        guards.truncate(saved_len);
        return failed;
    }
    if let Some(bin) = expr.downcast_ref::<PhysicalBinaryExpr>() {
        let op = *bin.op();
        let cmp_operand = is_comparison_op(op);
        if physical_can_fail_rec(
            bin.left(),
            schema,
            ansi_mode,
            udf_override,
            col_resolver,
            guards,
            cmp_operand,
            col_depth,
        ) {
            return true;
        }
        let saved_len = guards.len();
        if op == Operator::And {
            extract_physical_positive_guards(bin.left(), schema, guards);
        } else if op == Operator::Or {
            extract_physical_negated_guards(bin.left(), schema, guards);
        }
        let right_failed = physical_can_fail_rec(
            bin.right(),
            schema,
            ansi_mode,
            udf_override,
            col_resolver,
            guards,
            cmp_operand,
            col_depth,
        );
        let op_failed = if right_failed {
            true
        } else {
            match op {
                Operator::Divide | Operator::Modulo => {
                    let rhs_dt = bin.right().data_type(schema).unwrap_or(DataType::Int64);
                    let raw_dt = unwrap_dictionary_and_ree(&rhs_dt);
                    !(matches!(
                        raw_dt,
                        DataType::Float16 | DataType::Float32 | DataType::Float64
                    ) || extract_physical_literal(bin.right())
                        .is_some_and(is_safe_divisor_scalar)
                        || (!raw_dt.is_signed_integer() && is_physical_nullif_zero(bin.right()))
                        || physical_guards_prove_safe_divisor(bin.right(), raw_dt, schema, guards))
                }
                Operator::Plus | Operator::Minus | Operator::Multiply => {
                    let is_iv = |dt: &DataType| {
                        matches!(
                            unwrap_dictionary_and_ree(dt),
                            DataType::Duration(_) | DataType::Interval(_)
                        )
                    };
                    bin.left().data_type(schema).map_or(true, |dt| is_iv(&dt))
                        || bin.right().data_type(schema).map_or(true, |dt| is_iv(&dt))
                }
                _ => false,
            }
        };
        guards.truncate(saved_len);
        return op_failed;
    }
    if let Some(sf) = expr.downcast_ref::<ScalarFunctionExpr>() {
        if sf.fun().inner().is::<SailBarrier>() || sf.fun().inner().is::<PreserveTypeMetadataUdf>()
        {
            return sf.args().first().is_some_and(|inner| {
                physical_can_fail_rec(
                    inner,
                    schema,
                    ansi_mode,
                    udf_override,
                    col_resolver,
                    guards,
                    in_comparison_operand,
                    col_depth,
                )
            });
        }
        for arg in sf.args() {
            if physical_can_fail_rec(
                arg,
                schema,
                ansi_mode,
                udf_override,
                col_resolver,
                guards,
                false,
                col_depth,
            ) {
                return true;
            }
        }
        let peeled = peel_udf_wrappers(sf.fun());
        let mut arg_types = Vec::with_capacity(sf.args().len());
        let mut arg_nullable = Vec::with_capacity(sf.args().len());
        let mut scalar_args = Vec::with_capacity(sf.args().len());
        for arg in sf.args() {
            match arg.return_field(schema) {
                Ok(f) => {
                    arg_types.push(f.data_type().clone());
                    arg_nullable.push(f.is_nullable());
                }
                Err(_) => {
                    arg_types.push(DataType::Null);
                    arg_nullable.push(true);
                }
            }
            scalar_args.push(extract_physical_literal(arg));
        }
        let call_args = ScalarUdfFallibilityArgs {
            arg_types: &arg_types,
            arg_nullable: &arg_nullable,
            scalar_args: &scalar_args,
            ansi_mode,
        };
        if let Some(resolver) = udf_override
            && let Some(can_fail) = resolver(peeled, &call_args)
        {
            return can_fail;
        }
        return builtin_udf_can_fail(peeled, &call_args);
    }
    if let Some(hof) = expr.downcast_ref::<HigherOrderFunctionExpr>()
        && higher_order_udf_can_fail(hof.fun(), ansi_mode)
    {
        return true;
    }
    expr.children().into_iter().any(|child| {
        physical_can_fail_rec(
            child,
            schema,
            ansi_mode,
            udf_override,
            col_resolver,
            guards,
            false,
            col_depth,
        )
    })
}

fn builtin_udf_can_fail(udf: &ScalarUDF, args: &ScalarUdfFallibilityArgs<'_>) -> bool {
    match udf.name() {
        // Python / external UDFs can raise user exceptions on any row.
        name if name.starts_with("pyspark_") => true,
        // Upstream / Spark functions that raise runtime errors on invalid values:
        "factorial" | "chr" if args.ansi_mode => true,
        _ => false,
    }
}

fn higher_order_udf_can_fail(udf: &HigherOrderUDF, ansi_mode: bool) -> bool {
    match udf.name() {
        "convert_tz" | "convert_tz_lazy" | "sequence" | "sequence_lazy" | "transform_keys" => true,
        "regexp_instr" => ansi_mode,
        _ => false,
    }
}
