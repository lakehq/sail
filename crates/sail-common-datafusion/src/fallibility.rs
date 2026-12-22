// SPDX-License-Identifier: Apache-2.0

//! Single authoritative fallibility oracle shared by logical and physical optimizers.

use std::sync::Arc;

use arrow_schema::{DataType, Schema};
use datafusion_common::DFSchema;
use datafusion_common::tree_node::TreeNode;
use datafusion_expr::expr::{BinaryExpr, HigherOrderFunction, ScalarFunction};
use datafusion_expr::{Expr, ExprSchemable, Operator, ScalarUDFImpl};
use datafusion_physical_expr::expressions::{
    BinaryExpr as PhysicalBinaryExpr, CastExpr, Literal, NegativeExpr, TryCastExpr,
};
use datafusion_physical_expr::{HigherOrderFunctionExpr, PhysicalExpr, ScalarFunctionExpr};

use crate::data_type::{
    data_type_contains_map, is_infallible_arrow_cast, is_safe_divisor_scalar,
    unwrap_dictionary_and_ree,
};

/// Returns `true` if the named scalar or higher-order UDF can raise a runtime error on
/// valid-typed inputs under `ansi_mode`.
pub fn scalar_udf_can_fail(name: &str, ansi_mode: bool) -> bool {
    if matches!(
        name,
        "spark_cast"
            | "raise_error"
            | "assert_true"
            | "convert_tz"
            | "convert_tz_lazy"
            | "spark_date"
            | "to_date"
            | "to_timestamp"
            | "spark_timestamp"
            | "spark_timestamp_ntz"
            | "to_time"
            | "spark_make_time"
            | "spark_timestamp_add_interval"
            | "spark_time_add_interval"
            | "spark_time_sub_interval"
            | "spark_date_add_interval"
            | "spark_date_sub_interval"
            | "spark_time_from_seconds"
            | "spark_time_from_millis"
            | "spark_time_from_micros"
            | "spark_timestamp_seconds"
            | "spark_timestamp_millis"
            | "spark_timestamp_micros"
            | "spark_unix_timestamp"
            | "spark_date_format"
            | "from_unixtime"
            | "timestampdiff"
            | "spark_time_diff"
            | "date_trunc"
            | "spark_time_trunc"
            | "months_between"
            | "spark_next_day"
            | "spark_sequence"
            | "spark_sequence_lazy"
            | "make_timestamp"
            | "make_timestamp_ltz"
            | "make_timestamp_ntz"
            | "try_make_timestamp_ltz"
            | "make_date"
            | "from_json"
            | "from_csv"
            | "from_xml"
            | "parse_json"
            | "variant_get"
            | "spark_cast_to_variant"
            | "spark_float_to_decimal"
            | "spark_cast_string_to_int32"
            | "spark_year_month_interval"
            | "spark_day_time_interval"
            | "spark_calendar_interval"
            | "element_at"
            | "spark_array_element"
            | "spark_map_element"
            | "spark_div"
    ) {
        return true;
    }
    ansi_mode
        && matches!(
            name,
            "spark_abs"
                | "abs"
                | "negative"
                | "pmod"
                | "spark_ceil"
                | "ceil"
                | "spark_floor"
                | "floor"
                | "spark_bin"
                | "bin"
        )
}

#[inline]
fn negate_type_can_fail(dt: &DataType) -> bool {
    !matches!(
        unwrap_dictionary_and_ree(dt),
        DataType::Float16 | DataType::Float32 | DataType::Float64 | DataType::Null
    )
}

#[inline]
fn is_interval_or_duration(dt: &DataType) -> bool {
    matches!(
        unwrap_dictionary_and_ree(dt),
        DataType::Interval(_) | DataType::Duration(_)
    )
}

/// Returns `true` when evaluating logical `expr` can raise a runtime error.
///
/// `udf_override` allows crates that depend on `sail-function` to inspect concrete UDF
/// implementations (such as `SparkCast` input-type-aware fallibility or per-instance
/// `ansi_mode()` flags) before falling back to [`scalar_udf_can_fail`].
pub fn logical_expr_can_fail_with<F>(
    expr: &Expr,
    schema: Option<&DFSchema>,
    ansi_mode: bool,
    udf_override: F,
) -> bool
where
    F: Fn(&dyn ScalarUDFImpl, Option<&DataType>) -> Option<bool>,
{
    expr.exists(|node| {
        let can_fail = match node {
            Expr::ScalarFunction(ScalarFunction { func, args }) => {
                let first_arg_dt =
                    schema.and_then(|s| args.first().and_then(|a| a.get_type(s).ok()));
                udf_override(func.inner().as_ref(), first_arg_dt.as_ref())
                    .unwrap_or_else(|| scalar_udf_can_fail(func.name(), ansi_mode))
            }
            Expr::HigherOrderFunction(HigherOrderFunction { func, .. }) => {
                scalar_udf_can_fail(func.name(), ansi_mode)
            }
            Expr::Cast(cast) => {
                if data_type_contains_map(cast.field.data_type()) {
                    true
                } else if let Some(schema) = schema
                    && let Ok(src_dt) = cast.expr.get_type(schema)
                {
                    !is_infallible_arrow_cast(&src_dt, cast.field.data_type())
                } else {
                    true
                }
            }
            Expr::TryCast(try_cast) => data_type_contains_map(try_cast.field.data_type()),
            Expr::Negative(inner) => schema
                .and_then(|s| inner.get_type(s).ok())
                .is_none_or(|dt| negate_type_can_fail(&dt)),
            Expr::BinaryExpr(BinaryExpr {
                left, op, right, ..
            }) => match op {
                Operator::Divide | Operator::Modulo => {
                    !matches!(right.as_ref(), Expr::Literal(sv, _) if is_safe_divisor_scalar(sv))
                }
                Operator::Plus | Operator::Minus | Operator::Multiply => schema
                    .map(|s| {
                        left.get_type(s)
                            .ok()
                            .is_some_and(|dt| is_interval_or_duration(&dt))
                            || right
                                .get_type(s)
                                .ok()
                                .is_some_and(|dt| is_interval_or_duration(&dt))
                    })
                    .unwrap_or(false),
                _ => false,
            },
            _ => false,
        };
        Ok(can_fail)
    })
    .unwrap_or(true)
}

/// Returns `true` when evaluating logical `expr` can raise a runtime error using the default
/// name-based UDF table (conservatively treating all `spark_cast` calls as fallible).
pub fn logical_expr_can_fail(expr: &Expr, schema: Option<&DFSchema>, ansi_mode: bool) -> bool {
    logical_expr_can_fail_with(expr, schema, ansi_mode, |_, _| None)
}

/// Returns `true` when evaluating the single physical expression node `node` (without recursing
/// into children and without checking volatility) can raise a runtime error under `ansi_mode`.
pub fn physical_expr_node_can_fail_with<F>(
    node: &dyn PhysicalExpr,
    schema: &Schema,
    ansi_mode: bool,
    udf_override: F,
) -> bool
where
    F: Fn(&dyn ScalarUDFImpl, Option<&DataType>) -> Option<bool>,
{
    if let Some(func) = node.downcast_ref::<ScalarFunctionExpr>() {
        let first_arg_dt = func.args().first().and_then(|a| a.data_type(schema).ok());
        return udf_override(func.fun().inner().as_ref(), first_arg_dt.as_ref())
            .unwrap_or_else(|| scalar_udf_can_fail(func.name(), ansi_mode));
    }
    if let Some(hof) = node.downcast_ref::<HigherOrderFunctionExpr>() {
        return scalar_udf_can_fail(hof.name(), ansi_mode);
    }
    if let Some(cast) = node.downcast_ref::<CastExpr>() {
        if data_type_contains_map(cast.cast_type()) {
            return true;
        }
        return cast.expr().data_type(schema).map_or(true, |src_dt| {
            !is_infallible_arrow_cast(&src_dt, cast.cast_type())
        });
    }
    if let Some(try_cast) = node.downcast_ref::<TryCastExpr>() {
        return data_type_contains_map(try_cast.cast_type());
    }
    if let Some(neg) = node.downcast_ref::<NegativeExpr>() {
        return neg
            .arg()
            .data_type(schema)
            .map_or(true, |dt| negate_type_can_fail(&dt));
    }
    if let Some(binary) = node.downcast_ref::<PhysicalBinaryExpr>() {
        return match binary.op() {
            Operator::Divide | Operator::Modulo => !binary
                .right()
                .downcast_ref::<Literal>()
                .is_some_and(|lit| is_safe_divisor_scalar(lit.value())),
            Operator::Plus | Operator::Minus | Operator::Multiply => {
                binary
                    .left()
                    .data_type(schema)
                    .ok()
                    .is_some_and(|dt| is_interval_or_duration(&dt))
                    || binary
                        .right()
                        .data_type(schema)
                        .ok()
                        .is_some_and(|dt| is_interval_or_duration(&dt))
            }
            _ => false,
        };
    }
    false
}

/// Returns `true` when evaluating physical `expr` is volatile or can raise a runtime error.
pub fn physical_expr_is_volatile_or_can_fail_with<F>(
    expr: &Arc<dyn PhysicalExpr>,
    schema: &Schema,
    ansi_mode: bool,
    udf_override: F,
) -> bool
where
    F: Fn(&dyn ScalarUDFImpl, Option<&DataType>) -> Option<bool>,
{
    expr.exists(|node| {
        Ok(node.is_volatile_node()
            || physical_expr_node_can_fail_with(node.as_ref(), schema, ansi_mode, &udf_override))
    })
    .unwrap_or(true)
}

/// Returns `true` when evaluating physical `expr` is volatile or can raise a runtime error using
/// the default name-based UDF table.
pub fn physical_expr_is_volatile_or_can_fail(
    expr: &Arc<dyn PhysicalExpr>,
    schema: &Schema,
    ansi_mode: bool,
) -> bool {
    physical_expr_is_volatile_or_can_fail_with(expr, schema, ansi_mode, |_, _| None)
}
