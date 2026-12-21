// SPDX-License-Identifier: Apache-2.0

use arrow::datatypes::DataType;
use datafusion::functions::expr_fn;
use datafusion_common::ScalarValue;
use datafusion_expr::expr::FieldMetadata;
use datafusion_expr::{ExprSchemable, ScalarUDF, cast, expr, lit, try_cast, when};
use sail_common_datafusion::data_type::{
    ree_has_non_default_field_attrs, unwrap_dictionary_and_ree, widen_ree_values_nullable,
};
use sail_common_datafusion::metadata::type_metadata;
use sail_common_datafusion::utils::items::ItemTaker;
use sail_function::scalar::conditional::SparkNullIf;
use sail_function::scalar::conditional::coalesce::CoalesceFunc;
use sail_function::scalar::conversion::cast_string_to_int32::CastStringToInt32;

use crate::error::{PlanError, PlanResult};
use crate::function::common::{FunctionContextInput, ScalarFunction, ScalarFunctionInput};

fn case(input: ScalarFunctionInput) -> PlanResult<expr::Expr> {
    let ScalarFunctionInput {
        arguments,
        function_context,
    } = input;
    let mut conditions = Vec::new();
    let mut branch_values = Vec::new();
    let mut iter = arguments.into_iter();
    while let Some(condition) = iter.next() {
        match iter.next() {
            Some(result) => {
                conditions.push(condition);
                branch_values.push(result);
            }
            _ => {
                branch_values.push(condition);
                break;
            }
        }
    }
    let branch_values = coerce_non_ansi_string_temporal_values(branch_values, &function_context)?;
    let mut values = branch_values.into_iter();
    let when_then_expr = conditions
        .into_iter()
        .zip(&mut values)
        .map(|(condition, value)| (Box::new(condition), Box::new(value)))
        .collect();
    Ok(expr::Expr::Case(expr::Case {
        expr: None, // Expr::Case in from_ast_expression incorporates into when_then_expr
        when_then_expr,
        else_expr: values.next().map(Box::new),
    }))
}

fn if_expr(input: ScalarFunctionInput) -> PlanResult<expr::Expr> {
    let ScalarFunctionInput {
        arguments,
        function_context,
    } = input;
    let (when_expr, then_expr, else_expr) = arguments.three()?;
    let (then_expr, else_expr) =
        coerce_non_ansi_string_temporal_values(vec![then_expr, else_expr], &function_context)?
            .two()?;
    Ok(expr::Expr::Case(expr::Case {
        expr: None,
        when_then_expr: vec![(Box::new(when_expr), Box::new(then_expr))],
        else_expr: Some(Box::new(else_expr)),
    }))
}

fn coalesce(input: ScalarFunctionInput) -> PlanResult<expr::Expr> {
    let ScalarFunctionInput {
        arguments,
        function_context,
    } = input;
    // Like Spark's `NullPropagation`, drop the NULL literals, which never supply a value. After
    // type coercion, such an argument would be a cast without the interval range of the other
    // arguments. A typed NULL literal is kept since its type takes part in the result type.
    let is_null = |x: &expr::Expr| matches!(x, expr::Expr::Literal(ScalarValue::Null, _));
    let arguments = if arguments.iter().all(is_null) {
        arguments
    } else {
        arguments.into_iter().filter(|x| !is_null(x)).collect()
    };
    let arguments = coerce_non_ansi_string_temporal_values(arguments, &function_context)?;
    Ok(ScalarUDF::from(CoalesceFunc::new()).call(arguments))
}

/// Spark defines `nvl2` as `if` on whether the first argument is not null.
fn nvl2(input: ScalarFunctionInput) -> PlanResult<expr::Expr> {
    let ScalarFunctionInput {
        arguments,
        function_context,
    } = input;
    let (value, then_value, else_value) = arguments.three()?;
    if_expr(ScalarFunctionInput {
        arguments: vec![value.is_not_null(), then_value, else_value],
        function_context,
    })
}

/// Spark's `nullif` returns its first argument's type, comparing the arguments in their common type.
fn nullif(input: ScalarFunctionInput) -> PlanResult<expr::Expr> {
    let ScalarFunctionInput {
        arguments,
        function_context,
    } = input;
    let (left, right) = arguments.two()?;
    let schema = function_context.schema;
    let (_, left_field) = left.to_field(schema)?;
    let left_type = left_field.data_type().clone();
    // The CASE lowering below evaluates the first argument twice, so a volatile first argument
    // delegates to `SparkNullIf` (which preserves the first argument's `TIME` type/precision while
    // delegating non-`TIME` inputs to DataFusion's `NullIfFunc`). Struct comparison alignment
    // (swapped, disjoint, and duplicate field names) is applied uniformly to both paths by
    // `coerce_comparison_predicate`.
    if left.is_volatile() {
        return Ok(ScalarUDF::from(SparkNullIf::new()).call(vec![left, right]));
    }
    let right_type = right.get_type(schema)?;
    if right_type == left_type || right_type.is_null() {
        return Ok(ScalarUDF::from(SparkNullIf::new()).call(vec![left, right]));
    }
    let null_type = widen_ree_values_nullable(&left_type);
    // When widening non-nullable `values` on a `RunEndEncoded` `TIME` column whose inner
    // `values`/`run_ends` field carries custom attributes (e.g. `sail:time_precision` on
    // `values`), delegate to `SparkNullIf` (which relabels zero-copy without `CastExpr`'s
    // `RunArray::try_new` stripping `values`-field metadata).
    if null_type != left_type
        && ree_has_non_default_field_attrs(&left_type)
        && matches!(
            unwrap_dictionary_and_ree(&left_type),
            DataType::Time32(_) | DataType::Time64(_)
        )
    {
        return Ok(ScalarUDF::from(SparkNullIf::new()).call(vec![left, right]));
    }
    let left_type_meta = type_metadata(&FieldMetadata::from(left_field.metadata().clone()));
    let null_metadata = (!left_type_meta.is_empty()).then_some(left_type_meta);
    Ok(when(
        left.clone().eq(right),
        expr::Expr::Literal(ScalarValue::try_from(&null_type)?, null_metadata),
    )
    .otherwise(left)?)
}

/// Spark defines `nvl` (and its alias `ifnull`) as `coalesce` with two arguments.
fn nvl(input: ScalarFunctionInput) -> PlanResult<expr::Expr> {
    let ScalarFunctionInput {
        arguments,
        function_context,
    } = input;
    let (left, right) = arguments.two()?;
    coalesce(ScalarFunctionInput {
        arguments: vec![left, right],
        function_context,
    })
}

/// In non-ANSI mode, Spark coerces mixed string and date/timestamp branches to `STRING`
/// (whereas `type_union_resolution` always widens string to temporal).
fn coerce_non_ansi_string_temporal_values(
    arguments: Vec<expr::Expr>,
    function_context: &FunctionContextInput<'_>,
) -> PlanResult<Vec<expr::Expr>> {
    if function_context.plan_config.ansi_mode {
        return Ok(arguments);
    }
    let data_types = arguments
        .iter()
        .map(|arg| arg.get_type(function_context.schema))
        .collect::<Result<Vec<_>, _>>()?;
    if !data_types.iter().any(is_string_type) || !data_types.iter().any(is_temporal_type) {
        return Ok(arguments);
    }
    Ok(arguments
        .into_iter()
        .zip(data_types)
        .map(|(arg, data_type)| {
            if is_temporal_type(&data_type) {
                cast(arg, DataType::Utf8)
            } else {
                arg
            }
        })
        .collect())
}

fn is_string_type(data_type: &DataType) -> bool {
    unwrap_dictionary_and_ree(data_type).is_string()
}

fn is_temporal_type(data_type: &DataType) -> bool {
    matches!(
        unwrap_dictionary_and_ree(data_type),
        DataType::Date32 | DataType::Date64 | DataType::Timestamp(_, _)
    )
}

pub(super) fn list_built_in_conditional_functions() -> Vec<(&'static str, ScalarFunction)> {
    use crate::function::common::ScalarFunctionBuilder as F;

    vec![
        ("coalesce", F::custom(coalesce)),
        ("if", F::custom(if_expr)),
        ("ifnull", F::custom(nvl)),
        ("nanvl", F::binary(expr_fn::nanvl)),
        ("nullif", F::custom(nullif)),
        ("nullifzero", F::custom(nullifzero)),
        ("nvl", F::custom(nvl)),
        ("nvl2", F::custom(nvl2)),
        ("zeroifnull", F::custom(zeroifnull)),
        ("when", F::custom(case)),
        ("case", F::custom(case)),
    ]
}

fn nullifzero(input: ScalarFunctionInput) -> PlanResult<expr::Expr> {
    let ScalarFunctionInput {
        arguments,
        function_context,
    } = input;
    let arg = arguments.one()?;
    let ansi_mode = function_context.plan_config.ansi_mode;
    let condition = match arg.get_type(function_context.schema)? {
        data_type if is_string_type(&data_type) => {
            let value = if ansi_mode {
                cast(arg.clone(), DataType::Int64)
            } else {
                ScalarUDF::from(CastStringToInt32::new()).call(vec![arg.clone()])
            };
            value.eq(lit(0_i32))
        }
        DataType::Boolean if !ansi_mode => arg.clone().eq(lit(false)),
        data_type if data_type.is_numeric() || data_type == DataType::Null => {
            arg.clone().eq(lit(0_i32))
        }
        data_type => {
            return Err(PlanError::invalid(format!(
                "nullifzero cannot compare data type {data_type} with an integer zero"
            )));
        }
    };
    Ok(when(condition, lit(ScalarValue::Null)).otherwise(arg)?)
}

fn zeroifnull(input: ScalarFunctionInput) -> PlanResult<expr::Expr> {
    let ScalarFunctionInput {
        arguments,
        function_context,
    } = input;
    let arg = arguments.one()?;
    let ansi_mode = function_context.plan_config.ansi_mode;
    let (arg, zero) = match arg.get_type(function_context.schema)? {
        DataType::Float32 if ansi_mode => (cast(arg, DataType::Float64), lit(0_i32)),
        data_type if is_string_type(&data_type) && ansi_mode => {
            (cast(arg, DataType::Int64), lit(0_i32))
        }
        data_type if is_string_type(&data_type) => (arg, lit("0")),
        DataType::Decimal128(precision, scale) => {
            // The INT zero contributes ten integer digits. Keep integer digits when
            // the common decimal type exceeds Spark's 38-digit precision limit.
            let integer_digits = (i16::from(precision) - i16::from(scale)).max(10);
            let scale = i16::from(scale).max(0);
            let precision = (integer_digits + scale).min(38) as u8;
            let scale = scale.min((38 - integer_digits).max(0)) as i8;
            let data_type = DataType::Decimal128(precision, scale);
            let arg = if ansi_mode {
                cast(arg, data_type)
            } else {
                try_cast(arg, data_type)
            };
            (arg, lit(0_i32))
        }
        data_type if data_type.is_numeric() || data_type == DataType::Null => (arg, lit(0_i32)),
        data_type => {
            return Err(PlanError::invalid(format!(
                "zeroifnull cannot combine data type {data_type} with an integer zero"
            )));
        }
    };
    Ok(ScalarUDF::from(CoalesceFunc::new()).call(vec![arg, zero]))
}
