// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use arrow::datatypes::{DataType, TimeUnit};
use datafusion::functions::expr_fn;
use datafusion_common::ScalarValue;
use datafusion_expr::{ExprSchemable, ScalarUDF, cast, expr, lit, try_cast, when};
use sail_common_datafusion::data_type::unwrap_dictionary_and_ree;
use sail_common_datafusion::utils::items::ItemTaker;
use sail_function::scalar::conditional::coalesce::CoalesceFunc;
use sail_function::scalar::conversion::cast_string_to_int32::CastStringToInt32;
use sail_function::scalar::conversion::to_string::ToUtf8;
use sail_function::scalar::datetime::date::Date;
use sail_function::scalar::datetime::timestamp::Timestamp;
use sail_function::scalar::datetime::timestamp_cast::{
    TimestampUnitDownscale, cast_timestamp_ltz_to_ntz, cast_timestamp_ntz_to_ltz,
};

use crate::error::{PlanError, PlanResult};
use crate::function::common::{FunctionContextInput, ScalarFunction, ScalarFunctionInput};
use crate::function::datetime_utils::{
    cast_to_session_timestamp, coerce_timestamp_ntz_values, is_timestamp_ntz_mix,
};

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
    let branch_values = coerce_date_timestamp_values(branch_values, &function_context)?;
    let branch_values = coerce_string_temporal_values(branch_values, &function_context)?;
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
    let values = coerce_date_timestamp_values(vec![then_expr, else_expr], &function_context)?;
    let (then_expr, else_expr) = coerce_string_temporal_values(values, &function_context)?.two()?;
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
    let arguments = coerce_date_timestamp_values(arguments, &function_context)?;
    let arguments = coerce_string_temporal_values(arguments, &function_context)?;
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
    let left_type = left.get_type(schema)?;
    // The first argument is evaluated twice, so a volatile one keeps the native function.
    // TODO: The native function returns the common type rather than the first argument's type.
    if left.is_volatile() {
        return Ok(expr_fn::nullif(left, right));
    }
    let timezone = &function_context.plan_config.session_timezone;
    // The native function returns the common type of the arguments, which is the type of the
    // first argument here. Unlike a CASE expression, it is always nullable, as in Spark.
    let right_type = right.get_type(schema)?;
    if right_type == left_type || right_type.is_null() {
        return Ok(expr_fn::nullif(left, right));
    }
    // Like Spark's comparison, a DATE compares to a TIMESTAMP at the start of its day in the
    // session time zone, and a TIMESTAMP_NTZ compares to a TIMESTAMP in the session time zone.
    // Other values compare as they are, without a time zone.
    let (left_value, right_value) =
        coerce_date_timestamp_values(vec![left.clone(), right], &function_context)?.two()?;
    let left_value_type = left_value.get_type(schema)?;
    let right_value_type = right_value.get_type(schema)?;
    let condition = if is_timestamp_ntz_mix(&[left_value_type.clone(), right_value_type.clone()]) {
        cast_to_session_timestamp(left_value, &left_value_type, timezone).eq(
            cast_to_session_timestamp(right_value, &right_value_type, timezone),
        )
    } else {
        left_value.eq(right_value)
    };
    Ok(when(condition, lit(ScalarValue::try_from(&left_type)?)).otherwise(left)?)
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

/// Casts DATE values to TIMESTAMP if other values are timestamps without string values.
///
/// Spark casts a DATE to TIMESTAMP at the start of its day in the session time zone, whatever
/// zone labels the other values, but the common type of DATE and TIMESTAMP in type coercion
/// does not keep the time zone. The other values are cast to TIMESTAMP in the session time zone
/// as well, so that the common type is TIMESTAMP in the session time zone.
// TODO: Cast DATE values nested in arrays, maps, and structs as well.
fn coerce_date_timestamp_values(
    values: Vec<expr::Expr>,
    function_context: &FunctionContextInput<'_>,
) -> PlanResult<Vec<expr::Expr>> {
    let data_types = values
        .iter()
        .map(|value| value.get_type(function_context.schema))
        .collect::<Result<Vec<_>, _>>()?;
    if data_types.iter().any(is_string_type) || !data_types.iter().any(is_date_type) {
        return Ok(values);
    }
    let local = if data_types.iter().any(|data_type| {
        matches!(
            unwrap_dictionary_and_ree(data_type),
            DataType::Timestamp(_, Some(_))
        )
    }) {
        true
    } else if data_types.iter().any(|data_type| {
        matches!(
            unwrap_dictionary_and_ree(data_type),
            DataType::Timestamp(_, None)
        )
    }) {
        false
    } else {
        return Ok(values);
    };
    let max_unit =
        data_types.iter().fold(
            TimeUnit::Microsecond,
            |acc, dt| match unwrap_dictionary_and_ree(dt) {
                DataType::Timestamp(u, _) => acc.max(*u),
                _ => acc,
            },
        );
    let timezone = &function_context.plan_config.session_timezone;
    let ansi_mode = function_context.plan_config.ansi_mode;
    values
        .into_iter()
        .zip(data_types)
        .map(|(value, data_type)| {
            if is_date_type(&data_type) {
                Ok(ScalarUDF::from(
                    Timestamp::try_new(Some(Arc::clone(timezone)), ansi_mode, false)?
                        .with_is_ltz(local)
                        .with_target_unit(max_unit),
                )
                .call(vec![value]))
            } else if local {
                let ltz = cast_to_session_timestamp(value, &data_type, timezone);
                let cur_unit = match unwrap_dictionary_and_ree(&data_type) {
                    DataType::Timestamp(u, _) => (*u).max(TimeUnit::Microsecond),
                    _ => TimeUnit::Microsecond,
                };
                if cur_unit == max_unit {
                    Ok(ltz)
                } else {
                    Ok(cast(
                        ltz,
                        DataType::Timestamp(max_unit, Some(Arc::from("UTC"))),
                    ))
                }
            } else {
                let target_ntz = DataType::Timestamp(max_unit, None);
                if data_type == target_ntz {
                    Ok(value)
                } else {
                    Ok(cast(value, target_ntz))
                }
            }
        })
        .collect()
}

fn coerce_string_temporal_values(
    arguments: Vec<expr::Expr>,
    function_context: &FunctionContextInput<'_>,
) -> PlanResult<Vec<expr::Expr>> {
    let data_types = arguments
        .iter()
        .map(|arg| arg.get_type(function_context.schema))
        .collect::<Result<Vec<_>, _>>()?;
    let has_string = data_types.iter().any(is_string_type);
    let temporal_type = common_temporal_type(&data_types);
    let arguments = if has_string {
        if let Some(temporal_type) = temporal_type {
            if function_context.plan_config.ansi_mode {
                arguments
                    .into_iter()
                    .zip(data_types.iter())
                    .map(|(arg, data_type)| {
                        coerce_to_temporal(
                            arg,
                            data_type,
                            &temporal_type,
                            &function_context.plan_config.session_timezone,
                        )
                    })
                    .collect::<PlanResult<Vec<_>>>()?
            } else {
                arguments
                    .into_iter()
                    .zip(data_types)
                    .map(|(arg, data_type)| {
                        if is_temporal_type(&data_type) {
                            ScalarUDF::from(ToUtf8::new().with_timezone(Some(
                                function_context.plan_config.session_timezone.clone(),
                            )))
                            .call(vec![arg])
                        } else {
                            arg
                        }
                    })
                    .collect()
            }
        } else {
            arguments
        }
    } else {
        coerce_timestamp_ntz_values(
            arguments,
            function_context.schema,
            &function_context.plan_config.session_timezone,
        )?
    };
    Ok(arguments)
}

fn coerce_to_temporal(
    arg: expr::Expr,
    data_type: &DataType,
    target_type: &DataType,
    session_timezone: &Arc<str>,
) -> PlanResult<expr::Expr> {
    if data_type == target_type {
        return Ok(arg);
    }
    let raw = unwrap_dictionary_and_ree(data_type);
    if is_string_type(raw) || is_date_type(raw) {
        match target_type {
            DataType::Date32 => Ok(ScalarUDF::from(
                Date::with_timezone(false, Some(Arc::clone(session_timezone))).with_ansi_mode(true),
            )
            .call(vec![arg])),
            DataType::Timestamp(to_unit, timezone) => Ok(ScalarUDF::from(
                Timestamp::try_new(Some(Arc::clone(session_timezone)), true, false)?
                    .with_is_ltz(timezone.is_some())
                    .with_target_unit(*to_unit),
            )
            .call(vec![arg])),
            _ => Ok(cast(arg, target_type.clone())),
        }
    } else if let DataType::Timestamp(from_unit, from_tz) = raw {
        let unwrapped = if data_type == raw {
            arg
        } else {
            cast(arg, raw.clone())
        };
        match target_type {
            DataType::Timestamp(to_unit, to_tz) => {
                let converted = match (from_tz.is_some(), to_tz.is_some()) {
                    (false, true) => cast_timestamp_ntz_to_ltz(unwrapped, session_timezone, false),
                    (true, false) => cast_timestamp_ltz_to_ntz(unwrapped, session_timezone, false),
                    _ => unwrapped,
                };
                if from_unit == to_unit {
                    Ok(converted)
                } else if matches!(
                    (from_unit, to_unit),
                    (TimeUnit::Nanosecond, _)
                        | (
                            TimeUnit::Microsecond,
                            TimeUnit::Millisecond | TimeUnit::Second
                        )
                        | (TimeUnit::Millisecond, TimeUnit::Second)
                ) {
                    Ok(
                        ScalarUDF::from(TimestampUnitDownscale::new(*to_unit, to_tz.is_some()))
                            .call(vec![converted]),
                    )
                } else {
                    Ok(cast(converted, target_type.clone()))
                }
            }
            _ => Ok(cast(unwrapped, target_type.clone())),
        }
    } else {
        Ok(arg)
    }
}

fn common_temporal_type(data_types: &[DataType]) -> Option<DataType> {
    let max_unit =
        data_types.iter().fold(
            TimeUnit::Microsecond,
            |acc, dt| match unwrap_dictionary_and_ree(dt) {
                DataType::Timestamp(u, _) => acc.max(*u),
                _ => acc,
            },
        );
    if data_types.iter().any(|data_type| {
        matches!(
            unwrap_dictionary_and_ree(data_type),
            DataType::Timestamp(_, Some(_))
        )
    }) {
        Some(DataType::Timestamp(max_unit, Some(Arc::from("UTC"))))
    } else if data_types.iter().any(|data_type| {
        matches!(
            unwrap_dictionary_and_ree(data_type),
            DataType::Timestamp(_, None)
        )
    }) {
        Some(DataType::Timestamp(max_unit, None))
    } else {
        data_types
            .iter()
            .any(is_date_type)
            .then_some(DataType::Date32)
    }
}

fn is_string_type(data_type: &DataType) -> bool {
    unwrap_dictionary_and_ree(data_type).is_string()
}

fn is_temporal_type(data_type: &DataType) -> bool {
    let raw = unwrap_dictionary_and_ree(data_type);
    is_date_type(raw) || matches!(raw, DataType::Timestamp(_, _))
}

fn is_date_type(data_type: &DataType) -> bool {
    matches!(
        unwrap_dictionary_and_ree(data_type),
        DataType::Date32 | DataType::Date64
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
