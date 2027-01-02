// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use arrow::datatypes::{DataType, Field, TimeUnit};
use datafusion::functions::expr_fn;
use datafusion_common::{DFSchema, ScalarValue};
use datafusion_expr::{ExprSchemable, ScalarUDF, cast, expr, lit, try_cast, when};
use sail_common_datafusion::data_type::unwrap_dictionary_and_ree;
use sail_common_datafusion::metadata::{
    TYPE_METADATA_KEYS, cast_with_type_metadata, data_type_contains_ree_time, field_time_precision,
    field_with_time_precision, time_precision_for_data_type, unwrap_time_encodings,
    widen_mixed_time_arguments,
};
use sail_common_datafusion::utils::items::ItemTaker;
use sail_function::scalar::conditional::coalesce::CoalesceFunc;
use sail_function::scalar::conditional::nullif::NullIfOnce;
use sail_function::scalar::conversion::cast_string_to_int32::CastStringToInt32;
use sail_function::scalar::conversion::to_string::{ToLargeUtf8, ToUtf8, ToUtf8View};
use sail_function::scalar::datetime::date::Date;
use sail_function::scalar::datetime::timestamp::Timestamp;

use super::lambda::lambda_body_uses_param;
use crate::error::{PlanError, PlanResult};
use crate::function::common::{FunctionContextInput, ScalarFunction, ScalarFunctionInput};
use crate::function::datetime_utils::{
    cast_to_session_timestamp, coerce_date_timestamp_values, coerce_time_comparison_operands,
    coerce_time_values, coerce_timestamp_ntz_values, is_timestamp_ntz_mix,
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
    let branch_values = coerce_date_timestamp_values(
        branch_values,
        function_context.schema,
        &function_context.plan_config.session_timezone,
    )?;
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
    let values = coerce_date_timestamp_values(
        vec![then_expr, else_expr],
        function_context.schema,
        &function_context.plan_config.session_timezone,
    )?;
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
    let arguments = coerce_date_timestamp_values(
        arguments,
        function_context.schema,
        &function_context.plan_config.session_timezone,
    )?;
    let arguments = coerce_string_temporal_values(arguments, &function_context)?;
    let tz_label = function_context.plan_config.session_timezone_label();
    let arguments = coerce_time_values(
        arguments,
        function_context.schema,
        function_context.plan_config.ansi_mode,
        Some(tz_label.as_ref()),
    )?;
    let arguments = widen_mixed_time_arguments(arguments, function_context.schema);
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

fn preserve_left_type_metadata(expr: expr::Expr, left_return_field: &Field) -> expr::Expr {
    let has_top_metadata = TYPE_METADATA_KEYS
        .iter()
        .any(|&key| left_return_field.metadata().contains_key(key));
    let has_ree_time = data_type_contains_ree_time(left_return_field.data_type());
    let inner_time_precision = (!has_top_metadata && has_ree_time)
        .then(|| {
            let p = field_time_precision(left_return_field)?;
            let default_p = time_precision_for_data_type(unwrap_dictionary_and_ree(
                left_return_field.data_type(),
            ))?;
            (p < default_p).then_some(p)
        })
        .flatten();
    if has_top_metadata || inner_time_precision.is_some() {
        if has_ree_time {
            let unwrapped = left_return_field
                .clone()
                .with_data_type(unwrap_time_encodings(left_return_field.data_type()));
            let target = match inner_time_precision {
                Some(p) => field_with_time_precision(unwrapped, p),
                None => unwrapped,
            };
            cast_with_type_metadata(expr, &target)
        } else {
            cast_with_type_metadata(expr, left_return_field)
        }
    } else {
        expr
    }
}

fn build_nullif_condition(
    left_value: expr::Expr,
    right_value: expr::Expr,
    schema: &DFSchema,
    function_context: &FunctionContextInput<'_>,
) -> PlanResult<expr::Expr> {
    let timezone = &function_context.plan_config.session_timezone;
    let tz_label = function_context.plan_config.session_timezone_label();
    // Like Spark's comparison, a DATE compares to a TIMESTAMP at the start of its day in the
    // session time zone, and a TIMESTAMP_NTZ compares to a TIMESTAMP in the session time zone.
    // Other values compare as they are, without a time zone.
    let (left_value, right_value) =
        coerce_date_timestamp_values(vec![left_value, right_value], schema, timezone)?.two()?;
    let (left_value, right_value) = coerce_time_comparison_operands(
        left_value,
        right_value,
        schema,
        function_context.plan_config.ansi_mode,
        Some(tz_label.as_ref()),
    )?;
    let left_value_type = left_value.get_type(schema)?;
    let right_value_type = right_value.get_type(schema)?;
    Ok(
        if is_timestamp_ntz_mix(&[left_value_type.clone(), right_value_type.clone()]) {
            cast_to_session_timestamp(left_value, &left_value_type, timezone).eq(
                cast_to_session_timestamp(right_value, &right_value_type, timezone),
            )
        } else {
            left_value.eq(right_value)
        },
    )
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
    let left_return_field = left_field.as_ref().clone().with_nullable(true);
    let right_type = right.get_type(schema)?;
    // The native function returns the common type of the arguments, which is the type of the
    // first argument here. Unlike a CASE expression, it is always nullable, as in Spark.
    if right_type == left_type || right_type.is_null() {
        return Ok(preserve_left_type_metadata(
            expr_fn::nullif(left, right),
            &left_return_field,
        ));
    }
    if left.is_volatile() {
        let mut param_name = "__nullif_left".to_string();
        while lambda_body_uses_param(&right, &param_name)? {
            param_name.push('_');
        }
        let left_var = expr::Expr::LambdaVariable(expr::LambdaVariable::new(
            param_name.clone(),
            Some(Arc::clone(&left_field)),
        ));
        let condition = build_nullif_condition(left_var, right, schema, &function_context)?;
        return Ok(preserve_left_type_metadata(
            NullIfOnce::call(left, param_name, condition),
            &left_return_field,
        ));
    }
    let condition = build_nullif_condition(left.clone(), right, schema, &function_context)?;
    let null_expr = match ScalarValue::try_from(&left_type) {
        Ok(scalar)
            if matches!(left_type, DataType::Dictionary(_, _))
                && !data_type_contains_ree_time(&left_type)
                && scalar.to_array_of_size(1).is_ok() =>
        {
            let metadata = (!left_return_field.metadata().is_empty())
                .then(|| left_return_field.metadata().clone().into());
            expr::Expr::Literal(scalar, metadata)
        }
        _ => lit(ScalarValue::Null),
    };
    let case_expr = when(condition, null_expr).otherwise(left)?;
    Ok(preserve_left_type_metadata(case_expr, &left_return_field))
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

fn coerce_string_temporal_values(
    arguments: Vec<expr::Expr>,
    function_context: &FunctionContextInput<'_>,
) -> PlanResult<Vec<expr::Expr>> {
    let arg_fields = arguments
        .iter()
        .map(|arg| arg.to_field(function_context.schema).map(|(_, f)| f))
        .collect::<Result<Vec<_>, _>>()?;
    let data_types = arg_fields
        .iter()
        .map(|f| f.data_type().clone())
        .collect::<Vec<_>>();
    let has_string = data_types.iter().any(is_string_type);
    let has_time = data_types.iter().any(is_time_type);
    let session_label = function_context.plan_config.session_timezone_label();
    let temporal_type = common_temporal_type(&data_types, &session_label);
    let arguments = if has_string {
        if !function_context.plan_config.ansi_mode && (temporal_type.is_some() || has_time) {
            let target_string_type = widest_string_type(&data_types);
            arguments
                .into_iter()
                .zip(data_types)
                .map(|(arg, data_type)| {
                    if is_time_type(&data_type) {
                        cast(arg, target_string_type.clone())
                    } else if is_temporal_type(&data_type) {
                        let tz = Some(function_context.plan_config.session_timezone.clone());
                        let udf = match target_string_type {
                            DataType::LargeUtf8 => {
                                ScalarUDF::from(ToLargeUtf8::new().with_timezone(tz))
                            }
                            DataType::Utf8View => {
                                ScalarUDF::from(ToUtf8View::new().with_timezone(tz))
                            }
                            _ => ScalarUDF::from(ToUtf8::new().with_timezone(tz)),
                        };
                        udf.call(vec![arg])
                    } else {
                        arg
                    }
                })
                .collect()
        } else if let Some(temporal_type) = temporal_type
            && !has_time
        {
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
    if is_string_type(data_type) {
        match target_type {
            DataType::Date32 => Ok(ScalarUDF::from(Date::new(false)).call(vec![arg])),
            // This is only reached when ANSI mode requires a temporal common type.
            DataType::Timestamp(_, timezone) => {
                let parse_tz = timezone.as_ref().map(|_| Arc::clone(session_timezone));
                Ok(ScalarUDF::from(Timestamp::try_new(parse_tz, true, false)?).call(vec![arg]))
            }
            _ => Ok(cast(arg, target_type.clone())),
        }
    } else if is_temporal_type(data_type) && matches!(target_type, DataType::Timestamp(_, Some(_)))
    {
        Ok(cast_to_session_timestamp(arg, data_type, session_timezone))
    } else if is_temporal_type(data_type) {
        Ok(cast(arg, target_type.clone()))
    } else {
        Ok(arg)
    }
}

fn common_temporal_type(data_types: &[DataType], session_timezone: &Arc<str>) -> Option<DataType> {
    if data_types.iter().any(|data_type| {
        matches!(
            unwrap_dictionary_and_ree(data_type),
            DataType::Timestamp(_, Some(_))
        )
    }) {
        Some(DataType::Timestamp(
            TimeUnit::Microsecond,
            Some(Arc::clone(session_timezone)),
        ))
    } else if data_types.iter().any(|data_type| {
        matches!(
            unwrap_dictionary_and_ree(data_type),
            DataType::Timestamp(_, None)
        )
    }) {
        Some(DataType::Timestamp(TimeUnit::Microsecond, None))
    } else {
        data_types
            .iter()
            .any(is_date_type)
            .then_some(DataType::Date32)
    }
}

fn widest_string_type(data_types: &[DataType]) -> DataType {
    if data_types
        .iter()
        .any(|dt| matches!(unwrap_dictionary_and_ree(dt), DataType::Utf8View))
    {
        DataType::Utf8View
    } else if data_types
        .iter()
        .any(|dt| matches!(unwrap_dictionary_and_ree(dt), DataType::LargeUtf8))
    {
        DataType::LargeUtf8
    } else {
        DataType::Utf8
    }
}

fn is_string_type(data_type: &DataType) -> bool {
    unwrap_dictionary_and_ree(data_type).is_string()
}

fn is_time_type(data_type: &DataType) -> bool {
    matches!(
        unwrap_dictionary_and_ree(data_type),
        DataType::Time32(_) | DataType::Time64(_)
    )
}

fn is_temporal_type(data_type: &DataType) -> bool {
    is_date_type(data_type)
        || is_time_type(data_type)
        || matches!(
            unwrap_dictionary_and_ree(data_type),
            DataType::Timestamp(_, _)
        )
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
