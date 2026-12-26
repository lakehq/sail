// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use arrow::datatypes::{DataType, TimeUnit};
use datafusion_common::ScalarValue;
use datafusion_expr::{HigherOrderUDF, ScalarUDF};
use sail_common_datafusion::utils::items::ItemTaker;
use sail_function::scalar::conditional::coalesce::CoalesceFunc;
use sail_function::scalar::conditional::coalesce_lazy::CoalesceLazy;
use sail_function::scalar::conversion::cast_string_to_int32::CastStringToInt32;
use sail_function::scalar::conversion::to_string::ToUtf8;
use sail_function::scalar::datetime::date::Date;
use sail_function::scalar::datetime::timestamp::Timestamp;

use super::lambda::lambda_with_fresh_parameter;
use crate::catalog::common::{FunctionContextInput, ScalarFunction, ScalarFunctionInput};
use crate::catalog::datetime_utils::{
    cast_to_session_timestamp, coerce_timestamp_ntz_values, is_timestamp_ntz_mix,
};
use crate::catalog::error::{PlanError, PlanResult};
use crate::expr::{FunctionExpr, call_higher_order, call_udf, cast, lit, try_cast, udf_fn, when};

fn case(input: ScalarFunctionInput) -> PlanResult<FunctionExpr> {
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
    let when_then: Vec<(FunctionExpr, FunctionExpr)> =
        conditions.into_iter().zip(&mut values).collect();
    Ok(FunctionExpr::Case {
        expr: None,
        when_then,
        else_expr: values.next().map(Box::new),
    })
}

fn if_expr(input: ScalarFunctionInput) -> PlanResult<FunctionExpr> {
    let ScalarFunctionInput {
        arguments,
        function_context,
    } = input;
    let (when_expr, then_expr, else_expr) = arguments.three()?;
    let values = coerce_date_timestamp_values(vec![then_expr, else_expr], &function_context)?;
    let values =
        crate::catalog::common::coerce_ansi_integral_float_values(values, &function_context)?;
    let (then_expr, else_expr) = coerce_string_temporal_values(values, &function_context)?.two()?;
    Ok(FunctionExpr::Case {
        expr: None,
        when_then: vec![(when_expr, then_expr)],
        else_expr: Some(Box::new(else_expr)),
    })
}

fn coalesce(input: ScalarFunctionInput) -> PlanResult<FunctionExpr> {
    let ScalarFunctionInput {
        arguments,
        function_context,
    } = input;
    let type_ctx = function_context.type_ctx;
    let is_untyped_null =
        |x: &FunctionExpr| matches!(x.as_literal(type_ctx), Some(ScalarValue::Null));
    let arguments = if arguments.iter().all(is_untyped_null) {
        arguments
    } else {
        arguments
            .into_iter()
            .filter(|x| !is_untyped_null(x))
            .collect()
    };
    let arguments = coerce_date_timestamp_values(arguments, &function_context)?;
    let arguments =
        crate::catalog::common::coerce_ansi_integral_float_values(arguments, &function_context)?;
    let arguments = coerce_string_temporal_values(arguments, &function_context)?;
    if arguments.len() > 1 && !arguments.iter().any(FunctionExpr::contains_python_udf) {
        let arg_fields = arguments
            .iter()
            .map(|arg| arg.infer_field(type_ctx))
            .collect::<PlanResult<Vec<_>>>()?;
        let arg_types = arg_fields
            .iter()
            .map(|f| f.data_type().clone())
            .collect::<Vec<_>>();
        let return_metadata = datafusion_expr::ScalarUDFImpl::return_field_from_args(
            &CoalesceFunc::new(),
            datafusion_expr::ReturnFieldArgs {
                arg_fields: &arg_fields,
                scalar_arguments: &vec![None; arg_fields.len()],
            },
        )
        .ok()
        .map(|f| {
            f.metadata()
                .iter()
                .map(|(k, v)| (k.clone(), v.clone()))
                .collect::<std::collections::BTreeMap<_, _>>()
        })
        .unwrap_or_default();
        let arguments = if let Ok(target_types) =
            datafusion_expr::ScalarUDFImpl::coerce_types(&CoalesceFunc::new(), &arg_types)
            && target_types.len() == arguments.len()
        {
            arguments
                .into_iter()
                .zip(arg_types)
                .zip(target_types)
                .map(|((arg, from), to)| if from == to { arg } else { cast(arg, to) })
                .collect()
        } else {
            arguments
        };
        let mut iter = arguments.into_iter();
        let first = iter
            .next()
            .ok_or_else(|| PlanError::invalid("coalesce requires arguments"))?;
        let lazy_args: Vec<FunctionExpr> = std::iter::once(first)
            .chain(iter.map(|arg| lambda_with_fresh_parameter(arg, "_coalesce")))
            .collect();
        let lazy_udf = if return_metadata.is_empty() {
            CoalesceLazy::new()
        } else {
            CoalesceLazy::with_metadata(return_metadata)
        };
        return Ok(call_higher_order(
            HigherOrderUDF::new_from_impl(lazy_udf),
            lazy_args,
        ));
    }
    Ok(call_udf(ScalarUDF::from(CoalesceFunc::new()), arguments))
}

fn nvl2(input: ScalarFunctionInput) -> PlanResult<FunctionExpr> {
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

fn nullif(input: ScalarFunctionInput) -> PlanResult<FunctionExpr> {
    let ScalarFunctionInput {
        arguments,
        function_context,
    } = input;
    let (left, right) = arguments.two()?;
    let type_ctx = function_context.type_ctx;
    let left_type = left.data_type(type_ctx)?;
    let timezone = &function_context.plan_config.session_timezone;
    let right_type = right.data_type(type_ctx)?;
    if right_type == left_type || right_type.is_null() {
        return Ok(udf_fn::nullif(left, right));
    }
    let (left_value, right_value) =
        coerce_date_timestamp_values(vec![left.clone(), right], &function_context)?.two()?;
    let left_value_type = left_value.data_type(type_ctx)?;
    let right_value_type = right_value.data_type(type_ctx)?;
    let condition = if is_timestamp_ntz_mix(&[left_value_type.clone(), right_value_type.clone()]) {
        cast_to_session_timestamp(left_value, &left_value_type, timezone).eq(
            cast_to_session_timestamp(right_value, &right_value_type, timezone),
        )
    } else {
        left_value.eq(right_value)
    };
    when(condition, lit(ScalarValue::try_from(&left_type)?)).otherwise(left)
}

fn nvl(input: ScalarFunctionInput) -> PlanResult<FunctionExpr> {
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

fn coerce_date_timestamp_values(
    values: Vec<FunctionExpr>,
    function_context: &FunctionContextInput<'_>,
) -> PlanResult<Vec<FunctionExpr>> {
    let data_types = values
        .iter()
        .map(|value| value.data_type(function_context.type_ctx))
        .collect::<PlanResult<Vec<_>>>()?;
    if data_types.iter().any(is_string_type) || !data_types.iter().any(is_date_type) {
        return Ok(values);
    }
    let local = if data_types
        .iter()
        .any(|data_type| matches!(data_type, DataType::Timestamp(_, Some(_))))
    {
        true
    } else if data_types
        .iter()
        .any(|data_type| matches!(data_type, DataType::Timestamp(_, None)))
    {
        false
    } else {
        return Ok(values);
    };
    let timezone = &function_context.plan_config.session_timezone;
    Ok(values
        .into_iter()
        .zip(data_types)
        .map(|(value, data_type)| {
            let (value, data_type) = if is_date_type(&data_type) {
                let data_type = DataType::Timestamp(TimeUnit::Microsecond, None);
                (cast(value, data_type.clone()), data_type)
            } else {
                (value, data_type)
            };
            if local {
                cast_to_session_timestamp(value, &data_type, timezone)
            } else {
                value
            }
        })
        .collect())
}

fn coerce_string_temporal_values(
    arguments: Vec<FunctionExpr>,
    function_context: &FunctionContextInput<'_>,
) -> PlanResult<Vec<FunctionExpr>> {
    let data_types = arguments
        .iter()
        .map(|arg| arg.data_type(function_context.type_ctx))
        .collect::<PlanResult<Vec<_>>>()?;
    let has_string = data_types.iter().any(is_string_type);
    let temporal_type =
        common_temporal_type(&data_types, &function_context.plan_config.session_timezone);
    let arguments = if has_string {
        if let Some(temporal_type) = temporal_type {
            if function_context.plan_config.ansi_mode {
                arguments
                    .into_iter()
                    .zip(data_types.iter())
                    .map(|(arg, data_type)| coerce_to_temporal(arg, data_type, &temporal_type))
                    .collect::<PlanResult<Vec<_>>>()?
            } else {
                arguments
                    .into_iter()
                    .zip(data_types)
                    .map(|(arg, data_type)| {
                        if is_temporal_type(&data_type) {
                            call_udf(
                                ScalarUDF::from(ToUtf8::new().with_timezone(Some(
                                    function_context.plan_config.session_timezone.clone(),
                                ))),
                                vec![arg],
                            )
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
            function_context.type_ctx,
            &function_context.plan_config.session_timezone,
        )?
    };
    Ok(arguments)
}

fn coerce_to_temporal(
    arg: FunctionExpr,
    data_type: &DataType,
    target_type: &DataType,
) -> PlanResult<FunctionExpr> {
    if data_type == target_type {
        return Ok(arg);
    }
    if is_string_type(data_type) {
        match target_type {
            DataType::Date32 => Ok(call_udf(ScalarUDF::from(Date::new(false)), vec![arg])),
            DataType::Timestamp(_, timezone) => Ok(call_udf(
                ScalarUDF::from(Timestamp::try_new(timezone.clone(), true, false)?),
                vec![arg],
            )),
            _ => Ok(cast(arg, target_type.clone())),
        }
    } else if is_temporal_type(data_type) {
        Ok(cast(arg, target_type.clone()))
    } else {
        Ok(arg)
    }
}

fn common_temporal_type(data_types: &[DataType], session_timezone: &Arc<str>) -> Option<DataType> {
    if data_types
        .iter()
        .any(|data_type| matches!(data_type, DataType::Timestamp(_, Some(_))))
    {
        Some(DataType::Timestamp(
            TimeUnit::Microsecond,
            Some(Arc::clone(session_timezone)),
        ))
    } else if data_types
        .iter()
        .any(|data_type| matches!(data_type, DataType::Timestamp(_, None)))
    {
        Some(DataType::Timestamp(TimeUnit::Microsecond, None))
    } else {
        data_types
            .iter()
            .any(is_date_type)
            .then_some(DataType::Date32)
    }
}

fn is_string_type(data_type: &DataType) -> bool {
    matches!(
        data_type,
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View
    )
}

fn is_temporal_type(data_type: &DataType) -> bool {
    is_date_type(data_type) || matches!(data_type, DataType::Timestamp(_, _))
}

fn is_date_type(data_type: &DataType) -> bool {
    matches!(data_type, DataType::Date32 | DataType::Date64)
}

pub(super) fn list_built_in_conditional_functions() -> Vec<(&'static str, ScalarFunction)> {
    use crate::catalog::common::ScalarFunctionBuilder as F;

    vec![
        ("coalesce", F::custom(coalesce)),
        ("if", F::custom(if_expr)),
        ("ifnull", F::custom(nvl)),
        ("nanvl", F::binary(udf_fn::nanvl)),
        ("nullif", F::custom(nullif)),
        ("nullifzero", F::custom(nullifzero)),
        ("nvl", F::custom(nvl)),
        ("nvl2", F::custom(nvl2)),
        ("zeroifnull", F::custom(zeroifnull)),
        ("when", F::custom(case)),
        ("case", F::custom(case)),
    ]
}

fn nullifzero(input: ScalarFunctionInput) -> PlanResult<FunctionExpr> {
    let ScalarFunctionInput {
        arguments,
        function_context,
    } = input;
    let arg = arguments.one()?;
    let ansi_mode = function_context.plan_config.ansi_mode;
    let condition = match arg.data_type(function_context.type_ctx)? {
        data_type if is_string_type(&data_type) => {
            let value = if ansi_mode {
                cast(arg.clone(), DataType::Int64)
            } else {
                call_udf(ScalarUDF::from(CastStringToInt32::new()), vec![arg.clone()])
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
    when(condition, lit(ScalarValue::Null)).otherwise(arg)
}

fn zeroifnull(input: ScalarFunctionInput) -> PlanResult<FunctionExpr> {
    let ScalarFunctionInput {
        arguments,
        function_context,
    } = input;
    let arg = arguments.one()?;
    let ansi_mode = function_context.plan_config.ansi_mode;
    let (arg, zero) = match arg.data_type(function_context.type_ctx)? {
        DataType::Float32 if ansi_mode => (cast(arg, DataType::Float64), lit(0_i32)),
        data_type if is_string_type(&data_type) && ansi_mode => {
            (cast(arg, DataType::Int64), lit(0_i32))
        }
        data_type if is_string_type(&data_type) => (arg, lit("0")),
        DataType::Decimal128(precision, scale) => {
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
    Ok(call_udf(
        ScalarUDF::from(CoalesceFunc::new()),
        vec![arg, zero],
    ))
}
