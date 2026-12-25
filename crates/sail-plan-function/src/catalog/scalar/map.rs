// SPDX-License-Identifier: Apache-2.0

use datafusion::arrow::datatypes::DataType;
use datafusion_common::ScalarValue;
use datafusion_expr::ScalarUDF;
use sail_common_datafusion::type_coercion::binary_type_coercion::comparison_coercion;
use sail_common_datafusion::utils::items::ItemTaker;
use sail_function::scalar::array::array_from_values::ArrayFromValues;
use sail_function::scalar::map::map_entries::MapEntries;
use sail_function::scalar::map::map_from::{MapFromArrays, MapFromEntries};
use sail_function::scalar::map::str_to_map::StrToMap;

use crate::catalog::common::{ScalarFunction, ScalarFunctionInput};
use crate::catalog::config::MapKeyDedupPolicy;
use crate::catalog::datetime_utils::{
    coerce_timestamp_ntz_array_element, coerce_timestamp_ntz_values,
};
use crate::catalog::error::{PlanError, PlanResult};
use crate::expr::{FunctionExpr, TypeEvalContext, call_udf, cast, lit, udf_fn, when};

fn map(input: ScalarFunctionInput) -> PlanResult<FunctionExpr> {
    use crate::catalog::common::ScalarFunctionBuilder as F;

    if !input.arguments.len().is_multiple_of(2) {
        return Err(PlanError::InvalidArgument(format!(
            "map(k1, v1, k2, v2, ...): expect number of args to be multiple of 2, got {}",
            input.arguments.len()
        )));
    }

    let type_ctx = input.function_context.type_ctx;
    let (pairs, remainder) = input.arguments.as_chunks::<2>();
    debug_assert!(remainder.is_empty());
    let (keys, values): (Vec<_>, Vec<_>) = pairs
        .iter()
        .map(|[key, value]| (key.clone(), value.clone()))
        .unzip();
    let (keys, values) = if input.function_context.plan_config.ansi_mode {
        (
            coerce_ansi_map_strings(keys, type_ctx)?,
            coerce_ansi_map_strings(values, type_ctx)?,
        )
    } else {
        (keys, values)
    };
    let timezone = &input.function_context.plan_config.session_timezone;
    let keys = coerce_timestamp_ntz_values(keys, type_ctx, timezone)?;
    let values = coerce_timestamp_ntz_values(values, type_ctx, timezone)?;

    let array = std::sync::Arc::new(ScalarUDF::from(ArrayFromValues::new()));
    let keys = call_udf(std::sync::Arc::clone(&array), keys);
    let values = call_udf(array, values);
    let last_value_wins =
        input.function_context.plan_config.map_key_dedup_policy == MapKeyDedupPolicy::LastWin;
    F::udf(MapFromArrays::new(last_value_wins))(ScalarFunctionInput {
        arguments: vec![keys, values],
        function_context: input.function_context,
    })
}

fn coerce_ansi_map_strings(
    arguments: Vec<FunctionExpr>,
    type_ctx: &TypeEvalContext<'_>,
) -> PlanResult<Vec<FunctionExpr>> {
    let types = arguments
        .iter()
        .map(|argument| argument.data_type(type_ctx))
        .collect::<PlanResult<Vec<_>>>()?;
    if !types.iter().any(DataType::is_string) {
        return Ok(arguments);
    }
    let target = types
        .iter()
        .try_fold(DataType::Null, |previous, data_type| {
            ansi_map_common_type(&previous, data_type)
        })
        .ok_or_else(|| PlanError::analysis("map arguments have incompatible types"))?;
    arguments
        .into_iter()
        .zip(types)
        .map(|(argument, source)| {
            if source == target {
                return Ok(argument);
            }
            let converted = cast(argument, target.clone());
            if source.is_string() && !target.is_binary() {
                Ok(when(lit(true), converted).end()?)
            } else {
                Ok(converted)
            }
        })
        .collect()
}

fn ansi_map_common_type(left: &DataType, right: &DataType) -> Option<DataType> {
    if left == right || right.is_null() {
        return Some(left.clone());
    }
    if left.is_null() {
        return Some(right.clone());
    }
    if left.is_string() != right.is_string() {
        let atomic = if left.is_string() { right } else { left };
        return if atomic.is_integer() {
            Some(DataType::Int64)
        } else if atomic.is_numeric() {
            Some(DataType::Float64)
        } else if atomic.is_nested()
            || matches!(atomic, DataType::Interval(_) | DataType::Duration(_))
        {
            None
        } else {
            Some(atomic.clone())
        };
    }
    if left.is_numeric() && right.is_numeric() && (left.is_floating() || right.is_floating()) {
        return Some(DataType::Float64);
    }
    comparison_coercion(left, right)
}

fn map_from_arrays(input: ScalarFunctionInput) -> PlanResult<FunctionExpr> {
    use crate::catalog::common::ScalarFunctionBuilder as F;

    let (keys, values) = input.arguments.two()?;
    let last_value_wins =
        input.function_context.plan_config.map_key_dedup_policy == MapKeyDedupPolicy::LastWin;
    F::udf(MapFromArrays::new(last_value_wins))(ScalarFunctionInput {
        arguments: vec![keys, values],
        function_context: input.function_context,
    })
}

fn map_from_entries(input: ScalarFunctionInput) -> PlanResult<FunctionExpr> {
    use crate::catalog::common::ScalarFunctionBuilder as F;

    let entries = input.arguments.one()?;
    let last_value_wins =
        input.function_context.plan_config.map_key_dedup_policy == MapKeyDedupPolicy::LastWin;
    F::udf(MapFromEntries::new(last_value_wins))(ScalarFunctionInput {
        arguments: vec![entries],
        function_context: input.function_context,
    })
}

fn map_entries(input: ScalarFunctionInput) -> PlanResult<FunctionExpr> {
    let map = input.arguments.one()?;
    Ok(call_udf(ScalarUDF::from(MapEntries::new()), vec![map]))
}

fn map_concat(mut input: ScalarFunctionInput) -> PlanResult<FunctionExpr> {
    use crate::catalog::common::ScalarFunctionBuilder as F;

    if input.arguments.is_empty() {
        return Ok(lit(ScalarValue::Null));
    }
    input.arguments = coerce_timestamp_ntz_values(
        input.arguments,
        input.function_context.type_ctx,
        &input.function_context.plan_config.session_timezone,
    )?;

    let (keys, values) = input
        .arguments
        .iter()
        .map(|map| {
            (
                udf_fn::map_keys(map.clone()),
                udf_fn::map_values(map.clone()),
            )
        })
        .unzip();

    let keys = udf_fn::array_concat(keys);
    let values = udf_fn::array_concat(values);
    let last_value_wins =
        input.function_context.plan_config.map_key_dedup_policy == MapKeyDedupPolicy::LastWin;
    let result = F::udf(MapFromArrays::new(last_value_wins))(ScalarFunctionInput {
        arguments: vec![keys, values],
        function_context: input.function_context,
    })?;

    match input
        .arguments
        .iter()
        .map(|arg| arg.clone().is_null())
        .reduce(|a, b| a.or(b))
    {
        Some(null_check) => when(null_check, lit(ScalarValue::Null)).otherwise(result),
        _ => Ok(result),
    }
}

fn map_contains_key(input: ScalarFunctionInput) -> PlanResult<FunctionExpr> {
    let (map, key) = input.arguments.two()?;
    let (keys, key) = coerce_timestamp_ntz_array_element(
        udf_fn::map_keys(map),
        key,
        input.function_context.type_ctx,
        &input.function_context.plan_config.session_timezone,
    )?;
    Ok(udf_fn::array_has(keys, key))
}

fn str_to_map(input: ScalarFunctionInput) -> PlanResult<FunctionExpr> {
    use crate::catalog::common::ScalarFunctionBuilder as F;

    let (strs, delims) = input.arguments.at_least_one()?;
    let pair_delims = delims.first().cloned().unwrap_or(lit(","));
    let key_value_delims = delims.get(1).cloned().unwrap_or(lit(":"));
    let last_value_wins =
        input.function_context.plan_config.map_key_dedup_policy == MapKeyDedupPolicy::LastWin;
    F::udf(StrToMap::new(last_value_wins))(ScalarFunctionInput {
        arguments: vec![strs, pair_delims, key_value_delims],
        function_context: input.function_context,
    })
}

pub(super) fn list_built_in_map_functions() -> Vec<(&'static str, ScalarFunction)> {
    use crate::catalog::common::ScalarFunctionBuilder as F;

    vec![
        ("map", F::custom(map)),
        ("map_concat", F::custom(map_concat)),
        ("map_contains_key", F::custom(map_contains_key)),
        ("map_entries", F::custom(map_entries)),
        ("map_from_arrays", F::custom(map_from_arrays)),
        ("map_from_entries", F::custom(map_from_entries)),
        ("map_keys", F::unary(udf_fn::map_keys)),
        ("map_values", F::unary(udf_fn::map_values)),
        ("str_to_map", F::custom(str_to_map)),
    ]
}
