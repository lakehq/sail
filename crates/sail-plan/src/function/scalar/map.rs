// SPDX-License-Identifier: Apache-2.0

use datafusion::arrow::datatypes::DataType;
use datafusion::functions_nested::expr_fn;
use datafusion_common::ScalarValue;
use datafusion_expr::{ExprSchemable, ScalarUDF, cast, expr, lit, when};
use sail_common_datafusion::metadata::coerce_nested_type;
use sail_common_datafusion::type_coercion::binary_type_coercion::set_operation_coercion;
use sail_common_datafusion::utils::items::ItemTaker;
use sail_function::scalar::array::array_from_values::ArrayFromValues;
use sail_function::scalar::map::map_entries::MapEntries;
use sail_function::scalar::map::map_from::{MapFromArrays, MapFromEntries};
use sail_function::scalar::map::str_to_map::StrToMap;

use crate::config::MapKeyDedupPolicy;
use crate::error::{PlanError, PlanResult};
use crate::function::common::{FunctionContextInput, ScalarFunction, ScalarFunctionInput};
use crate::function::datetime_utils::{
    coerce_timestamp_ntz_array_element, coerce_timestamp_ntz_values,
};

fn map(input: ScalarFunctionInput) -> PlanResult<expr::Expr> {
    use crate::function::common::ScalarFunctionBuilder as F;

    if !input.arguments.len().is_multiple_of(2) {
        return Err(PlanError::InvalidArgument(format!(
            "map(k1, v1, k2, v2, ...): expect number of args to be multiple of 2, got {}",
            input.arguments.len()
        )));
    }

    let schema = input.function_context.schema;
    let (pairs, remainder) = input.arguments.as_chunks::<2>();
    debug_assert!(remainder.is_empty());
    let (keys, values): (Vec<_>, Vec<_>) = pairs
        .iter()
        .map(|[key, value]| (key.clone(), value.clone()))
        .unzip();
    let timezone = &input.function_context.plan_config.session_timezone;
    let keys = coerce_timestamp_ntz_values(keys, schema, timezone)?;
    let values = coerce_timestamp_ntz_values(values, schema, timezone)?;

    let array = ScalarUDF::from(ArrayFromValues::new());
    let keys = array.call(coerce_ansi_map_values(keys, &input.function_context)?);
    let values = array.call(coerce_ansi_map_values(values, &input.function_context)?);
    let last_value_wins =
        input.function_context.plan_config.map_key_dedup_policy == MapKeyDedupPolicy::LastWin;
    F::udf(MapFromArrays::new(last_value_wins))(ScalarFunctionInput {
        arguments: vec![keys, values],
        function_context: input.function_context,
    })
}

/// Map keys and values are widened independently before duplicate key checks.
fn coerce_ansi_map_values(
    arguments: Vec<expr::Expr>,
    context: &FunctionContextInput<'_>,
) -> PlanResult<Vec<expr::Expr>> {
    if !context.plan_config.ansi_mode || arguments.len() < 2 {
        return Ok(arguments);
    }
    let schema = context.schema;
    let types = arguments
        .iter()
        .map(|argument| argument.get_type(schema.as_ref()))
        .collect::<Result<Vec<_>, _>>()?;
    if types.windows(2).all(|pair| pair[0] == pair[1]) {
        return Ok(arguments);
    }
    let timezone = context.plan_config.session_timezone_label();
    let target = types
        .iter()
        .try_fold(DataType::Null, |previous, data_type| {
            set_operation_coercion(&previous, data_type, true, &timezone)
        })
        .ok_or_else(|| PlanError::analysis("map arguments have incompatible types"))?;
    let target = coerce_nested_type(target, &types.iter().collect::<Vec<_>>())?;
    arguments
        .into_iter()
        .zip(types)
        .map(|(argument, source)| {
            // Let the array constructor handle untyped NULL. Casting it here
            // would introduce a default interval range into the map's schema.
            if source.is_null() || source == target {
                return Ok(argument);
            }
            let converted = cast(argument, target.clone());
            if source.is_string() && !target.is_binary() {
                // Spark retains nullable metadata for string-to-atomic casts in ANSI mode.
                Ok(when(lit(true), converted).end()?)
            } else {
                Ok(converted)
            }
        })
        .collect()
}

fn map_from_arrays(input: ScalarFunctionInput) -> PlanResult<expr::Expr> {
    use crate::function::common::ScalarFunctionBuilder as F;

    let (keys, values) = input.arguments.two()?;
    let last_value_wins =
        input.function_context.plan_config.map_key_dedup_policy == MapKeyDedupPolicy::LastWin;
    F::udf(MapFromArrays::new(last_value_wins))(ScalarFunctionInput {
        arguments: vec![keys, values],
        function_context: input.function_context,
    })
}

fn map_from_entries(input: ScalarFunctionInput) -> PlanResult<expr::Expr> {
    use crate::function::common::ScalarFunctionBuilder as F;

    let entries = input.arguments.one()?;
    let last_value_wins =
        input.function_context.plan_config.map_key_dedup_policy == MapKeyDedupPolicy::LastWin;
    F::udf(MapFromEntries::new(last_value_wins))(ScalarFunctionInput {
        arguments: vec![entries],
        function_context: input.function_context,
    })
}

fn map_entries(input: ScalarFunctionInput) -> PlanResult<expr::Expr> {
    let map = input.arguments.one()?;
    Ok(ScalarUDF::from(MapEntries::new()).call(vec![map]))
}

fn map_concat(mut input: ScalarFunctionInput) -> PlanResult<expr::Expr> {
    use datafusion_expr::Expr;

    use crate::function::common::ScalarFunctionBuilder as F;

    // If any input is NULL, return NULL
    // This is done by creating a CASE expression that checks each input for NULL
    if input.arguments.is_empty() {
        return Ok(lit(ScalarValue::Null));
    }
    input.arguments = coerce_timestamp_ntz_values(
        input.arguments,
        input.function_context.schema,
        &input.function_context.plan_config.session_timezone,
    )?;

    // Build the result expression
    let (keys, values) = input
        .arguments
        .iter()
        .map(|map| {
            (
                expr_fn::map_keys(map.clone()),
                expr_fn::map_values(map.clone()),
            )
        })
        .unzip();

    let keys = expr_fn::array_concat(coerce_ansi_map_values(keys, &input.function_context)?);
    let values = expr_fn::array_concat(coerce_ansi_map_values(values, &input.function_context)?);
    let last_value_wins =
        input.function_context.plan_config.map_key_dedup_policy == MapKeyDedupPolicy::LastWin;
    let result = F::udf(MapFromArrays::new(last_value_wins))(ScalarFunctionInput {
        arguments: vec![keys, values],
        function_context: input.function_context,
    })?;

    // Wrap the result with CASE to handle NULLs:
    // CASE WHEN arg1 IS NULL OR arg2 IS NULL OR ... THEN NULL ELSE result END
    // We already checked that arguments is not empty, so reduce will always return Some
    match input
        .arguments
        .iter()
        .map(|arg| arg.clone().is_null())
        .reduce(|a, b| a.or(b))
    {
        Some(null_check) => Ok(Expr::Case(expr::Case {
            expr: None,
            when_then_expr: vec![(Box::new(null_check), Box::new(lit(ScalarValue::Null)))],
            else_expr: Some(Box::new(result)),
        })),
        _ => {
            // This should never happen because we checked arguments is not empty
            Ok(result)
        }
    }
}

fn map_contains_key(input: ScalarFunctionInput) -> PlanResult<expr::Expr> {
    let (map, key) = input.arguments.two()?;
    let (keys, key) = coerce_timestamp_ntz_array_element(
        expr_fn::map_keys(map),
        key,
        input.function_context.schema,
        &input.function_context.plan_config.session_timezone,
    )?;
    Ok(expr_fn::array_has(keys, key))
}

fn str_to_map(input: ScalarFunctionInput) -> PlanResult<expr::Expr> {
    use crate::function::common::ScalarFunctionBuilder as F;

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
    use crate::function::common::ScalarFunctionBuilder as F;

    vec![
        ("map", F::custom(map)),
        ("map_concat", F::custom(map_concat)),
        ("map_contains_key", F::custom(map_contains_key)),
        ("map_entries", F::custom(map_entries)),
        ("map_from_arrays", F::custom(map_from_arrays)),
        ("map_from_entries", F::custom(map_from_entries)),
        ("map_keys", F::unary(expr_fn::map_keys)),
        ("map_values", F::unary(expr_fn::map_values)),
        ("str_to_map", F::custom(str_to_map)),
    ]
}
