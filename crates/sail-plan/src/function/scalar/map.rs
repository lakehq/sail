// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use datafusion::arrow::datatypes::{DataType, Field};
use datafusion::functions_nested::expr_fn;
use datafusion_common::{DFSchemaRef, ScalarValue};
use datafusion_expr::{ExprSchemable, ScalarUDF, cast, expr, lit, when};
use sail_common_datafusion::data_type::unwrap_dictionary_and_ree;
use sail_common_datafusion::metadata::field_with_type_metadata;
use sail_common_datafusion::type_coercion::binary_type_coercion::comparison_coercion;
use sail_common_datafusion::utils::items::ItemTaker;
use sail_function::scalar::array::array_from_values::ArrayFromValues;
use sail_function::scalar::collection::concat::Concat;
use sail_function::scalar::map::map_entries::MapEntries;
use sail_function::scalar::map::map_from::{MapFromArrays, MapFromEntries};
use sail_function::scalar::map::str_to_map::StrToMap;

use crate::config::MapKeyDedupPolicy;
use crate::error::{PlanError, PlanResult};
use crate::function::common::{ScalarFunction, ScalarFunctionInput};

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
    let (keys, values) = if input.function_context.plan_config.ansi_mode {
        (
            coerce_ansi_map_strings(keys, schema)?,
            coerce_ansi_map_strings(values, schema)?,
        )
    } else {
        (keys, values)
    };

    let array = ScalarUDF::from(ArrayFromValues::new());
    let keys = array.call(keys);
    let values = array.call(values);
    let last_value_wins =
        input.function_context.plan_config.map_key_dedup_policy == MapKeyDedupPolicy::LastWin;
    F::udf(MapFromArrays::new(last_value_wins))(ScalarFunctionInput {
        arguments: vec![keys, values],
        function_context: input.function_context,
    })
}

fn coerce_ansi_map_strings(
    arguments: Vec<expr::Expr>,
    schema: &DFSchemaRef,
) -> PlanResult<Vec<expr::Expr>> {
    let types = arguments
        .iter()
        .map(|argument| argument.get_type(schema.as_ref()))
        .collect::<Result<Vec<_>, _>>()?;
    if !types
        .iter()
        .any(|dt| unwrap_dictionary_and_ree(dt).is_string())
    {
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
            if unwrap_dictionary_and_ree(&source).is_string() && !target.is_binary() {
                // Spark retains nullable metadata for string-to-atomic casts in ANSI mode.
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
    let left = unwrap_dictionary_and_ree(left);
    let right = unwrap_dictionary_and_ree(right);
    if left == right {
        return Some(left.clone());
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

fn map_keys_with_metadata(map: expr::Expr, schema: &DFSchemaRef) -> expr::Expr {
    let keys = expr_fn::map_keys(map.clone());
    let Ok((_, map_field)) = map.to_field(schema.as_ref()) else {
        return keys;
    };
    let DataType::Map(entries, _) = unwrap_dictionary_and_ree(map_field.data_type()) else {
        return keys;
    };
    let DataType::Struct(fields) = entries.data_type() else {
        return keys;
    };
    let Some(key_field) = fields.first() else {
        return keys;
    };
    let item_field = field_with_type_metadata(Field::LIST_FIELD_DEFAULT_NAME, key_field, true);
    if item_field.metadata().is_empty() {
        return keys;
    }
    cast(keys, DataType::List(Arc::new(item_field)))
}

fn map_keys(input: ScalarFunctionInput) -> PlanResult<expr::Expr> {
    let map = input.arguments.one()?;
    Ok(map_keys_with_metadata(map, input.function_context.schema))
}

fn map_concat(input: ScalarFunctionInput) -> PlanResult<expr::Expr> {
    use datafusion_expr::Expr;

    use crate::function::common::ScalarFunctionBuilder as F;

    // If any input is NULL, return NULL
    // This is done by creating a CASE expression that checks each input for NULL
    if input.arguments.is_empty() {
        return Ok(lit(ScalarValue::Null));
    }

    let schema = input.function_context.schema;
    let any_null_value = input.arguments.iter().any(|map| {
        let Ok((_, map_field)) = map.to_field(schema.as_ref()) else {
            return false;
        };
        let DataType::Map(entries, _) = unwrap_dictionary_and_ree(map_field.data_type()) else {
            return false;
        };
        let DataType::Struct(fields) = entries.data_type() else {
            return false;
        };
        fields.get(1).is_some_and(|value_field| {
            value_field.is_nullable() && value_field.data_type().is_null()
        })
    });

    // Build the result expression
    let (keys, values): (Vec<_>, Vec<_>) = input
        .arguments
        .iter()
        .map(|map| {
            let map_keys = map_keys_with_metadata(map.clone(), schema);
            let mut map_values = expr_fn::map_values(map.clone());
            if any_null_value
                && let Ok(DataType::List(item_field)) = map_values.get_type(schema.as_ref())
                && !item_field.is_nullable()
            {
                let nullable_item = Arc::new(item_field.as_ref().clone().with_nullable(true));
                map_values = cast(map_values, DataType::List(nullable_item));
            }
            (map_keys, map_values)
        })
        .unzip();

    let keys = ScalarUDF::from(Concat::new()).call(keys);
    let values = ScalarUDF::from(Concat::new()).call(values);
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
    Ok(expr_fn::array_has(
        map_keys_with_metadata(map, input.function_context.schema),
        key,
    ))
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
        ("map_keys", F::custom(map_keys)),
        ("map_values", F::unary(expr_fn::map_values)),
        ("str_to_map", F::custom(str_to_map)),
    ]
}
