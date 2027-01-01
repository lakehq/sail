// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use datafusion::arrow::datatypes::{DataType, Field};
use datafusion::functions_nested::expr_fn;
use datafusion_common::{DFSchemaRef, ScalarValue};
use datafusion_expr::{ExprSchemable, ScalarUDF, expr, lit, when};
use sail_common_datafusion::data_type::{list_element_field, unwrap_dictionary_and_ree};
use sail_common_datafusion::metadata::{
    TYPE_METADATA_KEYS, cast_expr_to_field, cast_with_type_metadata, coerced_type_field,
    data_type_contains_time, fields_have_same_logical_type, widen_mixed_time_arguments,
};
use sail_common_datafusion::type_coercion::binary_type_coercion::{
    comparison_coercion, set_operation_coercion,
};
use sail_common_datafusion::utils::items::ItemTaker;
use sail_function::scalar::array::array_from_values::ArrayFromValues;
use sail_function::scalar::collection::concat::Concat;
use sail_function::scalar::map::map_entries::MapEntries;
use sail_function::scalar::map::map_from::{MapFromArrays, MapFromEntries};
use sail_function::scalar::map::map_keys::MapKeys;
use sail_function::scalar::map::str_to_map::StrToMap;
use sail_function::scalar::r#struct::struct_rename::can_cast_struct_for_coercion;

use super::array::widen_time_array_element;
use crate::config::MapKeyDedupPolicy;
use crate::error::{PlanError, PlanResult};
use crate::function::common::{ScalarFunction, ScalarFunctionInput};
use crate::function::datetime_utils::{
    TimeStringCoercion, cast_expr_preserving_structs, coerce_time_values,
    coerce_timestamp_ntz_array_element, coerce_timestamp_ntz_values, widen_time_types,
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
    let ansi_mode = input.function_context.plan_config.ansi_mode;
    let (keys, values) = if ansi_mode {
        (
            coerce_ansi_map_strings(keys, schema)?,
            coerce_ansi_map_strings(values, schema)?,
        )
    } else {
        (keys, values)
    };
    let timezone = &input.function_context.plan_config.session_timezone;
    let tz_label = input.function_context.plan_config.session_timezone_label();
    let keys = coerce_timestamp_ntz_values(keys, schema, timezone)?;
    let values = coerce_timestamp_ntz_values(values, schema, timezone)?;
    let keys = coerce_time_values(keys, schema, ansi_mode, Some(tz_label.as_ref()))?;
    let values = coerce_time_values(values, schema, ansi_mode, Some(tz_label.as_ref()))?;
    let keys = widen_mixed_time_arguments(keys, schema);
    let values = widen_mixed_time_arguments(values, schema);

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
    let fields = arguments
        .iter()
        .map(|argument| argument.to_field(schema.as_ref()).map(|(_, f)| f))
        .collect::<Result<Vec<_>, _>>()?;
    if !fields.iter().any(|f| f.data_type().is_string()) {
        return Ok(arguments);
    }
    let target = fields
        .iter()
        .try_fold(DataType::Null, |previous, field| {
            ansi_map_common_type(&previous, field.data_type())
        })
        .ok_or_else(|| PlanError::analysis("map arguments have incompatible types"))?;
    let field_refs: Vec<&Field> = fields.iter().map(AsRef::as_ref).collect();
    let target_field = coerced_type_field(&Field::new("cast", target.clone(), true), &field_refs)?;
    let has_top_level_meta = TYPE_METADATA_KEYS
        .iter()
        .any(|&key| target_field.metadata().contains_key(key));
    arguments
        .into_iter()
        .zip(fields)
        .map(|(argument, src_field)| {
            let source = src_field.data_type();
            if source.is_null() || fields_have_same_logical_type(src_field.as_ref(), &target_field)
            {
                return Ok(argument);
            }
            let converted = cast_expr_to_field(argument, src_field.as_ref(), &target_field);
            if source.is_string() && !target.is_binary() {
                // Spark retains nullable metadata for string-to-atomic casts in ANSI mode.
                let nullable_expr = when(lit(true), converted).end()?;
                if has_top_level_meta {
                    Ok(cast_with_type_metadata(nullable_expr, &target_field))
                } else {
                    Ok(nullable_expr)
                }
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

fn map_keys_expr(map: expr::Expr) -> expr::Expr {
    ScalarUDF::from(MapKeys::new()).call(vec![map])
}

fn map_concat_diff_types_err() -> PlanError {
    PlanError::analysis(
        "[DATATYPE_MISMATCH.DATA_DIFF_TYPES] Input to `map_concat` should all be the same type.",
    )
}

fn is_nullable_string_key_promotion(src_dt: &DataType, target_dt: &DataType) -> bool {
    let src = unwrap_dictionary_and_ree(src_dt);
    let dst = unwrap_dictionary_and_ree(target_dt);
    src.is_string()
        && !dst.is_string()
        && !matches!(
            dst,
            DataType::Binary | DataType::LargeBinary | DataType::BinaryView
        )
}

fn contains_nullable_map_key_promotion(src: &DataType, dst: &DataType, is_key: bool) -> bool {
    if is_key && is_nullable_string_key_promotion(src, dst) {
        return true;
    }
    match (
        unwrap_dictionary_and_ree(src),
        unwrap_dictionary_and_ree(dst),
    ) {
        (l_list, r_list)
            if let (Some(lf), Some(rf)) =
                (list_element_field(l_list), list_element_field(r_list)) =>
        {
            contains_nullable_map_key_promotion(lf.data_type(), rf.data_type(), false)
        }
        (DataType::Struct(sf), DataType::Struct(tf)) if sf.len() == tf.len() => sf
            .iter()
            .zip(tf.iter())
            .any(|(s, t)| contains_nullable_map_key_promotion(s.data_type(), t.data_type(), false)),
        (DataType::Map(se, _), DataType::Map(te, _)) => {
            if let (DataType::Struct(skv), DataType::Struct(tkv)) = (se.data_type(), te.data_type())
                && let ([sk, sv], [tk, tv]) = (skv.as_ref(), tkv.as_ref())
            {
                contains_nullable_map_key_promotion(sk.data_type(), tk.data_type(), true)
                    || contains_nullable_map_key_promotion(sv.data_type(), tv.data_type(), false)
            } else {
                false
            }
        }
        _ => false,
    }
}

fn contains_string_to_timestamp_cast(src: &DataType, dst: &DataType) -> bool {
    match (
        unwrap_dictionary_and_ree(src),
        unwrap_dictionary_and_ree(dst),
    ) {
        (s, DataType::Timestamp(_, _)) if s.is_string() => true,
        (l_list, r_list)
            if let (Some(lf), Some(rf)) =
                (list_element_field(l_list), list_element_field(r_list)) =>
        {
            contains_string_to_timestamp_cast(lf.data_type(), rf.data_type())
        }
        (DataType::Struct(sf), DataType::Struct(tf)) if sf.len() == tf.len() => sf
            .iter()
            .zip(tf.iter())
            .any(|(s, t)| contains_string_to_timestamp_cast(s.data_type(), t.data_type())),
        (DataType::Map(se, _), DataType::Map(te, _)) => {
            contains_string_to_timestamp_cast(se.data_type(), te.data_type())
        }
        _ => false,
    }
}

fn concat_map_lists_preserving_metadata(
    lists: Vec<expr::Expr>,
    schema: &DFSchemaRef,
    ansi_mode: bool,
    session_timezone: &str,
    is_key: bool,
) -> PlanResult<expr::Expr> {
    let fields = lists
        .iter()
        .map(|list| list.to_field(schema.as_ref()).map(|(_, f)| f))
        .collect::<Result<Vec<_>, _>>()?;
    let mut elem_fields: Vec<&Field> = Vec::with_capacity(fields.len());
    let mut use_large_list = false;
    for f in &fields {
        let dt = unwrap_dictionary_and_ree(f.data_type());
        if matches!(dt, DataType::LargeList(_) | DataType::LargeListView(_)) {
            use_large_list = true;
        }
        let Some(elem) = list_element_field(dt) else {
            return Err(map_concat_diff_types_err());
        };
        elem_fields.push(elem.as_ref());
    }
    let any_time = fields
        .iter()
        .any(|f| data_type_contains_time(f.data_type()));
    let needs_unification = any_time || {
        let mut non_null = elem_fields.iter().filter(|f| !f.data_type().is_null());
        non_null.next().is_some_and(|first| {
            non_null.any(|f| !f.data_type().equals_datatype(first.data_type()))
        })
    };
    let lists = if needs_unification {
        let string_mode = if ansi_mode {
            TimeStringCoercion::PromoteToTime {
                reject_nullable_map_key: true,
            }
        } else {
            TimeStringCoercion::PromoteToString
        };
        let common_elem_dt = elem_fields
            .iter()
            .try_fold(None::<DataType>, |acc, f| match acc {
                None => Some(Some(f.data_type().clone())),
                Some(prev) if any_time => {
                    widen_time_types(&prev, f.data_type(), string_mode, Some(session_timezone))
                        .map(Some)
                }
                Some(prev) => {
                    set_operation_coercion(&prev, f.data_type(), ansi_mode, session_timezone)
                        .map(Some)
                }
            })
            .flatten()
            .ok_or_else(map_concat_diff_types_err)?;
        // Spark's `MapType` widening rejects any key promotion where `Cast.forceNullable` is true
        // (including all `STRING -> non-STRING/non-BINARY` ANSI map keys), and nested ANSI
        // `STRING -> TIMESTAMP` lowering is out of scope for Part 1 (do not emit raw UTC Arrow casts).
        if ansi_mode
            && elem_fields.iter().any(|f| {
                contains_nullable_map_key_promotion(f.data_type(), &common_elem_dt, is_key)
                    || contains_string_to_timestamp_cast(f.data_type(), &common_elem_dt)
            })
        {
            return Err(map_concat_diff_types_err());
        }
        let elem_nullable = !is_key || elem_fields.iter().any(|f| f.is_nullable());
        let target_elem = coerced_type_field(
            &Field::new("item", common_elem_dt, elem_nullable),
            &elem_fields,
        )?;
        let target_list_dt = if use_large_list {
            DataType::LargeList(Arc::new(target_elem))
        } else {
            DataType::List(Arc::new(target_elem))
        };
        lists
            .into_iter()
            .zip(fields.iter())
            .map(|(list, f)| {
                if f.data_type() == &target_list_dt
                    || !can_cast_struct_for_coercion(f.data_type(), &target_list_dt)
                {
                    Ok(list)
                } else {
                    cast_expr_preserving_structs(list, target_list_dt.clone(), schema.as_ref())
                }
            })
            .collect::<PlanResult<Vec<_>>>()?
    } else {
        lists
    };
    Ok(ScalarUDF::from(Concat::new()).call(lists))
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
    let (keys, values): (Vec<_>, Vec<_>) = input
        .arguments
        .iter()
        .map(|map| (map_keys_expr(map.clone()), expr_fn::map_values(map.clone())))
        .unzip();

    let ansi_mode = input.function_context.plan_config.ansi_mode;
    let session_timezone = input.function_context.plan_config.session_timezone_label();
    let keys = concat_map_lists_preserving_metadata(
        keys,
        input.function_context.schema,
        ansi_mode,
        &session_timezone,
        true,
    )?;
    let values = concat_map_lists_preserving_metadata(
        values,
        input.function_context.schema,
        ansi_mode,
        &session_timezone,
        false,
    )?;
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
    let schema = input.function_context.schema;
    let (map, key) = input.arguments.two()?;
    let (keys, key) = coerce_timestamp_ntz_array_element(
        map_keys_expr(map),
        key,
        schema,
        &input.function_context.plan_config.session_timezone,
    )?;
    let tz_label = input.function_context.plan_config.session_timezone_label();
    let (keys, key) = widen_time_array_element(
        keys,
        key,
        schema,
        Some(tz_label.as_ref()),
        "map_contains_key",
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
        ("map_keys", F::unary(map_keys_expr)),
        ("map_values", F::unary(expr_fn::map_values)),
        ("str_to_map", F::custom(str_to_map)),
    ]
}
