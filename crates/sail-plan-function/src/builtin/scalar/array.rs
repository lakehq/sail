// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use datafusion::arrow::datatypes::{DataType, TimeUnit};
use datafusion_common::ScalarValue;
use datafusion_expr::{HigherOrderUDF, ScalarUDF, ScalarUDFImpl};
use datafusion_functions_nested::string::ArrayToString;
use sail_common::utils::string::SPARK_WHITESPACE_OR_ISO_CONTROL_CHARACTERS;
use sail_common_datafusion::utils::items::ItemTaker;
use sail_function::scalar::array::array_compact::ArrayCompact;
use sail_function::scalar::array::array_from_values::ArrayFromValues;
use sail_function::scalar::array::array_intersect::ArrayIntersect;
use sail_function::scalar::array::array_min_max::{ArrayMax, ArrayMin};
use sail_function::scalar::array::array_position::ArrayPosition;
use sail_function::scalar::array::arrays_zip::ArraysZip;
use sail_function::scalar::array::sequence::{Sequence, SequenceLazy};
use sail_function::scalar::array::shuffle::Shuffle;
use sail_function::scalar::conditional::coalesce::CoalesceFunc;
use sail_function::scalar::datetime::convert_tz::ConvertTz;
use sail_function::scalar::datetime::date::Date;
use sail_function::scalar::datetime::timestamp::Timestamp;
use sail_function::scalar::misc::raise_error::RaiseError;
use sail_function::scalar::string::btrim::BTrimFunc;

use crate::builtin::common::{ScalarFunction, ScalarFunctionInput};
use crate::builtin::is_spark_compatible_arrow_fixed_offset;
use crate::builtin::scalar::datetime::{
    coerce_timestamp_ntz_array_element, coerce_timestamp_ntz_arrays, with_timestamp_ntz_coercion,
};
use crate::builtin::scalar::lambda::lambda_with_fresh_parameter;
use crate::error::{PlanFunctionError, PlanFunctionResult};
use crate::kernel::{
    BoundExpr, builtin, call_higher_order, call_udf, cast, is_null, lit, not, or, private_cast,
    when,
};

fn array_repeat(input: ScalarFunctionInput) -> PlanFunctionResult<BoundExpr> {
    let (element, count) = input.arguments.two()?;
    let count = cast(count, DataType::Int64);
    let output_type = make_nullable_array_type(
        &builtin::array_repeat(element.clone(), count.clone()).data_type()?,
    );
    array_repeat_with_nullable_element(element, count, output_type)
}

fn array_repeat_with_nullable_element(
    element: BoundExpr,
    count: BoundExpr,
    output_type: DataType,
) -> PlanFunctionResult<BoundExpr> {
    let element_type = make_nullable_array_type(&element.data_type()?);
    let nullable_element = when(lit(true), cast(element, element_type)).end()?;
    Ok(cast(
        builtin::array_repeat(nullable_element, count),
        output_type,
    ))
}

fn array_compact(array: BoundExpr) -> BoundExpr {
    call_udf(ScalarUDF::from(ArrayCompact::new()), vec![array])
}

fn arrays_zip(input: ScalarFunctionInput) -> PlanFunctionResult<BoundExpr> {
    let field_names: Vec<String> = input
        .arguments
        .iter()
        .zip(input.function_context.argument_display_names)
        .enumerate()
        .map(|(i, (expr, name))| {
            if let Some(alias) = expr.alias_name() {
                alias
            } else if expr.as_literal().is_none()
                && !name.is_empty()
                && !name.contains('(')
                && !name.starts_with("__")
            {
                name.clone()
            } else {
                format!("{i}")
            }
        })
        .collect();
    Ok(call_udf(
        ScalarUDF::from(ArraysZip::new(field_names)),
        input.arguments,
    ))
}

fn slice(input: ScalarFunctionInput) -> PlanFunctionResult<BoundExpr> {
    let (array, start, length) = input.arguments.three()?;
    slice_expr(array, start, length)
}

fn literal_i64(expr: &BoundExpr) -> Option<i64> {
    match expr.as_literal()? {
        ScalarValue::Int8(Some(v)) => Some(i64::from(*v)),
        ScalarValue::Int16(Some(v)) => Some(i64::from(*v)),
        ScalarValue::Int32(Some(v)) => Some(i64::from(*v)),
        ScalarValue::Int64(Some(v)) => Some(*v),
        ScalarValue::UInt8(Some(v)) => Some(i64::from(*v)),
        ScalarValue::UInt16(Some(v)) => Some(i64::from(*v)),
        ScalarValue::UInt32(Some(v)) => Some(i64::from(*v)),
        ScalarValue::UInt64(Some(v)) => i64::try_from(*v).ok(),
        _ => None,
    }
}

fn slice_expr(
    array: BoundExpr,
    start: BoundExpr,
    length: BoundExpr,
) -> PlanFunctionResult<BoundExpr> {
    let output_type = array.data_type()?;
    let array = cast_list_value_nullability(array, true)?;
    let start_lit = literal_i64(&start);
    let length_lit = literal_i64(&length);
    let start = match start_lit {
        Some(s) => lit(s),
        None => cast(start, DataType::Int64),
    };
    let length = match length_lit {
        Some(l) => lit(l),
        None => cast(length, DataType::Int64),
    };
    let end = if let (Some(s), Some(l)) = (start_lit, length_lit)
        && let Some(sum) = s.checked_add(l)
        && let Some(end_val) = sum.checked_sub(1)
    {
        lit(end_val)
    } else {
        start.clone() + length - lit(1_i64)
    };
    Ok(cast(
        builtin::array_slice(array, start, end, None),
        output_type,
    ))
}

fn sort_array(input: ScalarFunctionInput) -> PlanFunctionResult<BoundExpr> {
    let (array, asc) = match input.arguments.len() {
        1 => (
            input.arguments.one()?,
            lit(ScalarValue::Boolean(Some(true))),
        ),
        2 => input.arguments.two()?,
        n => {
            return Err(PlanFunctionError::invalid(format!(
                "sort_array requires 1 or 2 arguments, got {n}"
            )));
        }
    };
    let (sort, nulls) = match asc.as_literal() {
        Some(ScalarValue::Boolean(Some(true))) => (
            lit(ScalarValue::Utf8(Some("ASC".to_string()))),
            lit(ScalarValue::Utf8(Some("NULLS FIRST".to_string()))),
        ),
        Some(ScalarValue::Boolean(Some(false))) => (
            lit(ScalarValue::Utf8(Some("DESC".to_string()))),
            lit(ScalarValue::Utf8(Some("NULLS LAST".to_string()))),
        ),
        _ => {
            return Err(PlanFunctionError::invalid(format!(
                "Invalid asc value for sort_array: {asc:?}"
            )));
        }
    };
    Ok(builtin::array_sort(array, Some(sort), Some(nulls)))
}

fn array_append(input: ScalarFunctionInput) -> PlanFunctionResult<BoundExpr> {
    let (array, element) = input.arguments.two()?;
    let (array, element) = coerce_timestamp_ntz_array_element(
        array,
        element,
        &input.function_context.plan_config.session_timezone,
    )?;
    let array_input = cast_list_value_nullability(array.clone(), true)?;
    let appended = builtin::array_append(array_input, element);
    let output_type = with_list_value_nullability(&appended.data_type()?, true);
    let appended = cast(appended, output_type);
    when(array.is_not_null(), appended).end()
}

fn array_prepend(input: ScalarFunctionInput) -> PlanFunctionResult<BoundExpr> {
    let (array, element) = input.arguments.two()?;
    let (array, element) = coerce_timestamp_ntz_array_element(
        array,
        element,
        &input.function_context.plan_config.session_timezone,
    )?;
    let array = cast_list_value_nullability(array, true)?;
    when(
        array.clone().is_not_null(),
        builtin::array_prepend(element, array),
    )
    .end()
}

fn array_element(array: BoundExpr, element: BoundExpr) -> BoundExpr {
    builtin::array_element(array, element + lit(1_i64))
}

fn array_contains(array: BoundExpr, element: BoundExpr) -> PlanFunctionResult<BoundExpr> {
    Ok(call_udf(
        ScalarUDF::from(CoalesceFunc::new()),
        vec![
            builtin::array_has(array.clone(), element),
            when(array.is_not_null(), lit(false)).end()?,
        ],
    ))
}

fn array_contains_all(array: BoundExpr, element: BoundExpr) -> BoundExpr {
    builtin::nvl(builtin::array_has_all(array, element), lit(false))
}

fn array_insert(input: ScalarFunctionInput) -> PlanFunctionResult<BoundExpr> {
    let (array, position, value) = input.arguments.three()?;
    let (array, value) = coerce_timestamp_ntz_array_element(
        array,
        value,
        &input.function_context.plan_config.session_timezone,
    )?;
    let array_input = cast_list_value_nullability(array.clone(), true)?;
    let output_type = array_update_output_type(&array_input, &value)?;
    let array_input = cast(array_input, output_type.clone());
    let array_len = cast(builtin::array_length(array.clone()), DataType::Int64);

    let pos_from_zero = when(position.clone().gt(lit(0)), position.clone() - lit(1))
        .when(
            position.clone().lt(lit(0)),
            array_len.clone() + position + lit(1),
        )
        .end()?;

    let zero_index_error = cast(
        call_udf(
            ScalarUDF::from(RaiseError::new()),
            vec![lit(
                "array_insert: the index 0 is invalid. An index shall be either < 0 or > 0 (the first element has index 1)",
            )],
        ),
        output_type.clone(),
    );

    when(array.clone().is_null(), cast(array, output_type.clone()))
        .when(pos_from_zero.clone().is_null(), zero_index_error)
        .when(
            pos_from_zero.clone().lt(lit(0)),
            builtin::array_concat(vec![
                array_repeat_with_nullable_element(value.clone(), lit(1), output_type.clone())?,
                array_repeat_with_nullable_element(
                    lit(ScalarValue::Null),
                    -pos_from_zero.clone(),
                    output_type.clone(),
                )?,
                array_input.clone(),
            ]),
        )
        .when(
            pos_from_zero.clone().eq(lit(0)),
            builtin::array_prepend(value.clone(), array_input.clone()),
        )
        .when(
            pos_from_zero
                .clone()
                .between(lit(1), array_len.clone() - lit(1)),
            builtin::array_concat(vec![
                builtin::array_slice(array_input.clone(), lit(1), pos_from_zero.clone(), None),
                array_repeat_with_nullable_element(value.clone(), lit(1), output_type.clone())?,
                builtin::array_slice(
                    array_input.clone(),
                    pos_from_zero.clone() + lit(1),
                    array_len.clone(),
                    None,
                ),
            ]),
        )
        .when(
            pos_from_zero.clone().eq(array_len.clone()),
            builtin::array_append(array_input.clone(), value.clone()),
        )
        .when(
            pos_from_zero.clone().gt(array_len.clone()),
            builtin::array_concat(vec![
                array_input,
                array_repeat_with_nullable_element(
                    lit(ScalarValue::Null),
                    pos_from_zero - array_len,
                    output_type.clone(),
                )?,
                array_repeat_with_nullable_element(value, lit(1), output_type)?,
            ]),
        )
        .end()
}

fn arrays_overlap(input: ScalarFunctionInput) -> PlanFunctionResult<BoundExpr> {
    let ScalarFunctionInput {
        arguments,
        function_context,
    } = input;

    let (left, right) = arguments.two()?;
    let (left, right) =
        coerce_timestamp_ntz_arrays(left, right, &function_context.plan_config.session_timezone)?;

    let nullable_array_type = with_list_value_nullability(&left.data_type()?, true);
    let left = cast(left, nullable_array_type.clone());
    let right = cast(right, nullable_array_type.clone());
    let same_type_null_only_array = cast(
        builtin::make_array(vec![lit(ScalarValue::Null)]),
        nullable_array_type,
    );

    let left_has_null = builtin::array_has_any(left.clone(), same_type_null_only_array.clone());
    let right_has_null = builtin::array_has_any(right.clone(), same_type_null_only_array);

    when(
        or(is_null(left.clone()), is_null(right.clone())),
        lit(ScalarValue::Null),
    )
    .when(
        or(left_has_null, right_has_null),
        or(
            builtin::array_has_any(array_compact(left.clone()), array_compact(right.clone())),
            lit(ScalarValue::Null),
        ),
    )
    .when(lit(true), builtin::array_has_any(left, right))
    .end()
}

fn flatten(input: ScalarFunctionInput) -> PlanFunctionResult<BoundExpr> {
    let ScalarFunctionInput { arguments, .. } = input;

    let array = arguments.one()?;
    let array_type = array.data_type()?;

    let nullable_array_type = make_nullable_array_type(&array_type);
    let nullable_array = cast(array, nullable_array_type.clone());

    let same_type_null_only_array = cast(
        builtin::make_array(vec![lit(ScalarValue::Null)]),
        nullable_array_type,
    );

    let array_has_null = builtin::array_has_any(nullable_array.clone(), same_type_null_only_array);

    when(not(array_has_null), builtin::flatten(nullable_array)).end()
}

fn sequence_timestamp_ltz_cast(argument: BoundExpr, timezone: &Arc<str>) -> BoundExpr {
    let timestamp_ntz = private_cast(argument, DataType::Timestamp(TimeUnit::Microsecond, None));
    let timestamp_ltz = DataType::Timestamp(TimeUnit::Microsecond, Some(Arc::clone(timezone)));
    if is_spark_compatible_arrow_fixed_offset(timezone.as_ref()) {
        return private_cast(timestamp_ntz, timestamp_ltz);
    }
    let instant = call_udf(
        ScalarUDF::from(ConvertTz::new(false)),
        vec![lit(timezone.to_string()), lit("UTC"), timestamp_ntz],
    );
    private_cast(private_cast(instant, DataType::Int64), timestamp_ltz)
}

fn sequence_trim_string(argument: BoundExpr) -> BoundExpr {
    call_udf(
        ScalarUDF::from(BTrimFunc::new()),
        vec![argument, lit(SPARK_WHITESPACE_OR_ISO_CONTROL_CHARACTERS)],
    )
}

fn sequence_cast(
    argument: BoundExpr,
    source_type: &DataType,
    target_type: &DataType,
    ansi_mode: bool,
) -> PlanFunctionResult<BoundExpr> {
    if source_type == target_type {
        return Ok(argument);
    }

    Ok(match (source_type, target_type) {
        (
            DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View,
            DataType::Int8
            | DataType::Int16
            | DataType::Int32
            | DataType::Int64
            | DataType::UInt8
            | DataType::UInt16
            | DataType::UInt32
            | DataType::UInt64,
        ) => cast(sequence_trim_string(argument), DataType::Int64),
        (DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View, DataType::Date32) => call_udf(
            ScalarUDF::from(Date::new(false)),
            vec![sequence_trim_string(argument)],
        ),
        (
            DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View,
            DataType::Timestamp(TimeUnit::Microsecond, timezone),
        ) => call_udf(
            ScalarUDF::from(Timestamp::try_new(timezone.clone(), ansi_mode, false)?),
            vec![argument],
        ),
        (
            DataType::Date32 | DataType::Date64 | DataType::Timestamp(_, None),
            DataType::Timestamp(TimeUnit::Microsecond, Some(timezone)),
        ) => sequence_timestamp_ltz_cast(argument, timezone),
        _ => cast(argument, target_type.clone()),
    })
}

fn sequence(input: ScalarFunctionInput) -> PlanFunctionResult<BoundExpr> {
    let ScalarFunctionInput {
        arguments,
        function_context,
    } = input;

    if !matches!(arguments.len(), 2 | 3) {
        return Err(PlanFunctionError::invalid(format!(
            "sequence requires 2 or 3 arguments, got {}",
            arguments.len()
        )));
    }

    let config = function_context.plan_config;
    let udf = Sequence::new(Arc::clone(&config.session_timezone), config.ansi_mode);

    let argument_types = arguments
        .iter()
        .map(|argument| argument.data_type())
        .collect::<PlanFunctionResult<Vec<_>>>()?;
    let target_types = udf.coerce_types(&argument_types)?;

    let arguments = arguments
        .into_iter()
        .zip(argument_types)
        .zip(target_types)
        .map(|((argument, source_type), target_type)| {
            sequence_cast(argument, &source_type, &target_type, config.ansi_mode)
        })
        .collect::<PlanFunctionResult<Vec<_>>>()?;

    if arguments.iter().any(BoundExpr::contains_python_udf) {
        return Ok(call_udf(ScalarUDF::from(udf), arguments));
    }

    let arguments = arguments
        .into_iter()
        .map(|argument| lambda_with_fresh_parameter(argument, "_sequence"))
        .collect::<Vec<_>>();

    Ok(call_higher_order(
        HigherOrderUDF::new_from_impl(SequenceLazy::new(udf)),
        arguments,
    ))
}

fn array_update_output_type(
    array: &BoundExpr,
    element: &BoundExpr,
) -> PlanFunctionResult<DataType> {
    let updated = builtin::array_append(array.clone(), element.clone());
    Ok(with_list_value_nullability(&updated.data_type()?, true))
}

fn cast_list_value_nullability(expr: BoundExpr, nullable: bool) -> PlanFunctionResult<BoundExpr> {
    let data_type = expr.data_type()?;
    let target_type = with_list_value_nullability(&data_type, nullable);
    if target_type == data_type {
        Ok(expr)
    } else {
        Ok(cast(expr, target_type))
    }
}

fn with_list_value_nullability(data_type: &DataType, nullable: bool) -> DataType {
    match data_type {
        DataType::List(field) => {
            DataType::List(Arc::new(field.as_ref().clone().with_nullable(nullable)))
        }
        DataType::LargeList(field) => {
            DataType::LargeList(Arc::new(field.as_ref().clone().with_nullable(nullable)))
        }
        DataType::FixedSizeList(field, size) => DataType::FixedSizeList(
            Arc::new(field.as_ref().clone().with_nullable(nullable)),
            *size,
        ),
        _ => data_type.clone(),
    }
}

fn make_nullable_array_type(data_type: &DataType) -> DataType {
    match data_type {
        DataType::List(field) => {
            let inner_type = make_nullable_array_type(field.data_type());
            DataType::List(Arc::new(arrow::datatypes::Field::new(
                field.name(),
                inner_type,
                true,
            )))
        }
        DataType::LargeList(field) => {
            let inner_type = make_nullable_array_type(field.data_type());
            DataType::LargeList(Arc::new(arrow::datatypes::Field::new(
                field.name(),
                inner_type,
                true,
            )))
        }
        DataType::FixedSizeList(field, size) => {
            let inner_type = make_nullable_array_type(field.data_type());
            DataType::FixedSizeList(
                Arc::new(arrow::datatypes::Field::new(field.name(), inner_type, true)),
                *size,
            )
        }
        other => other.clone(),
    }
}

fn with_array_element_timestamp_ntz_coercion<F>(
    f: F,
) -> impl Fn(ScalarFunctionInput) -> PlanFunctionResult<BoundExpr> + Send + Sync + 'static
where
    F: Fn(BoundExpr, BoundExpr) -> PlanFunctionResult<BoundExpr> + Send + Sync + 'static,
{
    move |input| {
        let (array, element) = input.arguments.two()?;
        let (array, element) = coerce_timestamp_ntz_array_element(
            array,
            element,
            &input.function_context.plan_config.session_timezone,
        )?;
        f(array, element)
    }
}

fn with_arrays_timestamp_ntz_coercion<F>(
    f: F,
) -> impl Fn(ScalarFunctionInput) -> PlanFunctionResult<BoundExpr> + Send + Sync + 'static
where
    F: Fn(BoundExpr, BoundExpr) -> PlanFunctionResult<BoundExpr> + Send + Sync + 'static,
{
    move |input| {
        let (left, right) = input.arguments.two()?;
        let (left, right) = coerce_timestamp_ntz_arrays(
            left,
            right,
            &input.function_context.plan_config.session_timezone,
        )?;
        f(left, right)
    }
}

pub(super) fn list_built_in_array_functions() -> Vec<(&'static str, ScalarFunction)> {
    use crate::builtin::common::ScalarFunctionBuilder as F;

    vec![
        (
            "array",
            F::custom(with_timestamp_ntz_coercion(|arguments| {
                call_udf(ScalarUDF::from(ArrayFromValues::new()), arguments)
            })),
        ),
        ("array_append", F::custom(array_append)),
        ("array_compact", F::unary(array_compact)),
        (
            "array_contains",
            F::custom(with_array_element_timestamp_ntz_coercion(array_contains)),
        ),
        ("array_contains_all", F::binary(array_contains_all)),
        ("array_distinct", F::unary(builtin::array_distinct)),
        (
            "array_except",
            F::custom(with_arrays_timestamp_ntz_coercion(|left, right| {
                Ok(builtin::array_except(left, right))
            })),
        ),
        ("array_insert", F::custom(array_insert)),
        (
            "array_intersect",
            F::custom(with_arrays_timestamp_ntz_coercion(|left, right| {
                Ok(call_udf(
                    ScalarUDF::from(ArrayIntersect::new()),
                    vec![left, right],
                ))
            })),
        ),
        ("array_join", F::udf(ArrayToString::new())),
        ("array_max", F::udf(ArrayMax::new())),
        ("array_min", F::udf(ArrayMin::new())),
        (
            "array_position",
            F::custom(with_array_element_timestamp_ntz_coercion(
                |array, element| {
                    Ok(call_udf(
                        ScalarUDF::from(ArrayPosition::new()),
                        vec![array, element],
                    ))
                },
            )),
        ),
        ("array_prepend", F::custom(array_prepend)),
        (
            "array_remove",
            F::custom(with_array_element_timestamp_ntz_coercion(
                |array, element| Ok(builtin::array_remove_all(array, element)),
            )),
        ),
        ("array_repeat", F::custom(array_repeat)),
        (
            "array_size",
            F::unary(|array| cast(builtin::array_length(array), DataType::Int32)),
        ),
        (
            "array_union",
            F::custom(with_arrays_timestamp_ntz_coercion(|left, right| {
                Ok(builtin::array_union(left, right))
            })),
        ),
        ("arrays_overlap", F::custom(arrays_overlap)),
        ("arrays_zip", F::custom(arrays_zip)),
        ("flatten", F::custom(flatten)),
        ("get", F::binary(array_element)),
        ("sequence", F::custom(sequence)),
        ("shuffle", F::udf(Shuffle::new())),
        ("slice", F::custom(slice)),
        ("sort_array", F::custom(sort_array)),
    ]
}
