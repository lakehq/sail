// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use datafusion::arrow::compute::can_cast_types;
use datafusion::arrow::datatypes::{DataType, Field, FieldRef, TimeUnit};
use datafusion::functions::expr_fn::nvl;
use datafusion::functions_nested::expr_fn;
use datafusion_common::ScalarValue;
use datafusion_expr::{
    ExprSchemable, HigherOrderUDF, ScalarUDF, ScalarUDFImpl, cast, expr, is_null, lit, not, or,
    when,
};
use datafusion_functions_nested::make_array::make_array;
use datafusion_functions_nested::string::ArrayToString;
use sail_common::utils::string::SPARK_WHITESPACE_OR_ISO_CONTROL_CHARACTERS;
use sail_common_datafusion::data_type::{
    has_aligned_field_names, list_element_field, struct_names_same_unique_set,
    unwrap_dictionary_and_ree,
};
use sail_common_datafusion::metadata::{
    cast_expr_to_field, coerced_type_field, data_type_contains_time, field_has_type_metadata,
    field_with_type_metadata, widen_mixed_time_arguments,
};
use sail_common_datafusion::type_coercion::binary_type_coercion::{
    comparison_coercion, time_coercion,
};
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
use sail_function::scalar::datetime::date::Date;
use sail_function::scalar::datetime::timestamp::Timestamp;
use sail_function::scalar::datetime::timestamp_cast::cast_timestamp_ntz_to_ltz;
use sail_function::scalar::misc::raise_error::RaiseError;
use sail_function::scalar::string::btrim::BTrimFunc;
use sail_python_udf::udf::expr_contains_python_udf;

use super::lambda::lambda_with_fresh_parameter;
use crate::error::{PlanError, PlanResult};
use crate::function::common::{ScalarFunction, ScalarFunctionInput};
use crate::function::datetime_utils::{
    coerce_timestamp_ntz_array_element, coerce_timestamp_ntz_arrays, coerce_timestamp_ntz_values,
};

fn array_repeat(input: ScalarFunctionInput) -> PlanResult<expr::Expr> {
    let schema = input.function_context.schema;
    let (element, count) = input.arguments.two()?;
    let count = cast(count, DataType::Int64);
    let (_, element_field) = element.to_field(schema.as_ref())?;
    let base_output_type = make_nullable_array_type(
        &expr_fn::array_repeat(element.clone(), count.clone()).get_type(schema.as_ref())?,
    );
    let output_type = match base_output_type {
        DataType::List(field) => DataType::List(Arc::new(
            field_with_type_metadata(field.name(), element_field.as_ref(), true)
                .with_data_type(field.data_type().clone()),
        )),
        DataType::LargeList(field) => DataType::LargeList(Arc::new(
            field_with_type_metadata(field.name(), element_field.as_ref(), true)
                .with_data_type(field.data_type().clone()),
        )),
        other => other,
    };
    array_repeat_with_nullable_element(element, count, output_type, schema)
}

fn array_repeat_with_nullable_element(
    element: expr::Expr,
    count: expr::Expr,
    output_type: DataType,
    schema: &datafusion_common::DFSchemaRef,
) -> PlanResult<expr::Expr> {
    let element_type = make_nullable_array_type(&element.get_type(schema.as_ref())?);
    // A CASE without ELSE keeps the value but makes DataFusion plan it as nullable.
    let nullable_element = when(lit(true), cast(element, element_type)).end()?;
    Ok(cast(
        expr_fn::array_repeat(nullable_element, count),
        output_type,
    ))
}

fn array_compact(array: expr::Expr) -> expr::Expr {
    ScalarUDF::from(ArrayCompact::new()).call(vec![array])
}

fn arrays_zip(input: ScalarFunctionInput) -> PlanResult<expr::Expr> {
    let field_names: Vec<String> = input
        .arguments
        .iter()
        .zip(input.function_context.argument_display_names)
        .enumerate()
        .map(|(i, (expr, name))| match expr {
            expr::Expr::Column(_) | expr::Expr::Alias(_) => name.clone(),
            _ => format!("{i}"),
        })
        .collect();
    Ok(expr::Expr::ScalarFunction(expr::ScalarFunction {
        func: Arc::new(ScalarUDF::from(ArraysZip::new(field_names))),
        args: input.arguments,
    }))
}

fn slice(input: ScalarFunctionInput) -> PlanResult<expr::Expr> {
    let schema = input.function_context.schema;
    let (array, start, length) = input.arguments.three()?;
    slice_expr(array, start, length, schema)
}

fn slice_expr(
    array: expr::Expr,
    start: expr::Expr,
    length: expr::Expr,
    schema: &datafusion_common::DFSchemaRef,
) -> PlanResult<expr::Expr> {
    let output_type = array.get_type(schema.as_ref())?;
    let array = cast_list_value_nullability(array, schema, true)?;
    let start = cast(start, DataType::Int64);
    let length = cast(length, DataType::Int64);
    let end = start.clone() + length - lit(1_i64);
    Ok(cast(
        expr_fn::array_slice(array, start, end, None),
        output_type,
    ))
}

fn sort_array(input: ScalarFunctionInput) -> PlanResult<expr::Expr> {
    let (array, asc) = match input.arguments.len() {
        1 => (
            input.arguments.one()?,
            lit(ScalarValue::Boolean(Some(true))),
        ),
        2 => input.arguments.two()?,
        n => {
            return Err(PlanError::invalid(format!(
                "sort_array requires 1 or 2 arguments, got {n}"
            )));
        }
    };
    let (sort, nulls) = match asc {
        expr::Expr::Literal(ScalarValue::Boolean(Some(true)), _metadata) => (
            lit(ScalarValue::Utf8(Some("ASC".to_string()))),
            lit(ScalarValue::Utf8(Some("NULLS FIRST".to_string()))),
        ),
        expr::Expr::Literal(ScalarValue::Boolean(Some(false)), _metadata) => (
            lit(ScalarValue::Utf8(Some("DESC".to_string()))),
            lit(ScalarValue::Utf8(Some("NULLS LAST".to_string()))),
        ),
        _ => {
            return Err(PlanError::invalid(format!(
                "Invalid asc value for sort_array: {asc}"
            )));
        }
    };
    Ok(expr_fn::array_sort(array, sort, nulls))
}

fn array_append(input: ScalarFunctionInput) -> PlanResult<expr::Expr> {
    let schema = input.function_context.schema;
    let (array, element) = input.arguments.two()?;
    let (array, element) = coerce_timestamp_ntz_array_element(
        array,
        element,
        schema,
        &input.function_context.plan_config.session_timezone,
    )?;
    let (array, element) = widen_time_array_element(array, element, schema, "array_append")?;
    let array_input = cast_list_value_nullability(array.clone(), schema, true)?;
    let output_type = array_update_output_type(&array_input, &element, schema)?;
    let appended = cast(expr_fn::array_append(array_input, element), output_type);
    Ok(when(array.is_not_null(), appended).end()?)
}

fn array_prepend(input: ScalarFunctionInput) -> PlanResult<expr::Expr> {
    let schema = input.function_context.schema;
    let (array, element) = input.arguments.two()?;
    let (array, element) = coerce_timestamp_ntz_array_element(
        array,
        element,
        schema,
        &input.function_context.plan_config.session_timezone,
    )?;
    let (array, element) = widen_time_array_element(array, element, schema, "array_prepend")?;
    let array_input = cast_list_value_nullability(array.clone(), schema, true)?;
    let output_type = array_update_output_type(&array_input, &element, schema)?;
    let prepended = cast(expr_fn::array_prepend(element, array_input), output_type);
    Ok(when(array.is_not_null(), prepended).end()?)
}

fn array_element(array: expr::Expr, element: expr::Expr) -> expr::Expr {
    sail_function::scalar::collection::element::array_element(array, element + lit(1_i64))
}

fn array_contains(array: expr::Expr, element: expr::Expr) -> PlanResult<expr::Expr> {
    Ok(ScalarUDF::from(CoalesceFunc::new()).call(vec![
        expr_fn::array_has(array.clone(), element),
        when(array.is_not_null(), lit(false)).end()?,
    ]))
}

fn array_contains_all(array: expr::Expr, element: expr::Expr) -> expr::Expr {
    nvl(expr_fn::array_has_all(array, element), lit(false))
}

fn array_insert(input: ScalarFunctionInput) -> PlanResult<expr::Expr> {
    let schema = input.function_context.schema;
    let (array, position, value) = input.arguments.three()?;
    let (array, value) = coerce_timestamp_ntz_array_element(
        array,
        value,
        schema,
        &input.function_context.plan_config.session_timezone,
    )?;
    let (array, value) = widen_time_array_element(array, value, schema, "array_insert")?;
    let array_input = cast_list_value_nullability(array.clone(), schema, true)?;
    let output_type = array_update_output_type(&array_input, &value, schema)?;
    let array_input = cast(array_input, output_type.clone());
    let array_len = cast(expr_fn::array_length(array.clone()), DataType::Int64);

    let pos_from_zero = when(position.clone().gt(lit(0)), position.clone() - lit(1))
        .when(
            position.clone().lt(lit(0)),
            array_len.clone() + position + lit(1),
        )
        .end()?;

    let zero_index_error = cast(ScalarUDF::from(RaiseError::new()).call(vec![lit(
        "array_insert: the index 0 is invalid. An index shall be either < 0 or > 0 (the first element has index 1)"
    )]), output_type.clone());

    let cast_out = |branch: expr::Expr| cast(branch, output_type.clone());
    Ok(when(
        array.clone().is_null(),
        cast(array.clone(), output_type.clone()),
    )
    .when(pos_from_zero.clone().is_null(), zero_index_error)
    .when(
        pos_from_zero.clone().lt(lit(0)),
        cast_out(expr_fn::array_concat(vec![
            array_repeat_with_nullable_element(value.clone(), lit(1), output_type.clone(), schema)?,
            array_repeat_with_nullable_element(
                lit(ScalarValue::Null),
                -pos_from_zero.clone(),
                output_type.clone(),
                schema,
            )?,
            array_input.clone(),
        ])),
    )
    .when(
        pos_from_zero.clone().eq(lit(0)),
        cast_out(expr_fn::array_prepend(value.clone(), array_input.clone())),
    )
    .when(
        pos_from_zero
            .clone()
            .between(lit(1), array_len.clone() - lit(1)),
        cast_out(expr_fn::array_concat(vec![
            expr_fn::array_slice(array_input.clone(), lit(1), pos_from_zero.clone(), None),
            array_repeat_with_nullable_element(value.clone(), lit(1), output_type.clone(), schema)?,
            expr_fn::array_slice(
                array_input.clone(),
                pos_from_zero.clone() + lit(1),
                array_len.clone(),
                None,
            ),
        ])),
    )
    .when(
        pos_from_zero.clone().eq(array_len.clone()),
        cast_out(expr_fn::array_append(array_input.clone(), value.clone())),
    )
    .when(
        pos_from_zero.clone().gt(array_len.clone()),
        cast_out(expr_fn::array_concat(vec![
            array_input,
            array_repeat_with_nullable_element(
                lit(ScalarValue::Null),
                pos_from_zero - array_len,
                output_type.clone(),
                schema,
            )?,
            array_repeat_with_nullable_element(value, lit(1), output_type.clone(), schema)?,
        ])),
    )
    .end()?)
}

fn arrays_overlap(input: ScalarFunctionInput) -> PlanResult<expr::Expr> {
    let ScalarFunctionInput {
        arguments,
        function_context,
    } = input;

    let (left, right) = arguments.two()?;
    let (left, right) = coerce_timestamp_ntz_arrays(
        left,
        right,
        function_context.schema,
        &function_context.plan_config.session_timezone,
    )?;

    let nullable_array_type =
        with_list_value_nullability(&left.get_type(function_context.schema.as_ref())?, true);
    let left = cast(left, nullable_array_type.clone());
    let right = cast(right, nullable_array_type.clone());
    let same_type_null_only_array = cast(
        make_array(vec![lit(ScalarValue::Null)]),
        nullable_array_type,
    );

    let left_has_null = expr_fn::array_has_any(left.clone(), same_type_null_only_array.clone());
    let right_has_null = expr_fn::array_has_any(right.clone(), same_type_null_only_array);

    Ok(when(
        or(is_null(left.clone()), is_null(right.clone())),
        lit(ScalarValue::Null),
    )
    .when(
        or(left_has_null, right_has_null),
        or(
            expr_fn::array_has_any(array_compact(left.clone()), array_compact(right.clone())),
            lit(ScalarValue::Null),
        ),
    )
    .when(lit(true), expr_fn::array_has_any(left, right))
    .end()?)
}

fn flatten(input: ScalarFunctionInput) -> PlanResult<expr::Expr> {
    let ScalarFunctionInput {
        arguments,
        function_context,
    } = input;

    let array = arguments.one()?;
    let array_type = array.get_type(function_context.schema)?;

    // Convert array type to nullable version to avoid Arrow errors with non-nullable empty arrays
    let nullable_array_type = make_nullable_array_type(&array_type);
    let nullable_array = cast(array.clone(), nullable_array_type.clone());

    // Cast the null-only array to the nullable type to match
    let same_type_null_only_array = cast(
        make_array(vec![lit(ScalarValue::Null)]),
        nullable_array_type,
    );

    let array_has_null = expr_fn::array_has_any(nullable_array.clone(), same_type_null_only_array);

    Ok(expr::Expr::Case(expr::Case {
        expr: None,
        when_then_expr: vec![(
            Box::new(not(array_has_null)),
            Box::new(expr_fn::flatten(nullable_array)),
        )],
        else_expr: None,
    }))
}

fn sequence_timestamp_ltz_cast(
    argument: expr::Expr,
    source_type: &DataType,
    timezone: &Arc<str>,
) -> expr::Expr {
    match source_type {
        DataType::Date32 | DataType::Date64 | DataType::Timestamp(TimeUnit::Microsecond, None) => {
            cast_timestamp_ntz_to_ltz(argument, timezone, false)
        }
        _ => cast_timestamp_ntz_to_ltz(
            cast(argument, DataType::Timestamp(TimeUnit::Microsecond, None)),
            timezone,
            false,
        ),
    }
}

fn sequence_trim_string(argument: expr::Expr) -> expr::Expr {
    ScalarUDF::from(BTrimFunc::new()).call(vec![
        argument,
        lit(SPARK_WHITESPACE_OR_ISO_CONTROL_CHARACTERS),
    ])
}

fn sequence_cast(
    argument: expr::Expr,
    source_type: &DataType,
    target_type: &DataType,
    session_timezone: &Arc<str>,
    ansi_mode: bool,
) -> PlanResult<expr::Expr> {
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
        (DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View, DataType::Date32) => {
            ScalarUDF::from(Date::new(false)).call(vec![sequence_trim_string(argument)])
        }
        (
            DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View,
            DataType::Timestamp(TimeUnit::Microsecond, timezone),
        ) => {
            let parse_tz = timezone.as_ref().map(|_| Arc::clone(session_timezone));
            ScalarUDF::from(Timestamp::try_new(parse_tz, ansi_mode, false)?).call(vec![argument])
        }
        (
            DataType::Date32 | DataType::Date64 | DataType::Timestamp(_, None),
            DataType::Timestamp(TimeUnit::Microsecond, Some(_)),
        ) => sequence_timestamp_ltz_cast(argument, source_type, session_timezone),
        _ => cast(argument, target_type.clone()),
    })
}

fn sequence(input: ScalarFunctionInput) -> PlanResult<expr::Expr> {
    let ScalarFunctionInput {
        arguments,
        function_context,
    } = input;

    if !matches!(arguments.len(), 2 | 3) {
        return Err(PlanError::invalid(format!(
            "sequence requires 2 or 3 arguments, got {}",
            arguments.len()
        )));
    }

    let config = function_context.plan_config;
    let udf = Sequence::new(Arc::clone(&config.session_timezone), config.ansi_mode);

    let argument_types = arguments
        .iter()
        .map(|argument| argument.get_type(function_context.schema.as_ref()))
        .collect::<Result<Vec<_>, _>>()?;
    let target_types = udf.coerce_types(&argument_types)?;

    let arguments = arguments
        .into_iter()
        .zip(argument_types)
        .zip(target_types)
        .map(|((argument, source_type), target_type)| {
            sequence_cast(
                argument,
                &source_type,
                &target_type,
                &config.session_timezone,
                config.ansi_mode,
            )
        })
        .collect::<PlanResult<Vec<_>>>()?;

    let has_pyspark_udf = arguments.iter().try_fold(false, |found, argument| {
        if found {
            Ok(true)
        } else {
            expr_contains_python_udf(argument)
        }
    })?;
    if has_pyspark_udf {
        // TODO: Extract only the Python UDF subtrees, as Spark does, while preserving
        //  expression-local lazy evaluation around the extracted values.
        return Ok(ScalarUDF::from(udf).call(arguments));
    }

    // TODO: Fold all-foldable arguments in Spark's left-to-right order.
    //  Optimizing independent lambda bodies can change which NULL or error wins.
    let arguments = arguments
        .into_iter()
        .map(|argument| lambda_with_fresh_parameter(argument, "_sequence"))
        .collect::<PlanResult<Vec<_>>>()?;

    Ok(expr::Expr::HigherOrderFunction(
        expr::HigherOrderFunction::new(
            Arc::new(HigherOrderUDF::new_from_impl(SequenceLazy::new(udf))),
            arguments,
        ),
    ))
}

/// Widens two data types strictly across `TIME(0..9)` precisions (and matching container
/// structures / `Null`), never coercing `STRING` or incompatible types into `TIME`.
pub(super) fn widen_time_types_strict(left: &DataType, right: &DataType) -> Option<DataType> {
    let l = unwrap_dictionary_and_ree(left);
    let r = unwrap_dictionary_and_ree(right);
    if l == r {
        return Some(l.clone());
    }
    if l.is_null() {
        return Some(r.clone());
    }
    if r.is_null() {
        return Some(l.clone());
    }
    match (l, r) {
        (DataType::Time32(_) | DataType::Time64(_), DataType::Time32(_) | DataType::Time64(_)) => {
            time_coercion(l, r)
        }
        (l_list, r_list)
            if let (Some(lf), Some(rf)) =
                (list_element_field(l_list), list_element_field(r_list)) =>
        {
            if let (DataType::FixedSizeList(_, ls), DataType::FixedSizeList(_, rs)) =
                (l_list, r_list)
                && ls != rs
            {
                return None;
            }
            let elem = widen_time_types_strict(lf.data_type(), rf.data_type())?;
            let field = Arc::new(Field::new(
                lf.name(),
                elem,
                lf.is_nullable() || rf.is_nullable(),
            ));
            Some(match (l_list, r_list) {
                (DataType::LargeList(_), _) | (_, DataType::LargeList(_)) => {
                    DataType::LargeList(field)
                }
                (DataType::LargeListView(_), _) | (_, DataType::LargeListView(_)) => {
                    DataType::LargeListView(field)
                }
                (DataType::ListView(_), DataType::ListView(_)) => DataType::ListView(field),
                (DataType::FixedSizeList(_, sz), DataType::FixedSizeList(_, _)) => {
                    DataType::FixedSizeList(field, *sz)
                }
                _ => DataType::List(field),
            })
        }
        (DataType::Struct(lf), DataType::Struct(rf))
            if lf.len() == rf.len()
                && (has_aligned_field_names(lf, rf) || struct_names_same_unique_set(lf, rf)) =>
        {
            let aligned = has_aligned_field_names(lf, rf);
            let fields = lf
                .iter()
                .enumerate()
                .map(|(i, l_child)| {
                    let r_child = if aligned {
                        rf.get(i)?
                    } else {
                        rf.iter().find(|r| r.name() == l_child.name())?
                    };
                    let dt = widen_time_types_strict(l_child.data_type(), r_child.data_type())?;
                    Some(Arc::new(Field::new(
                        l_child.name(),
                        dt,
                        l_child.is_nullable() || r_child.is_nullable(),
                    )))
                })
                .collect::<Option<Vec<_>>>()?;
            Some(DataType::Struct(fields.into()))
        }
        (DataType::Map(le, l_sorted), DataType::Map(re, r_sorted)) => {
            let (DataType::Struct(lkv), DataType::Struct(rkv)) = (le.data_type(), re.data_type())
            else {
                return None;
            };
            let ([lk, lv], [rk, rv]) = (lkv.as_ref(), rkv.as_ref()) else {
                return None;
            };
            let k = widen_time_types_strict(lk.data_type(), rk.data_type())?;
            let v = widen_time_types_strict(lv.data_type(), rv.data_type())?;
            let entries = Field::new(
                le.name(),
                DataType::Struct(
                    vec![
                        Arc::new(Field::new(lk.name(), k, false)),
                        Arc::new(Field::new(
                            lv.name(),
                            v,
                            lv.is_nullable() || rv.is_nullable(),
                        )),
                    ]
                    .into(),
                ),
                false,
            );
            Some(DataType::Map(Arc::new(entries), *l_sorted && *r_sorted))
        }
        _ if !data_type_contains_time(l)
            && !data_type_contains_time(r)
            && !l.is_string()
            && !r.is_string() =>
        {
            comparison_coercion(l, r)
        }
        _ => None,
    }
}

pub(super) fn widen_time_array_element(
    array: expr::Expr,
    element: expr::Expr,
    schema: &datafusion_common::DFSchemaRef,
    fn_name: &str,
) -> PlanResult<(expr::Expr, expr::Expr)> {
    let (_, array_field) = array.to_field(schema.as_ref())?;
    let (_, element_field) = element.to_field(schema.as_ref())?;
    let array_dt = unwrap_dictionary_and_ree(array_field.data_type());
    let Some(array_elem) = list_element_field(array_dt) else {
        return Ok((array, element));
    };
    if !data_type_contains_time(array_elem.data_type())
        && !data_type_contains_time(element_field.data_type())
    {
        return Ok((array, element));
    }
    if array_elem.data_type().is_null()
        || element_field.data_type().is_null()
        || array_elem.data_type() == element_field.data_type()
    {
        return Ok((array, element));
    }
    let Some(common_elem_dt) =
        widen_time_types_strict(array_elem.data_type(), element_field.data_type())
    else {
        let error_class = if fn_name == "map_contains_key" {
            "DATATYPE_MISMATCH.MAP_FUNCTION_DIFF_TYPES"
        } else {
            "DATATYPE_MISMATCH.ARRAY_FUNCTION_DIFF_TYPES"
        };
        return Err(PlanError::analysis(format!(
            "[{error_class}] Input to `{fn_name}` has incompatible types: [{}, {}]",
            array_field.data_type(),
            element_field.data_type()
        )));
    };
    let target_elem = coerced_type_field(
        &Field::new(array_elem.name(), common_elem_dt, true),
        &[array_elem.as_ref(), element_field.as_ref()],
    )?;
    let target_list_dt = match array_dt {
        DataType::List(_) => DataType::List(Arc::new(target_elem.clone())),
        DataType::LargeList(_) => DataType::LargeList(Arc::new(target_elem.clone())),
        DataType::FixedSizeList(_, size) => {
            DataType::FixedSizeList(Arc::new(target_elem.clone()), *size)
        }
        DataType::ListView(_) => DataType::ListView(Arc::new(target_elem.clone())),
        DataType::LargeListView(_) => DataType::LargeListView(Arc::new(target_elem.clone())),
        _ => return Ok((array, element)),
    };
    let array = if array_field.data_type() != &target_list_dt
        && can_cast_types(array_field.data_type(), &target_list_dt)
    {
        cast(array, target_list_dt)
    } else {
        array
    };
    let element = if element_field.data_type() != target_elem.data_type()
        && can_cast_types(element_field.data_type(), target_elem.data_type())
    {
        cast_expr_to_field(element, element_field.as_ref(), &target_elem)
    } else {
        element
    };
    Ok((array, element))
}

fn widen_time_array_pair(
    left: expr::Expr,
    right: expr::Expr,
    schema: &datafusion_common::DFSchemaRef,
    fn_name: &str,
) -> PlanResult<(expr::Expr, expr::Expr)> {
    let (_, left_field) = left.to_field(schema.as_ref())?;
    let (_, right_field) = right.to_field(schema.as_ref())?;
    if !data_type_contains_time(left_field.data_type())
        && !data_type_contains_time(right_field.data_type())
    {
        return Ok((left, right));
    }
    if left_field.data_type().is_null()
        || right_field.data_type().is_null()
        || left_field.data_type() == right_field.data_type()
    {
        return Ok((left, right));
    }
    let Some(common_dt) = widen_time_types_strict(left_field.data_type(), right_field.data_type())
    else {
        return Err(PlanError::analysis(format!(
            "[DATATYPE_MISMATCH.BINARY_ARRAY_DIFF_TYPES] Input to function `{fn_name}` should \
             have been two \"ARRAY\"s with same element type, but it's [{}, {}]",
            left_field.data_type(),
            right_field.data_type()
        )));
    };
    let target_field = coerced_type_field(
        &Field::new("list", common_dt, true),
        &[left_field.as_ref(), right_field.as_ref()],
    )?;
    let target_dt = target_field.data_type();
    let left = if left_field.data_type() != target_dt
        && can_cast_types(left_field.data_type(), target_dt)
    {
        cast(left, target_dt.clone())
    } else {
        left
    };
    let right = if right_field.data_type() != target_dt
        && can_cast_types(right_field.data_type(), target_dt)
    {
        cast(right, target_dt.clone())
    } else {
        right
    };
    Ok((left, right))
}

fn array_update_output_type(
    array: &expr::Expr,
    element: &expr::Expr,
    schema: &datafusion_common::DFSchemaRef,
) -> PlanResult<DataType> {
    let (_, array_field) = array.to_field(schema.as_ref())?;
    let (_, element_field) = element.to_field(schema.as_ref())?;
    let updated = expr_fn::array_append(array.clone(), element.clone());
    let base_type = with_list_value_nullability(&updated.get_type(schema.as_ref())?, true);
    let array_elem = list_element_field(unwrap_dictionary_and_ree(array_field.data_type()));
    let has_meta = array_elem.is_some_and(|f| field_has_type_metadata(f.as_ref()))
        || field_has_type_metadata(element_field.as_ref());
    if !has_meta {
        return Ok(base_type);
    }
    let mut sources: Vec<&Field> = Vec::with_capacity(2);
    if let Some(elem) = array_elem {
        sources.push(elem.as_ref());
    }
    sources.push(element_field.as_ref());
    let apply_meta = |field: &FieldRef| -> PlanResult<FieldRef> {
        Ok(Arc::new(coerced_type_field(field.as_ref(), &sources)?))
    };
    Ok(match base_type {
        DataType::List(field) => DataType::List(apply_meta(&field)?),
        DataType::LargeList(field) => DataType::LargeList(apply_meta(&field)?),
        DataType::FixedSizeList(field, size) => DataType::FixedSizeList(apply_meta(&field)?, size),
        DataType::ListView(field) => DataType::ListView(apply_meta(&field)?),
        DataType::LargeListView(field) => DataType::LargeListView(apply_meta(&field)?),
        other => other,
    })
}

fn preserve_array_element_metadata(
    result: expr::Expr,
    array: &expr::Expr,
    element: &expr::Expr,
    schema: &datafusion_common::DFSchemaRef,
) -> PlanResult<expr::Expr> {
    let (_, array_field) = array.to_field(schema.as_ref())?;
    let (_, element_field) = element.to_field(schema.as_ref())?;
    let array_elem = list_element_field(unwrap_dictionary_and_ree(array_field.data_type()));
    let has_meta = array_elem.is_some_and(|f| field_has_type_metadata(f.as_ref()))
        || field_has_type_metadata(element_field.as_ref());
    if !has_meta {
        return Ok(result);
    }
    let (_, result_field) = result.to_field(schema.as_ref())?;
    let mut sources: Vec<&Field> = Vec::with_capacity(2);
    if let Some(elem) = array_elem {
        sources.push(elem.as_ref());
    }
    sources.push(element_field.as_ref());
    let apply_meta = |field: &FieldRef| -> PlanResult<FieldRef> {
        Ok(Arc::new(coerced_type_field(field.as_ref(), &sources)?))
    };
    let target_dt = match result_field.data_type() {
        DataType::List(field) => DataType::List(apply_meta(field)?),
        DataType::LargeList(field) => DataType::LargeList(apply_meta(field)?),
        DataType::FixedSizeList(field, size) => DataType::FixedSizeList(apply_meta(field)?, *size),
        DataType::ListView(field) => DataType::ListView(apply_meta(field)?),
        DataType::LargeListView(field) => DataType::LargeListView(apply_meta(field)?),
        other => other.clone(),
    };
    if &target_dt == result_field.data_type() {
        Ok(result)
    } else {
        Ok(cast(result, target_dt))
    }
}

fn preserve_array_pair_metadata(
    result: expr::Expr,
    left: &expr::Expr,
    right: &expr::Expr,
    schema: &datafusion_common::DFSchemaRef,
) -> PlanResult<expr::Expr> {
    let (_, left_field) = left.to_field(schema.as_ref())?;
    let (_, right_field) = right.to_field(schema.as_ref())?;
    if !field_has_type_metadata(left_field.as_ref())
        && !field_has_type_metadata(right_field.as_ref())
    {
        return Ok(result);
    }
    let (_, result_field) = result.to_field(schema.as_ref())?;
    let target_field = coerced_type_field(
        result_field.as_ref(),
        &[left_field.as_ref(), right_field.as_ref()],
    )?;
    if target_field.data_type() == result_field.data_type() {
        Ok(result)
    } else {
        Ok(cast(result, target_field.data_type().clone()))
    }
}

fn cast_list_value_nullability(
    expr: expr::Expr,
    schema: &datafusion_common::DFSchemaRef,
    nullable: bool,
) -> PlanResult<expr::Expr> {
    let data_type = expr.get_type(schema.as_ref())?;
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
        DataType::ListView(field) => {
            DataType::ListView(Arc::new(field.as_ref().clone().with_nullable(nullable)))
        }
        DataType::LargeListView(field) => {
            DataType::LargeListView(Arc::new(field.as_ref().clone().with_nullable(nullable)))
        }
        _ => data_type.clone(),
    }
}

/// Convert an array type to its nullable equivalent (all nested fields become nullable)
/// while preserving child field metadata (such as `TIME(p)` precision).
fn make_nullable_array_type(data_type: &DataType) -> DataType {
    match data_type {
        DataType::List(field) => {
            let inner_type = make_nullable_array_type(field.data_type());
            DataType::List(Arc::new(
                field
                    .as_ref()
                    .clone()
                    .with_data_type(inner_type)
                    .with_nullable(true),
            ))
        }
        DataType::LargeList(field) => {
            let inner_type = make_nullable_array_type(field.data_type());
            DataType::LargeList(Arc::new(
                field
                    .as_ref()
                    .clone()
                    .with_data_type(inner_type)
                    .with_nullable(true),
            ))
        }
        DataType::FixedSizeList(field, size) => {
            let inner_type = make_nullable_array_type(field.data_type());
            DataType::FixedSizeList(
                Arc::new(
                    field
                        .as_ref()
                        .clone()
                        .with_data_type(inner_type)
                        .with_nullable(true),
                ),
                *size,
            )
        }
        DataType::ListView(field) => {
            let inner_type = make_nullable_array_type(field.data_type());
            DataType::ListView(Arc::new(
                field
                    .as_ref()
                    .clone()
                    .with_data_type(inner_type)
                    .with_nullable(true),
            ))
        }
        DataType::LargeListView(field) => {
            let inner_type = make_nullable_array_type(field.data_type());
            DataType::LargeListView(Arc::new(
                field
                    .as_ref()
                    .clone()
                    .with_data_type(inner_type)
                    .with_nullable(true),
            ))
        }
        other => other.clone(),
    }
}

/// A function of an array and an element, which are cast to their common type when they mix
/// TIMESTAMP_NTZ and TIMESTAMP values.
fn with_array_element_timestamp_ntz_coercion<F>(
    f: F,
) -> impl Fn(ScalarFunctionInput) -> PlanResult<expr::Expr> + Send + Sync + 'static
where
    F: Fn(expr::Expr, expr::Expr) -> PlanResult<expr::Expr> + Send + Sync + 'static,
{
    move |input| {
        let (array, element) = input.arguments.two()?;
        let (array, element) = coerce_timestamp_ntz_array_element(
            array,
            element,
            input.function_context.schema,
            &input.function_context.plan_config.session_timezone,
        )?;
        f(array, element)
    }
}

/// A function of two arrays, which are cast to their common type when their elements mix
/// TIMESTAMP_NTZ and TIMESTAMP values.
fn with_arrays_timestamp_ntz_coercion<F>(
    f: F,
) -> impl Fn(ScalarFunctionInput) -> PlanResult<expr::Expr> + Send + Sync + 'static
where
    F: Fn(expr::Expr, expr::Expr) -> PlanResult<expr::Expr> + Send + Sync + 'static,
{
    move |input| {
        let (left, right) = input.arguments.two()?;
        let (left, right) = coerce_timestamp_ntz_arrays(
            left,
            right,
            input.function_context.schema,
            &input.function_context.plan_config.session_timezone,
        )?;
        f(left, right)
    }
}

pub(super) fn list_built_in_array_functions() -> Vec<(&'static str, ScalarFunction)> {
    use crate::function::common::ScalarFunctionBuilder as F;

    vec![
        (
            "array",
            F::custom(|input| {
                let schema = input.function_context.schema;
                let arguments = coerce_timestamp_ntz_values(
                    input.arguments,
                    schema,
                    &input.function_context.plan_config.session_timezone,
                )?;
                let arguments = widen_mixed_time_arguments(arguments, schema);
                Ok(ScalarUDF::from(ArrayFromValues::new()).call(arguments))
            }),
        ),
        ("array_append", F::custom(array_append)),
        ("array_compact", F::unary(array_compact)),
        (
            "array_contains",
            F::custom(with_array_element_timestamp_ntz_coercion(array_contains)),
        ),
        ("array_contains_all", F::binary(array_contains_all)),
        ("array_distinct", F::unary(expr_fn::array_distinct)),
        (
            "array_except",
            F::custom(|input| {
                let schema = input.function_context.schema;
                let (left, right) = input.arguments.two()?;
                let (left, right) = coerce_timestamp_ntz_arrays(
                    left,
                    right,
                    schema,
                    &input.function_context.plan_config.session_timezone,
                )?;
                let (left, right) = widen_time_array_pair(left, right, schema, "array_except")?;
                preserve_array_pair_metadata(
                    expr_fn::array_except(left.clone(), right.clone()),
                    &left,
                    &right,
                    schema,
                )
            }),
        ),
        ("array_insert", F::custom(array_insert)),
        (
            "array_intersect",
            F::custom(with_arrays_timestamp_ntz_coercion(|left, right| {
                Ok(ScalarUDF::from(ArrayIntersect::new()).call(vec![left, right]))
            })),
        ),
        ("array_join", F::udf(ArrayToString::new())),
        ("array_max", F::udf(ArrayMax::new())),
        ("array_min", F::udf(ArrayMin::new())),
        (
            "array_position",
            F::custom(with_array_element_timestamp_ntz_coercion(
                |array, element| {
                    Ok(ScalarUDF::from(ArrayPosition::new()).call(vec![array, element]))
                },
            )),
        ),
        ("array_prepend", F::custom(array_prepend)),
        (
            "array_remove",
            F::custom(|input| {
                let schema = input.function_context.schema;
                let (array, element) = input.arguments.two()?;
                let (array, element) = coerce_timestamp_ntz_array_element(
                    array,
                    element,
                    schema,
                    &input.function_context.plan_config.session_timezone,
                )?;
                let (array, element) =
                    widen_time_array_element(array, element, schema, "array_remove")?;
                preserve_array_element_metadata(
                    expr_fn::array_remove_all(array.clone(), element.clone()),
                    &array,
                    &element,
                    schema,
                )
            }),
        ),
        ("array_repeat", F::custom(array_repeat)),
        (
            "array_size",
            F::unary(|array| cast(expr_fn::array_length(array), DataType::Int32)),
        ),
        (
            "array_union",
            F::custom(|input| {
                let schema = input.function_context.schema;
                let (left, right) = input.arguments.two()?;
                let (left, right) = coerce_timestamp_ntz_arrays(
                    left,
                    right,
                    schema,
                    &input.function_context.plan_config.session_timezone,
                )?;
                let (left, right) = widen_time_array_pair(left, right, schema, "array_union")?;
                preserve_array_pair_metadata(
                    expr_fn::array_union(left.clone(), right.clone()),
                    &left,
                    &right,
                    schema,
                )
            }),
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

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use datafusion::arrow::array::{ListArray, RecordBatch};
    use datafusion::arrow::datatypes::Int32Type;
    use datafusion::prelude::SessionContext;
    use datafusion_common::DFSchema;
    use datafusion_expr::{ColumnarValue, col};

    use super::*;

    #[expect(clippy::unwrap_used, clippy::panic)]
    #[test]
    fn test_slice() -> PlanResult<()> {
        let l1 = ListArray::from_iter_primitive::<Int32Type, _, _>(vec![Some(vec![
            Some(1),
            Some(2),
            Some(3),
            Some(4),
            Some(5),
        ])]);
        let batch = RecordBatch::try_from_iter([("l1", Arc::new(l1) as _)])?;

        let df_schema = Arc::new(DFSchema::try_from(batch.schema())?);
        let expr = slice_expr(col("l1"), lit(2), lit(3), &df_schema)?;
        let physical_expr = SessionContext::new().create_physical_expr(expr, df_schema.as_ref())?;

        let result = physical_expr.evaluate(&batch)?;
        let result_array = match result {
            ColumnarValue::Array(array) => {
                array.as_any().downcast_ref::<ListArray>().unwrap().clone()
            }
            _ => panic!("Expected an array result"),
        };

        let expected_array = ListArray::from_iter_primitive::<Int32Type, _, _>(vec![Some(vec![
            Some(2),
            Some(3),
            Some(4),
        ])]);

        assert_eq!(result_array, expected_array);

        Ok(())
    }
}
