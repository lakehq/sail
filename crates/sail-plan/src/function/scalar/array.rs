// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use datafusion::arrow::datatypes::{DataType, Field};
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
use sail_common_datafusion::data_type::unwrap_dictionary_and_ree;
use sail_common_datafusion::metadata::{
    cast_expr_to_field, cast_with_type_metadata, coerce_nested_type, coerced_type_field,
    field_has_type_metadata, fields_have_same_logical_type,
};
use sail_common_datafusion::type_coercion::binary_type_coercion::comparison_coercion;
use sail_common_datafusion::udf::{
    MetadataPreservingScalarUdf, MetadataShape, maybe_preserve_top_level_type_metadata,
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
use sail_function::scalar::collection::concat::Concat;
use sail_function::scalar::collection::element::array_element as spark_array_element;
use sail_function::scalar::conditional::coalesce::CoalesceFunc;
use sail_function::scalar::misc::raise_error::RaiseError;
use sail_function::scalar::string::btrim::BTrimFunc;
use sail_python_udf::udf::expr_contains_python_udf;

use super::lambda::lambda_with_fresh_parameter;
use crate::error::{PlanError, PlanResult};
use crate::function::common::{ScalarFunction, ScalarFunctionInput, normalize_pre_coercion_type};

fn df_array_append(array: expr::Expr, element: expr::Expr) -> expr::Expr {
    MetadataPreservingScalarUdf::wrap(
        datafusion::functions_nested::concat::array_append_udf(),
        MetadataShape::ListAppendElem,
    )
    .call(vec![array, element])
}

fn df_array_prepend(element: expr::Expr, array: expr::Expr) -> expr::Expr {
    MetadataPreservingScalarUdf::wrap(
        datafusion::functions_nested::concat::array_prepend_udf(),
        MetadataShape::ListPrependElem,
    )
    .call(vec![element, array])
}

fn df_array_repeat(element: expr::Expr, count: expr::Expr) -> expr::Expr {
    MetadataPreservingScalarUdf::wrap(
        datafusion::functions_nested::repeat::array_repeat_udf(),
        MetadataShape::ListWrapFirstElem,
    )
    .call(vec![element, count])
}

fn df_array_distinct(array: expr::Expr) -> expr::Expr {
    MetadataPreservingScalarUdf::wrap(
        datafusion::functions_nested::set_ops::array_distinct_udf(),
        MetadataShape::ListPreserveFirst,
    )
    .call(vec![array])
}

fn df_array_union(left: expr::Expr, right: expr::Expr) -> expr::Expr {
    MetadataPreservingScalarUdf::wrap(
        datafusion::functions_nested::set_ops::array_union_udf(),
        MetadataShape::ListMergeAll,
    )
    .call(vec![left, right])
}

fn df_array_except(left: expr::Expr, right: expr::Expr) -> expr::Expr {
    MetadataPreservingScalarUdf::wrap(
        datafusion::functions_nested::except::array_except_udf(),
        MetadataShape::ListMergeAll,
    )
    .call(vec![left, right])
}

fn df_array_remove_all(array: expr::Expr, element: expr::Expr) -> expr::Expr {
    MetadataPreservingScalarUdf::wrap(
        datafusion::functions_nested::remove::array_remove_all_udf(),
        MetadataShape::ListAppendElem,
    )
    .call(vec![array, element])
}

fn df_array_slice(array: expr::Expr, start: expr::Expr, end: expr::Expr) -> expr::Expr {
    MetadataPreservingScalarUdf::wrap(
        datafusion::functions_nested::extract::array_slice_udf(),
        MetadataShape::ListPreserveFirst,
    )
    .call(vec![array, start, end])
}

fn df_array_sort(array: expr::Expr, sort: expr::Expr, nulls: expr::Expr) -> expr::Expr {
    MetadataPreservingScalarUdf::wrap(
        datafusion::functions_nested::sort::array_sort_udf(),
        MetadataShape::ListPreserveFirst,
    )
    .call(vec![array, sort, nulls])
}

fn df_flatten(array: expr::Expr) -> expr::Expr {
    MetadataPreservingScalarUdf::wrap(
        datafusion::functions_nested::flatten::flatten_udf(),
        MetadataShape::FlattenList,
    )
    .call(vec![array])
}

fn concat_arrays(arrays: Vec<expr::Expr>, output_type: &DataType) -> expr::Expr {
    if matches!(output_type, DataType::List(_)) {
        ScalarUDF::from(Concat::new()).call(arrays)
    } else {
        cast(
            MetadataPreservingScalarUdf::wrap(
                datafusion::functions_nested::concat::array_concat_udf(),
                MetadataShape::ListMergeAll,
            )
            .call(arrays),
            output_type.clone(),
        )
    }
}

fn array_repeat(input: ScalarFunctionInput) -> PlanResult<expr::Expr> {
    let schema = input.function_context.schema;
    let (element, count) = input.arguments.two()?;
    let count = cast(count, DataType::Int64);
    let output_type = make_nullable_array_type(
        &df_array_repeat(element.clone(), count.clone()).get_type(schema.as_ref())?,
    );
    array_repeat_with_nullable_element(element, count, output_type, schema)
}

fn array_repeat_with_nullable_element(
    element: expr::Expr,
    count: expr::Expr,
    output_type: DataType,
    schema: &datafusion_common::DFSchemaRef,
) -> PlanResult<expr::Expr> {
    let (_, element_field) = element.to_field(schema.as_ref())?;
    let element_type = make_nullable_array_type(element_field.data_type());
    let target_elem_field = Arc::new(
        element_field
            .as_ref()
            .clone()
            .with_data_type(element_type.clone())
            .with_nullable(true),
    );
    // A CASE without ELSE keeps the value but makes DataFusion plan it as nullable.
    let casted_elem =
        cast_expr_to_field(element, element_field.as_ref(), target_elem_field.as_ref());
    let nullable_element = maybe_preserve_top_level_type_metadata(
        when(lit(true), casted_elem).end()?,
        &[target_elem_field],
        &element_type,
    )?;
    Ok(cast(df_array_repeat(nullable_element, count), output_type))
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
    Ok(cast(df_array_slice(array, start, end), output_type))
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
    Ok(df_array_sort(array, sort, nulls))
}

fn array_append(input: ScalarFunctionInput) -> PlanResult<expr::Expr> {
    let schema = input.function_context.schema;
    let (array, element) = input.arguments.two()?;
    let element = coerce_null_element_to_array_field(&array, element, schema)?;
    let array_input = cast_list_value_nullability(array.clone(), schema, true)?;
    let output_type = array_update_output_type(&array_input, &element, schema)?;
    let appended = cast(df_array_append(array_input, element), output_type);
    Ok(when(array.clone().is_not_null(), appended).end()?)
}

fn array_prepend(input: ScalarFunctionInput) -> PlanResult<expr::Expr> {
    let schema = input.function_context.schema;
    let (array, element) = input.arguments.two()?;
    let element = coerce_null_element_to_array_field(&array, element, schema)?;
    let array_input = cast_list_value_nullability(array.clone(), schema, true)?;
    let output_type = array_update_output_type(&array_input, &element, schema)?;
    let prepended = cast(df_array_prepend(element, array_input), output_type);
    Ok(when(array.clone().is_not_null(), prepended).end()?)
}

fn array_element(array: expr::Expr, element: expr::Expr) -> expr::Expr {
    spark_array_element(array, element + lit(1_i64))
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
    let value = coerce_null_element_to_array_field(&array, value, schema)?;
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

    Ok(when(
        array.clone().is_null(),
        cast(array.clone(), output_type.clone()),
    )
    .when(pos_from_zero.clone().is_null(), zero_index_error)
    .when(
        pos_from_zero.clone().lt(lit(0)),
        concat_arrays(
            vec![
                array_repeat_with_nullable_element(
                    value.clone(),
                    lit(1),
                    output_type.clone(),
                    schema,
                )?,
                array_repeat_with_nullable_element(
                    lit(ScalarValue::Null),
                    -pos_from_zero.clone(),
                    output_type.clone(),
                    schema,
                )?,
                array_input.clone(),
            ],
            &output_type,
        ),
    )
    .when(
        pos_from_zero.clone().eq(lit(0)),
        cast(
            df_array_prepend(value.clone(), array_input.clone()),
            output_type.clone(),
        ),
    )
    .when(
        pos_from_zero
            .clone()
            .between(lit(1), array_len.clone() - lit(1)),
        concat_arrays(
            vec![
                df_array_slice(array_input.clone(), lit(1), pos_from_zero.clone()),
                array_repeat_with_nullable_element(
                    value.clone(),
                    lit(1),
                    output_type.clone(),
                    schema,
                )?,
                df_array_slice(
                    array_input.clone(),
                    pos_from_zero.clone() + lit(1),
                    array_len.clone(),
                ),
            ],
            &output_type,
        ),
    )
    .when(
        pos_from_zero.clone().eq(array_len.clone()),
        cast(
            df_array_append(array_input.clone(), value.clone()),
            output_type.clone(),
        ),
    )
    .when(
        pos_from_zero.clone().gt(array_len.clone()),
        concat_arrays(
            vec![
                array_input,
                array_repeat_with_nullable_element(
                    lit(ScalarValue::Null),
                    pos_from_zero - array_len,
                    output_type.clone(),
                    schema,
                )?,
                array_repeat_with_nullable_element(value, lit(1), output_type.clone(), schema)?,
            ],
            &output_type,
        ),
    )
    .end()?)
}

fn arrays_overlap(input: ScalarFunctionInput) -> PlanResult<expr::Expr> {
    let ScalarFunctionInput {
        arguments,
        function_context,
    } = input;

    let (left, right) = arguments.two()?;
    let left_type = left.get_type(function_context.schema.as_ref())?;
    let right_type = right.get_type(function_context.schema.as_ref())?;
    let norm_left = normalize_pre_coercion_type(&left_type);
    let norm_right = normalize_pre_coercion_type(&right_type);
    let common_type = comparison_coercion(&norm_left, &norm_right).unwrap_or(norm_left);
    let nullable_array_type = with_list_value_nullability(&common_type, true);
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
            Box::new(df_flatten(nullable_array)),
        )],
        else_expr: None,
    }))
}

fn array_join(input: ScalarFunctionInput) -> PlanResult<expr::Expr> {
    let schema = input.function_context.schema;
    let mut args = input.arguments;
    if let Some(arr) = args.first_mut() {
        let dt = arr.get_type(schema.as_ref())?;
        let raw = unwrap_dictionary_and_ree(&dt);
        let needs_cast = match raw {
            DataType::LargeList(item) | DataType::LargeListView(item) => {
                if dt != *raw || (!item.data_type().is_string() && !item.data_type().is_null()) {
                    Some(DataType::LargeList(Arc::new(Field::new_list_field(
                        DataType::Utf8,
                        true,
                    ))))
                } else {
                    None
                }
            }
            DataType::List(item) | DataType::ListView(item) | DataType::FixedSizeList(item, _) => {
                if dt != *raw || (!item.data_type().is_string() && !item.data_type().is_null()) {
                    Some(DataType::List(Arc::new(Field::new_list_field(
                        DataType::Utf8,
                        true,
                    ))))
                } else {
                    None
                }
            }
            _ => None,
        };
        if let Some(target) = needs_cast {
            let prev = std::mem::replace(arr, lit(ScalarValue::Null));
            *arr = cast(prev, target);
        }
    }
    for arg in args.iter_mut().skip(1) {
        let dt = arg.get_type(schema.as_ref())?;
        if !unwrap_dictionary_and_ree(&dt).is_string() && !dt.is_null() {
            let prev = std::mem::replace(arg, lit(ScalarValue::Null));
            *arg = cast(prev, DataType::Utf8);
        }
    }
    Ok(ScalarUDF::from(ArrayToString::new()).call(args))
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
) -> expr::Expr {
    if source_type == target_type {
        return argument;
    }

    let source_raw = unwrap_dictionary_and_ree(source_type);
    match (source_raw, target_type) {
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
            cast(sequence_trim_string(argument), DataType::Date32)
        }
        _ => cast(argument, target_type.clone()),
    }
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
            sequence_cast(argument, &source_type, &target_type)
        })
        .collect::<Vec<_>>();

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

fn array_update_output_type(
    array: &expr::Expr,
    element: &expr::Expr,
    schema: &datafusion_common::DFSchemaRef,
) -> PlanResult<DataType> {
    let (_, array_field) = array.to_field(schema.as_ref())?;
    let (_, element_field) = element.to_field(schema.as_ref())?;
    let element_type = normalize_pre_coercion_type(element_field.data_type());
    let coerce_item = |field: &Field| -> PlanResult<Arc<Field>> {
        let field_type = normalize_pre_coercion_type(field.data_type());
        let common =
            comparison_coercion(&field_type, &element_type).unwrap_or_else(|| field_type.clone());
        let common = coerce_nested_type(common, &[&field_type, &element_type])?;
        let target = Field::new(field.name(), common, true);
        Ok(Arc::new(coerced_type_field(
            &target,
            &[field, element_field.as_ref()],
        )?))
    };
    let coerced = match unwrap_dictionary_and_ree(array_field.data_type()) {
        DataType::Null => {
            let item = coerced_type_field(
                &Field::new_list_field(element_type, true),
                &[element_field.as_ref()],
            )?;
            DataType::List(Arc::new(item))
        }
        DataType::List(field) | DataType::ListView(field) | DataType::FixedSizeList(field, _) => {
            DataType::List(coerce_item(field.as_ref())?)
        }
        DataType::LargeList(field) | DataType::LargeListView(field) => {
            DataType::LargeList(coerce_item(field.as_ref())?)
        }
        other => other.clone(),
    };
    Ok(coerced)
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
        DataType::ListView(field) => {
            DataType::ListView(Arc::new(field.as_ref().clone().with_nullable(nullable)))
        }
        DataType::LargeListView(field) => {
            DataType::LargeListView(Arc::new(field.as_ref().clone().with_nullable(nullable)))
        }
        DataType::FixedSizeList(field, size) => DataType::FixedSizeList(
            Arc::new(field.as_ref().clone().with_nullable(nullable)),
            *size,
        ),
        _ => data_type.clone(),
    }
}

/// Convert an array type to its nullable equivalent (all nested fields become nullable),
/// preserving child [`arrow::datatypes::Field`] metadata.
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
        other => other.clone(),
    }
}

/// When `element` has `DataType::Null` and `array`'s element [`Field`] carries logical-type
/// metadata (such as `"SPARK::time::precision"` for `TIME(p)` with `p != 6`), cast `element`
/// with that metadata so DataFusion's `TypeCoercion` does not insert a bare metadata-free cast.
fn coerce_null_element_to_array_field(
    array: &expr::Expr,
    element: expr::Expr,
    schema: &datafusion_common::DFSchema,
) -> PlanResult<expr::Expr> {
    if !element.get_type(schema).is_ok_and(|dt| dt.is_null()) {
        return Ok(element);
    }
    let (DataType::List(field) | DataType::LargeList(field) | DataType::FixedSizeList(field, _)) =
        array.get_type(schema)?
    else {
        return Ok(element);
    };
    if field.data_type().is_null() || !field_has_type_metadata(field.as_ref()) {
        return Ok(element);
    }
    let target = field.as_ref().clone().with_nullable(true);
    Ok(cast_with_type_metadata(element, &target))
}

pub(super) fn coerce_array_and_element(
    array: expr::Expr,
    element: expr::Expr,
    schema: &datafusion_common::DFSchema,
) -> PlanResult<(expr::Expr, expr::Expr)> {
    let element = coerce_null_element_to_array_field(&array, element, schema)?;
    let (Ok((_, array_field)), Ok((_, elem_field))) =
        (array.to_field(schema), element.to_field(schema))
    else {
        return Ok((array, element));
    };
    let is_time = |dt: &DataType| {
        matches!(
            unwrap_dictionary_and_ree(dt),
            DataType::Time32(_) | DataType::Time64(_)
        )
    };
    let raw_arr = unwrap_dictionary_and_ree(array_field.data_type());
    let (DataType::List(item)
    | DataType::LargeList(item)
    | DataType::FixedSizeList(item, _)
    | DataType::ListView(item)
    | DataType::LargeListView(item)) = raw_arr
    else {
        return Ok((array, element));
    };
    if !is_time(item.data_type()) || !is_time(elem_field.data_type()) {
        return Ok((array, element));
    }
    let Some(common_dt) = comparison_coercion(
        unwrap_dictionary_and_ree(item.data_type()),
        unwrap_dictionary_and_ree(elem_field.data_type()),
    ) else {
        return Ok((array, element));
    };
    let unified_item = coerced_type_field(
        &Field::new(item.name(), common_dt, true),
        &[item.as_ref(), elem_field.as_ref()],
    )?;
    let array = if fields_have_same_logical_type(item.as_ref(), &unified_item) {
        array
    } else {
        let new_item = Arc::new(
            unified_item
                .clone()
                .with_name(item.name())
                .with_nullable(item.is_nullable()),
        );
        let new_list_dt = match raw_arr {
            DataType::LargeList(_) | DataType::LargeListView(_) => DataType::LargeList(new_item),
            DataType::FixedSizeList(_, n) => DataType::FixedSizeList(new_item, *n),
            _ => DataType::List(new_item),
        };
        let target_arr_field =
            Field::new(array_field.name(), new_list_dt, array_field.is_nullable());
        cast_expr_to_field(array, array_field.as_ref(), &target_arr_field)
    };
    let element = if fields_have_same_logical_type(elem_field.as_ref(), &unified_item) {
        element
    } else {
        let target_elem = unified_item
            .with_name(elem_field.name())
            .with_nullable(elem_field.is_nullable());
        cast_expr_to_field(element, elem_field.as_ref(), &target_elem)
    };
    Ok((array, element))
}

fn with_array_element_null_metadata_coercion<F>(
    f: F,
) -> impl Fn(ScalarFunctionInput) -> PlanResult<expr::Expr> + Send + Sync + 'static
where
    F: Fn(expr::Expr, expr::Expr) -> PlanResult<expr::Expr> + Send + Sync + 'static,
{
    move |input| {
        let schema = input.function_context.schema;
        let (array, element) = input.arguments.two()?;
        let (array, element) = coerce_array_and_element(array, element, schema)?;
        f(array, element)
    }
}

pub(super) fn list_built_in_array_functions() -> Vec<(&'static str, ScalarFunction)> {
    use crate::function::common::ScalarFunctionBuilder as F;

    vec![
        ("array", F::udf(ArrayFromValues::new())),
        ("array_append", F::custom(array_append)),
        ("array_compact", F::unary(array_compact)),
        (
            "array_contains",
            F::custom(with_array_element_null_metadata_coercion(array_contains)),
        ),
        ("array_contains_all", F::binary(array_contains_all)),
        ("array_distinct", F::unary(df_array_distinct)),
        ("array_except", F::binary(df_array_except)),
        ("array_insert", F::custom(array_insert)),
        ("array_intersect", F::udf(ArrayIntersect::new())),
        ("array_join", F::custom(array_join)),
        ("array_max", F::udf(ArrayMax::new())),
        ("array_min", F::udf(ArrayMin::new())),
        (
            "array_position",
            F::custom(with_array_element_null_metadata_coercion(
                |array, element| {
                    Ok(ScalarUDF::from(ArrayPosition::new()).call(vec![array, element]))
                },
            )),
        ),
        ("array_prepend", F::custom(array_prepend)),
        (
            "array_remove",
            F::custom(with_array_element_null_metadata_coercion(
                |array, element| Ok(df_array_remove_all(array, element)),
            )),
        ),
        ("array_repeat", F::custom(array_repeat)),
        (
            "array_size",
            F::unary(|array| cast(expr_fn::array_length(array), DataType::Int32)),
        ),
        ("array_union", F::binary(df_array_union)),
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
