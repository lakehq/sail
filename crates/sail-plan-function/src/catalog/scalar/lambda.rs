// SPDX-License-Identifier: Apache-2.0

use std::sync::{Arc, LazyLock};

use datafusion_common::ScalarValue;
use datafusion_common::arrow::compute::can_cast_types;
use datafusion_common::arrow::datatypes::{DataType, Field, FieldRef, TimeUnit};
use datafusion_expr::{HigherOrderUDF, LambdaParametersProgress, ScalarUDF, ValueOrLambda};
use sail_common_datafusion::type_coercion::binary_type_coercion::set_operation_coercion;
use sail_common_datafusion::utils::items::ItemTaker;
use sail_function::scalar::array::array_aggregate::{ArrayAggregate, accumulator_field};
use sail_function::scalar::array::array_exists::ArrayExists;
use sail_function::scalar::array::array_filter::ArrayFilter;
use sail_function::scalar::array::array_forall::ArrayForall;
use sail_function::scalar::array::array_sort::ArraySort;
use sail_function::scalar::array::array_transform::ArrayTransform;
use sail_function::scalar::array::array_zip_with::ArrayZipWith;
use sail_function::scalar::conversion::to_string::ToUtf8;
use sail_function::scalar::datetime::timestamp::Timestamp;
use sail_function::scalar::map::map_filter::MapFilter;
use sail_function::scalar::map::map_zip_with::MapZipWith;
use sail_function::scalar::map::transform_keys::TransformKeys;
use sail_function::scalar::map::transform_values::TransformValues;
use sail_function::scalar::map::utils::map_type_from_key_value_types;

use crate::catalog::common::{ScalarFunction, ScalarFunctionInput};
use crate::catalog::config::MapKeyDedupPolicy;
use crate::catalog::datetime_utils::cast_timestamp_ntz_to_ltz;
use crate::catalog::error::{PlanError, PlanResult};
use crate::expr::{
    FunctionExpr, TypeEvalContext, call_higher_order, call_udf, cast, lambda, lambda_var, lit,
    udf_fn,
};

static SPARK_ARRAY_FILTER_UDF: LazyLock<Arc<HigherOrderUDF>> =
    LazyLock::new(|| Arc::new(HigherOrderUDF::new_from_impl(ArrayFilter::new())));

static SPARK_MAP_FILTER_UDF: LazyLock<Arc<HigherOrderUDF>> =
    LazyLock::new(|| Arc::new(HigherOrderUDF::new_from_impl(MapFilter::new())));

static SPARK_TRANSFORM_VALUES_UDF: LazyLock<Arc<HigherOrderUDF>> =
    LazyLock::new(|| Arc::new(HigherOrderUDF::new_from_impl(TransformValues::new())));

#[expect(dead_code)]
static SPARK_TRANSFORM_KEYS_UDF: LazyLock<Arc<HigherOrderUDF>> =
    LazyLock::new(|| Arc::new(HigherOrderUDF::new_from_impl(TransformKeys::new(false))));

static SPARK_ARRAY_AGGREGATE_UDF: LazyLock<Arc<HigherOrderUDF>> =
    LazyLock::new(|| Arc::new(HigherOrderUDF::new_from_impl(ArrayAggregate::new())));

static SPARK_ARRAY_AGGREGATE_ELEMENT_FIRST_UDF: LazyLock<Arc<HigherOrderUDF>> =
    LazyLock::new(|| {
        Arc::new(HigherOrderUDF::new_from_impl(
            ArrayAggregate::new_element_first(),
        ))
    });

static SPARK_ARRAY_FILTER_INDEX_FIRST_UDF: LazyLock<Arc<HigherOrderUDF>> =
    LazyLock::new(|| Arc::new(HigherOrderUDF::new_from_impl(ArrayFilter::new_index_first())));

static SPARK_ARRAY_EXISTS_UDF: LazyLock<Arc<HigherOrderUDF>> =
    LazyLock::new(|| Arc::new(HigherOrderUDF::new_from_impl(ArrayExists::new())));

static SPARK_ARRAY_FORALL_UDF: LazyLock<Arc<HigherOrderUDF>> =
    LazyLock::new(|| Arc::new(HigherOrderUDF::new_from_impl(ArrayForall::new())));

static SPARK_ARRAY_TRANSFORM_UDF: LazyLock<Arc<HigherOrderUDF>> =
    LazyLock::new(|| Arc::new(HigherOrderUDF::new_from_impl(ArrayTransform::new())));

static SPARK_ARRAY_TRANSFORM_INDEX_FIRST_UDF: LazyLock<Arc<HigherOrderUDF>> = LazyLock::new(|| {
    Arc::new(HigherOrderUDF::new_from_impl(
        ArrayTransform::new_index_first(),
    ))
});

static SPARK_ARRAY_SORT_UDF: LazyLock<Arc<HigherOrderUDF>> =
    LazyLock::new(|| Arc::new(HigherOrderUDF::new_from_impl(ArraySort::new())));

static SPARK_ARRAY_SORT_SWAPPED_UDF: LazyLock<Arc<HigherOrderUDF>> =
    LazyLock::new(|| Arc::new(HigherOrderUDF::new_from_impl(ArraySort::new_swapped())));

static SPARK_ARRAY_ZIP_WITH_UDF: LazyLock<Arc<HigherOrderUDF>> =
    LazyLock::new(|| Arc::new(HigherOrderUDF::new_from_impl(ArrayZipWith::new())));

#[expect(dead_code)]
pub(crate) fn is_higher_order_function(name: &str) -> bool {
    matches!(
        name.trim().to_lowercase().as_str(),
        "aggregate"
            | "reduce"
            | "filter"
            | "map_filter"
            | "map_zip_with"
            | "transform"
            | "transform_keys"
            | "transform_values"
            | "exists"
            | "forall"
            | "array_sort"
            | "zip_with"
    )
}

#[expect(dead_code)]
pub(crate) fn get_lambda_parameters(
    function_name: &str,
    fields: &[ValueOrLambda<FieldRef, Option<FieldRef>>],
    ansi_mode: bool,
    session_timezone: &str,
) -> PlanResult<Vec<Vec<FieldRef>>> {
    let normalized_function_name = function_name.trim().to_lowercase();
    let map_zip_with_udf = Arc::new(HigherOrderUDF::new_from_impl(MapZipWith::new(
        ansi_mode,
        Arc::from(session_timezone),
    )));
    let udf: &Arc<HigherOrderUDF> = match normalized_function_name.as_str() {
        "aggregate" | "reduce" => &SPARK_ARRAY_AGGREGATE_UDF,
        "filter" => &SPARK_ARRAY_FILTER_UDF,
        "map_filter" => &SPARK_MAP_FILTER_UDF,
        "map_zip_with" => &map_zip_with_udf,
        "transform_keys" => &SPARK_TRANSFORM_KEYS_UDF,
        "transform_values" => &SPARK_TRANSFORM_VALUES_UDF,
        "transform" => &SPARK_ARRAY_TRANSFORM_UDF,
        "exists" => &SPARK_ARRAY_EXISTS_UDF,
        "forall" => &SPARK_ARRAY_FORALL_UDF,
        "array_sort" => &SPARK_ARRAY_SORT_UDF,
        "zip_with" => &SPARK_ARRAY_ZIP_WITH_UDF,
        other => {
            return Err(PlanError::internal(format!(
                "not a higher-order function: {other}"
            )));
        }
    };
    match udf.lambda_parameters(0, fields)? {
        LambdaParametersProgress::Complete(params) => Ok(params),
        LambdaParametersProgress::Partial(_) => Err(PlanError::internal(format!(
            "unresolved lambda parameters for function: {function_name}"
        ))),
    }
}

pub(super) fn lambda_with_fresh_parameter(body: FunctionExpr, base: &str) -> FunctionExpr {
    let mut parameter = base.to_owned();
    while body.uses_lambda_param(&parameter) {
        parameter.push('_');
    }
    lambda(vec![parameter], body)
}

fn array_lambda_with_index(
    name: &str,
    input: ScalarFunctionInput,
    udf: &LazyLock<Arc<HigherOrderUDF>>,
    udf_index_first: &LazyLock<Arc<HigherOrderUDF>>,
) -> PlanResult<FunctionExpr> {
    let (array, lambda_arg) = input.arguments.two()?;
    let (func, lambda_arg) = match lambda_arg {
        FunctionExpr::Lambda { params, .. } if params.len() > 2 => {
            return Err(PlanError::AnalysisError(format!(
                "`{name}` expects a lambda function with 1 or 2 parameters, got {}",
                params.len()
            )));
        }
        FunctionExpr::Lambda { params, body }
            if params.len() == 2
                && !body.uses_lambda_param(&params[0])
                && body.uses_lambda_param(&params[1]) =>
        {
            let (_element, index) = params.two()?;
            (Arc::clone(udf_index_first), lambda(vec![index], *body))
        }
        other => (Arc::clone(udf), other),
    };
    Ok(call_higher_order(func, vec![array, lambda_arg]))
}

fn filter(input: ScalarFunctionInput) -> PlanResult<FunctionExpr> {
    array_lambda_with_index(
        "filter",
        input,
        &SPARK_ARRAY_FILTER_UDF,
        &SPARK_ARRAY_FILTER_INDEX_FIRST_UDF,
    )
}

fn has_bare_lambda(expr: &FunctionExpr) -> bool {
    match expr {
        FunctionExpr::Lambda { .. } => true,
        FunctionExpr::HigherOrderUdf { args, .. } => args.iter().any(|a| match a {
            FunctionExpr::Lambda { body, .. } => has_bare_lambda(body),
            other => has_bare_lambda(other),
        }),
        FunctionExpr::Binary { left, right, .. } => has_bare_lambda(left) || has_bare_lambda(right),
        FunctionExpr::Negative(e)
        | FunctionExpr::Not(e)
        | FunctionExpr::IsNull(e)
        | FunctionExpr::IsNotNull(e)
        | FunctionExpr::IsTrue(e)
        | FunctionExpr::IsNotTrue(e)
        | FunctionExpr::IsFalse(e)
        | FunctionExpr::IsNotFalse(e)
        | FunctionExpr::Cast { expr: e, .. }
        | FunctionExpr::Alias { expr: e, .. }
        | FunctionExpr::WithMetadata { expr: e, .. } => has_bare_lambda(e),
        FunctionExpr::Case {
            expr,
            when_then,
            else_expr,
        } => {
            expr.as_ref().is_some_and(|e| has_bare_lambda(e))
                || when_then
                    .iter()
                    .any(|(w, t)| has_bare_lambda(w) || has_bare_lambda(t))
                || else_expr.as_ref().is_some_and(|e| has_bare_lambda(e))
        }
        FunctionExpr::InList { expr, list, .. } => {
            has_bare_lambda(expr) || list.iter().any(has_bare_lambda)
        }
        FunctionExpr::Between {
            expr, low, high, ..
        } => has_bare_lambda(expr) || has_bare_lambda(low) || has_bare_lambda(high),
        FunctionExpr::Like { expr, pattern, .. } => {
            has_bare_lambda(expr) || has_bare_lambda(pattern)
        }
        FunctionExpr::ScalarUdf { args, .. }
        | FunctionExpr::AggregateUdf { args, .. }
        | FunctionExpr::WindowUdf { args, .. } => args.iter().any(has_bare_lambda),
        FunctionExpr::Arg(_) | FunctionExpr::Literal(_) | FunctionExpr::LambdaVar { .. } => false,
    }
}

fn validate_map_filter_null_expr(
    expression: &FunctionExpr,
    ctx: &TypeEvalContext<'_>,
) -> PlanResult<()> {
    if let FunctionExpr::Cast {
        expr, data_type, ..
    } = expression
    {
        let from = expr.data_type(ctx)?;
        if !can_cast_types(&from, data_type) {
            return Err(PlanError::invalid(format!(
                "cannot cast {from} to {data_type}"
            )));
        }
        validate_map_filter_null_expr(expr, ctx)?;
    }
    let _ = expression.infer_field(ctx);
    Ok(())
}

fn map_filter(input: ScalarFunctionInput) -> PlanResult<FunctionExpr> {
    let ctx = input.function_context.type_ctx;
    let (mut map, predicate) = input.arguments.two()?;
    let mut predicate = if matches!(predicate, FunctionExpr::Lambda { .. }) {
        predicate
    } else {
        if map.data_type(ctx)? == DataType::Null {
            validate_map_filter_null_expr(&map, ctx)?;
            map = lit(ScalarValue::try_new_null(&map_type_from_key_value_types(
                &DataType::Null,
                &DataType::Null,
            ))?);
        }
        let mut params = Vec::with_capacity(2);
        for base in ["__map_key", "__map_value"] {
            let mut name = base.to_string();
            while predicate.uses_lambda_param(&name) {
                name.push('_');
            }
            params.push(name);
        }
        lambda(params, predicate)
    };
    expect_lambda_arity("map_filter", &predicate, 2)?;
    if let FunctionExpr::Lambda { body, .. } = &mut predicate
        && body.data_type(ctx)? == DataType::Null
        && !has_bare_lambda(body)
    {
        validate_map_filter_null_expr(body, ctx)?;
        **body = lit(ScalarValue::Boolean(None));
    }
    Ok(call_higher_order(
        Arc::clone(&SPARK_MAP_FILTER_UDF),
        vec![map, predicate],
    ))
}

fn bind_map_entry_function(
    name: &str,
    mut map: FunctionExpr,
    function: FunctionExpr,
    ctx: &TypeEvalContext<'_>,
) -> PlanResult<(FunctionExpr, FunctionExpr)> {
    let function = if matches!(function, FunctionExpr::Lambda { .. }) {
        function
    } else {
        if map.data_type(ctx)? == DataType::Null {
            validate_map_filter_null_expr(&map, ctx)?;
            map = lit(ScalarValue::try_new_null(&map_type_from_key_value_types(
                &DataType::Null,
                &DataType::Null,
            ))?);
        }
        let mut params = Vec::with_capacity(2);
        for base in ["__map_key", "__map_value"] {
            let mut name = base.to_string();
            while function.uses_lambda_param(&name) {
                name.push('_');
            }
            params.push(name);
        }
        lambda(params, function)
    };
    expect_lambda_arity(name, &function, 2)?;
    Ok((map, function))
}

fn transform_values(input: ScalarFunctionInput) -> PlanResult<FunctionExpr> {
    let (map, function) = input.arguments.two()?;
    let (map, function) = bind_map_entry_function(
        "transform_values",
        map,
        function,
        input.function_context.type_ctx,
    )?;
    Ok(call_higher_order(
        Arc::clone(&SPARK_TRANSFORM_VALUES_UDF),
        vec![map, function],
    ))
}

fn transform_keys(input: ScalarFunctionInput) -> PlanResult<FunctionExpr> {
    let last_value_wins =
        input.function_context.plan_config.map_key_dedup_policy == MapKeyDedupPolicy::LastWin;
    let (map, function) = input.arguments.two()?;
    let (map, function) = bind_map_entry_function(
        "transform_keys",
        map,
        function,
        input.function_context.type_ctx,
    )?;
    Ok(call_higher_order(
        HigherOrderUDF::new_from_impl(TransformKeys::new(last_value_wins)),
        vec![map, function],
    ))
}

fn transform(input: ScalarFunctionInput) -> PlanResult<FunctionExpr> {
    array_lambda_with_index(
        "transform",
        input,
        &SPARK_ARRAY_TRANSFORM_UDF,
        &SPARK_ARRAY_TRANSFORM_INDEX_FIRST_UDF,
    )
}

fn exists(input: ScalarFunctionInput) -> PlanResult<FunctionExpr> {
    let (array, lambda_arg) = input.arguments.two()?;
    Ok(call_higher_order(
        Arc::clone(&SPARK_ARRAY_EXISTS_UDF),
        vec![array, lambda_arg],
    ))
}

fn forall(input: ScalarFunctionInput) -> PlanResult<FunctionExpr> {
    let (array, lambda_arg) = input.arguments.two()?;
    Ok(call_higher_order(
        Arc::clone(&SPARK_ARRAY_FORALL_UDF),
        vec![array, lambda_arg],
    ))
}

fn expect_lambda_arity(role: &str, expr: &FunctionExpr, arity: usize) -> PlanResult<()> {
    if let FunctionExpr::Lambda { params, .. } = expr
        && params.len() != arity
    {
        return Err(PlanError::AnalysisError(format!(
            "Invalid lambda function call. The {role} lambda function expects {arity} arguments, but got {}",
            params.len()
        )));
    }
    Ok(())
}

fn bind_zip_function(
    name: &str,
    mut left: FunctionExpr,
    mut right: FunctionExpr,
    mut function: FunctionExpr,
    ctx: &TypeEvalContext<'_>,
    parameter_names: &[&str],
    null_input_type: DataType,
) -> PlanResult<(FunctionExpr, FunctionExpr, FunctionExpr)> {
    if !matches!(&function, FunctionExpr::Lambda { .. }) {
        for input in [&mut left, &mut right] {
            if input.data_type(ctx)? == DataType::Null {
                validate_map_filter_null_expr(input, ctx)?;
                *input = lit(ScalarValue::try_new_null(&null_input_type)?);
            }
        }
        let params = parameter_names
            .iter()
            .map(|base| {
                let mut parameter = (*base).to_owned();
                while function.uses_lambda_param(&parameter) {
                    parameter.push('_');
                }
                parameter
            })
            .collect::<Vec<_>>();
        function = lambda(params, function);
    }
    expect_lambda_arity(name, &function, parameter_names.len())?;
    Ok((left, right, function))
}

fn untyped_null_array_type() -> DataType {
    DataType::List(Arc::new(Field::new_list_field(DataType::Null, true)))
}

fn aggregate(input: ScalarFunctionInput) -> PlanResult<FunctionExpr> {
    let ctx = input.function_context.type_ctx;
    let args = input.arguments;
    let (array, zero, merge, finish) = match args.len() {
        3 => {
            let (array, zero, merge) = args.three()?;
            let acc = match &merge {
                FunctionExpr::Lambda { params, .. } => {
                    params.first().cloned().unwrap_or_else(|| "acc".to_string())
                }
                _ => "acc".to_string(),
            };
            let zero_field = zero.infer_field(ctx)?;
            let finish_field = accumulator_field(acc.clone(), &zero_field);
            let finish = lambda(vec![acc.clone()], lambda_var(acc, Some(finish_field)));
            (array, zero, merge, finish)
        }
        4 => args.four()?,
        n => {
            return Err(PlanError::AnalysisError(format!(
                "`aggregate` expects 3 or 4 arguments, got {n}"
            )));
        }
    };
    expect_lambda_arity("merge", &merge, 2)?;
    expect_lambda_arity("finish", &finish, 1)?;
    let (func, merge) = match merge {
        FunctionExpr::Lambda { params, body }
            if params.len() == 2
                && !body.uses_lambda_param(&params[0])
                && body.uses_lambda_param(&params[1]) =>
        {
            let (_acc, element) = params.two()?;
            (
                Arc::clone(&SPARK_ARRAY_AGGREGATE_ELEMENT_FIRST_UDF),
                lambda(vec![element], *body),
            )
        }
        merge => (Arc::clone(&SPARK_ARRAY_AGGREGATE_UDF), merge),
    };
    Ok(call_higher_order(func, vec![array, zero, merge, finish]))
}

fn array_sort_spark(
    array: FunctionExpr,
    asc: FunctionExpr,
    ctx: &TypeEvalContext<'_>,
) -> PlanResult<FunctionExpr> {
    let (sort, nulls) = match asc.as_literal(ctx) {
        Some(ScalarValue::Boolean(Some(true))) => (
            lit(ScalarValue::Utf8(Some("ASC".to_string()))),
            lit(ScalarValue::Utf8(Some("NULLS LAST".to_string()))),
        ),
        Some(ScalarValue::Boolean(Some(false))) => (
            lit(ScalarValue::Utf8(Some("DESC".to_string()))),
            lit(ScalarValue::Utf8(Some("NULLS LAST".to_string()))),
        ),
        _ => {
            return Err(PlanError::invalid(format!(
                "Invalid asc value for array_sort_spark: {asc:?}"
            )));
        }
    };
    Ok(udf_fn::array_sort(array, Some(sort), Some(nulls)))
}

fn array_sort(input: ScalarFunctionInput) -> PlanResult<FunctionExpr> {
    let ctx = input.function_context.type_ctx;
    let (array, rest) = input.arguments.at_least_one()?;

    if rest.is_empty() {
        return array_sort_spark(array, lit(true), ctx);
    }

    let comparator = rest.one()?;
    let (func, comparator) = match comparator {
        FunctionExpr::Lambda { params, .. } if params.len() != 2 => {
            return Err(PlanError::AnalysisError(format!(
                "`array_sort` expects a comparator lambda with 2 parameters, got {}",
                params.len()
            )));
        }
        FunctionExpr::Lambda { params, body }
            if !body.uses_lambda_param(&params[0]) && body.uses_lambda_param(&params[1]) =>
        {
            let (_left, right) = params.two()?;
            (
                Arc::clone(&SPARK_ARRAY_SORT_SWAPPED_UDF),
                lambda(vec![right], *body),
            )
        }
        comparator => (Arc::clone(&SPARK_ARRAY_SORT_UDF), comparator),
    };
    Ok(call_higher_order(func, vec![array, comparator]))
}

pub(super) fn list_built_in_lambda_functions() -> Vec<(&'static str, ScalarFunction)> {
    use crate::catalog::common::ScalarFunctionBuilder as F;

    vec![
        ("aggregate", F::custom(aggregate)),
        ("array_sort", F::custom(array_sort)),
        ("exists", F::custom(exists)),
        ("filter", F::custom(filter)),
        ("forall", F::custom(forall)),
        ("map_filter", F::custom(map_filter)),
        ("map_zip_with", F::custom(map_zip_with)),
        ("reduce", F::custom(aggregate)),
        ("transform", F::custom(transform)),
        ("transform_keys", F::custom(transform_keys)),
        ("transform_values", F::custom(transform_values)),
        ("zip_with", F::custom(zip_with)),
    ]
}

fn zip_with(input: ScalarFunctionInput) -> PlanResult<FunctionExpr> {
    let (left, right, function) = input.arguments.three()?;
    let (left, right, function) = bind_zip_function(
        "zip_with",
        left,
        right,
        function,
        input.function_context.type_ctx,
        &["__zip_left", "__zip_right"],
        untyped_null_array_type(),
    )?;
    let right = lambda_with_fresh_parameter(right, "__zip_right");
    Ok(call_higher_order(
        Arc::clone(&SPARK_ARRAY_ZIP_WITH_UDF),
        vec![left, right, function],
    ))
}

fn map_key_type(data_type: &DataType) -> Option<&DataType> {
    let DataType::Map(entries, _) = data_type else {
        return None;
    };
    let DataType::Struct(fields) = entries.data_type() else {
        return None;
    };
    fields.first().map(|field| field.data_type())
}

fn rewrite_map_zip_with_temporal_key(
    map: FunctionExpr,
    target_key_type: &DataType,
    ctx: &TypeEvalContext<'_>,
    ansi_mode: bool,
    session_timezone: &Arc<str>,
) -> PlanResult<FunctionExpr> {
    let map_type = map.data_type(ctx)?;
    let DataType::Map(entries, _) = &map_type else {
        return Ok(map);
    };
    let DataType::Struct(fields) = entries.data_type() else {
        return Ok(map);
    };
    if fields.len() != 2 {
        return Ok(map);
    }
    let key_field = &fields[0];
    let source_key_type = key_field.data_type();
    if source_key_type == target_key_type {
        return Ok(map);
    }

    let key_parameter = "__map_zip_temporal_key";
    let value_parameter = "__map_zip_temporal_value";
    let key = lambda_var(key_parameter, Some(Arc::clone(key_field)));
    let body = match (source_key_type, target_key_type) {
        (
            DataType::Date32 | DataType::Date64 | DataType::Timestamp(_, None),
            DataType::Timestamp(TimeUnit::Microsecond, Some(_)),
        ) => cast_timestamp_ntz_to_ltz(
            cast(key, DataType::Timestamp(TimeUnit::Microsecond, None)),
            session_timezone,
            false,
        ),
        (
            DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View,
            DataType::Timestamp(TimeUnit::Microsecond, timezone),
        ) => call_udf(
            ScalarUDF::from(Timestamp::try_new(
                timezone.as_ref().map(|_| Arc::clone(session_timezone)),
                ansi_mode,
                false,
            )?),
            vec![key],
        ),
        (
            DataType::Date32 | DataType::Date64 | DataType::Timestamp(_, _),
            DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View,
        ) => call_udf(
            ScalarUDF::from(ToUtf8::new().with_timezone(Some(Arc::clone(session_timezone)))),
            vec![key],
        ),
        _ => return Ok(map),
    };
    let lambda_expr = lambda(
        vec![key_parameter.to_owned(), value_parameter.to_owned()],
        body,
    );
    Ok(call_higher_order(
        HigherOrderUDF::new_from_impl(TransformKeys::new_preserving_duplicates()),
        vec![map, lambda_expr],
    ))
}

fn map_zip_with(input: ScalarFunctionInput) -> PlanResult<FunctionExpr> {
    let ctx = input.function_context.type_ctx;
    let plan_config = input.function_context.plan_config;
    let (left, right, function) = input.arguments.three()?;
    let (mut left, mut right, function) = bind_zip_function(
        "map_zip_with",
        left,
        right,
        function,
        ctx,
        &[
            "__map_zip_key",
            "__map_zip_left_value",
            "__map_zip_right_value",
        ],
        map_type_from_key_value_types(&DataType::Null, &DataType::Null),
    )?;
    let left_type = left.data_type(ctx)?;
    let right_type = right.data_type(ctx)?;
    if let (Some(left_key), Some(right_key)) = (map_key_type(&left_type), map_key_type(&right_type))
        && let Some(target_key_type) = set_operation_coercion(
            left_key,
            right_key,
            plan_config.ansi_mode,
            &plan_config.session_timezone_label(),
        )
    {
        left = rewrite_map_zip_with_temporal_key(
            left,
            &target_key_type,
            ctx,
            plan_config.ansi_mode,
            &plan_config.session_timezone,
        )?;
        right = rewrite_map_zip_with_temporal_key(
            right,
            &target_key_type,
            ctx,
            plan_config.ansi_mode,
            &plan_config.session_timezone,
        )?;
    }
    let right = lambda_with_fresh_parameter(right, "__map_zip_right");
    let udf = MapZipWith::new(plan_config.ansi_mode, plan_config.session_timezone_label());
    Ok(call_higher_order(
        HigherOrderUDF::new_from_impl(udf),
        vec![left, right, function],
    ))
}
