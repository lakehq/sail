// SPDX-License-Identifier: Apache-2.0

use std::collections::HashMap;
use std::sync::Arc;

use arrow::datatypes::{DataType, Field};
use datafusion::functions_aggregate::{
    approx_distinct, correlation, count, covariance, grouping, percentile_cont, stddev, sum,
    variance,
};
use datafusion_common::ScalarValue;
use datafusion_common::utils::expr::COUNT_STAR_EXPANSION;
use datafusion_expr::{AggregateUDF, HigherOrderUDF, Operator, ScalarUDF};
use datafusion_spark::function::aggregate::try_sum::SparkTrySum;
use lazy_static::lazy_static;
use sail_common::spec::SAIL_LIST_FIELD_NAME;
use sail_common_datafusion::min_max::min_max_agg::{Max, Min};
use sail_common_datafusion::utils::items::ItemTaker;
use sail_function::aggregate::approx_percentile::ApproxPercentileCont;
use sail_function::aggregate::array_agg::ArrayAgg;
use sail_function::aggregate::bitmap_and_agg::BitmapAndAgg;
use sail_function::aggregate::bitmap_construct_agg::BitmapConstructAgg;
use sail_function::aggregate::bitmap_or_agg::BitmapOrAgg;
use sail_function::aggregate::count_min_sketch::CountMinSketch;
use sail_function::aggregate::first_last::{FirstValue, LastValue};
use sail_function::aggregate::grouping_id::GroupingId;
use sail_function::aggregate::histogram_numeric::HistogramNumeric;
use sail_function::aggregate::hll_sketch::{HllSketchAgg, HllUnionAgg};
use sail_function::aggregate::kurtosis::Kurtosis;
use sail_function::aggregate::max_min_by::{MaxBy, MinBy};
use sail_function::aggregate::mode::Mode;
use sail_function::aggregate::percentile::Percentile;
use sail_function::aggregate::percentile_disc::percentile_disc_udaf;
use sail_function::aggregate::product::Product;
use sail_function::aggregate::regr::{Regr, RegrType};
use sail_function::aggregate::schema_of_variant_agg::SchemaOfVariantAgg;
use sail_function::aggregate::skewness::SkewnessFunc;
use sail_function::aggregate::theta_sketch::{ThetaIntersectionAgg, ThetaSketchAgg, ThetaUnionAgg};
use sail_function::aggregate::try_avg::TryAvg;
use sail_function::aggregate::vector_avg::VectorAvg;
use sail_function::aggregate::vector_sum::VectorSum;
use sail_function::aggregate::{average, bit_and_or_xor, bool_and_or};
use sail_function::scalar::array::array_transform::ArrayTransform;
use sail_function::scalar::conditional::coalesce::CoalesceFunc;
use sail_function::scalar::r#struct::struct_from_fields::StructFromFields;

use crate::catalog::common::{
    AggFunction, AggFunctionInput, coalesce_to_empty_array, count_min_sketch_args,
    get_arguments_and_ignore_nulls, hll_args_with_default_lg,
    hll_union_args_with_default_allow_different_lg, normalize_distinct_floats,
    theta_args_with_default_lg,
};
use crate::catalog::error::{PlanError, PlanResult};
use crate::expr::{
    FunctionExpr, TypeEvalContext, call_higher_order, call_udf, cast, lambda, lambda_var, lit,
    try_cast, udf_fn, when,
};

lazy_static! {
    static ref BUILT_IN_AGGREGATE_FUNCTIONS: HashMap<&'static str, AggFunction> =
        HashMap::from_iter(list_built_in_aggregate_functions());
}

fn avg(input: AggFunctionInput) -> PlanResult<FunctionExpr> {
    let ctx = input.function_context.type_ctx;
    let (args, ignore_nulls) =
        get_arguments_and_ignore_nulls(input.arguments, input.ignore_nulls, ctx)?;
    if args.first().map(|arg| arg.data_type(ctx)).transpose()? == Some(DataType::Null) {
        return Ok(lit(ScalarValue::Null));
    }
    Ok(FunctionExpr::aggregate_udf(
        average::avg_udaf(),
        args,
        input.distinct,
        ignore_nulls,
    ))
}

fn vector_aggregate(input: AggFunctionInput, func: AggregateUDF) -> PlanResult<FunctionExpr> {
    let ctx = input.function_context.type_ctx;
    let mut args = input.arguments;
    if input.distinct && args.len() == 1 {
        args = args
            .into_iter()
            .map(|arg| normalize_vector_aggregate_argument(arg, ctx))
            .collect::<PlanResult<_>>()?;
    }
    Ok(FunctionExpr::aggregate_udf(
        Arc::new(func),
        args,
        input.distinct,
        input.ignore_nulls.unwrap_or(false),
    ))
}

fn normalize_vector_aggregate_argument(
    arg: FunctionExpr,
    ctx: &TypeEvalContext<'_>,
) -> PlanResult<FunctionExpr> {
    let field = match arg.data_type(ctx)? {
        DataType::List(field) | DataType::LargeList(field)
            if field.data_type() == &DataType::Float32 =>
        {
            field
        }
        _ => return Ok(arg),
    };
    let parameter = "__sail_vector_aggregate_element".to_string();
    let variable = lambda_var(parameter.clone(), Some(field));
    let body = when(udf_fn::isnan(variable.clone()), lit(f32::NAN))
        .when(variable.clone().eq(lit(0.0f32)), lit(0.0f32))
        .otherwise(variable)?;
    Ok(call_higher_order(
        HigherOrderUDF::new_from_impl(ArrayTransform::new()),
        vec![arg, lambda(vec![parameter], body)],
    ))
}

fn spark_sum(input: AggFunctionInput) -> PlanResult<FunctionExpr> {
    let AggFunctionInput {
        arguments,
        distinct,
        ignore_nulls,
        has_filter,
        order_by_args,
        function_context,
    } = input;
    let ctx = function_context.type_ctx;
    let supports_linear_rewrite =
        !distinct && ignore_nulls.is_none() && !has_filter && order_by_args.is_empty();
    let arguments =
        coerce_string_sum_arguments(arguments, ctx, function_context.plan_config.ansi_mode)?;
    let arguments = if supports_linear_rewrite {
        arguments
            .into_iter()
            .map(|argument| widen_safe_linear_sum_argument(argument, ctx))
            .collect()
    } else {
        arguments
    };

    Ok(FunctionExpr::aggregate_udf(
        sum::sum_udaf(),
        arguments,
        distinct,
        ignore_nulls.unwrap_or(false),
    ))
}

pub(super) fn coerce_string_sum_arguments(
    arguments: Vec<FunctionExpr>,
    ctx: &TypeEvalContext<'_>,
    ansi_mode: bool,
) -> PlanResult<Vec<FunctionExpr>> {
    arguments
        .into_iter()
        .map(|argument| {
            let argument_type = argument.data_type(ctx)?;
            match argument_type {
                DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View => {
                    if ansi_mode {
                        Ok(cast(argument, DataType::Float64))
                    } else {
                        Ok(try_cast(argument, DataType::Float64))
                    }
                }
                _ => Ok(argument),
            }
        })
        .collect()
}

fn widen_safe_linear_sum_argument(
    argument: FunctionExpr,
    ctx: &TypeEvalContext<'_>,
) -> FunctionExpr {
    if argument.data_type(ctx).ok() != Some(DataType::Int32) {
        return argument;
    }
    let FunctionExpr::Binary { left, op, right } = &argument else {
        return argument;
    };
    if *op != Operator::Plus {
        return argument;
    }

    let left_literal = widen_int32_literal(left, ctx);
    let right_literal = widen_int32_literal(right, ctx);
    let (value, widened_literal, value_expression, literal_is_left) =
        match (left_literal, right_literal) {
            (Some((value, literal)), None) => (value, literal, right.as_ref(), true),
            (None, Some((value, literal))) => (value, literal, left.as_ref(), false),
            _ => return argument,
        };
    let Ok(value_type) = value_expression.data_type(ctx) else {
        return argument;
    };
    let Some((minimum, maximum)) = signed_integer_bounds(&value_type) else {
        return argument;
    };
    if minimum + value < i64::from(i32::MIN) || maximum + value > i64::from(i32::MAX) {
        return argument;
    }

    let widened_value = cast(value_expression.clone(), DataType::Int64);
    if literal_is_left {
        widened_literal + widened_value
    } else {
        widened_value + widened_literal
    }
}

fn widen_int32_literal(
    argument: &FunctionExpr,
    ctx: &TypeEvalContext<'_>,
) -> Option<(i64, FunctionExpr)> {
    let Some(ScalarValue::Int32(Some(value))) = argument.as_literal(ctx) else {
        return None;
    };
    let value = i64::from(*value);
    Some((value, lit(ScalarValue::Int64(Some(value)))))
}

fn signed_integer_bounds(data_type: &DataType) -> Option<(i64, i64)> {
    match data_type {
        DataType::Int8 => Some((i64::from(i8::MIN), i64::from(i8::MAX))),
        DataType::Int16 => Some((i64::from(i16::MIN), i64::from(i16::MAX))),
        DataType::Int32 => Some((i64::from(i32::MIN), i64::from(i32::MAX))),
        _ => None,
    }
}

fn grouping_id(input: AggFunctionInput) -> PlanResult<FunctionExpr> {
    let AggFunctionInput {
        arguments,
        distinct,
        ignore_nulls,
        has_filter,
        order_by_args,
        function_context: _,
    } = input;
    if distinct || ignore_nulls.is_some() || has_filter || !order_by_args.is_empty() {
        return Err(PlanError::invalid("invalid grouping_id function clause"));
    }
    Ok(FunctionExpr::aggregate_udf(
        Arc::new(AggregateUDF::from(GroupingId::new())),
        arguments,
        false,
        false,
    ))
}

fn first_value(input: AggFunctionInput) -> PlanResult<FunctionExpr> {
    let (args, ignore_nulls) = get_arguments_and_ignore_nulls(
        input.arguments,
        input.ignore_nulls,
        input.function_context.type_ctx,
    )?;
    Ok(FunctionExpr::aggregate_udf(
        Arc::new(AggregateUDF::from(FirstValue::new())),
        args,
        false,
        ignore_nulls,
    ))
}

fn last_value(input: AggFunctionInput) -> PlanResult<FunctionExpr> {
    let (args, ignore_nulls) = get_arguments_and_ignore_nulls(
        input.arguments,
        input.ignore_nulls,
        input.function_context.type_ctx,
    )?;
    Ok(FunctionExpr::aggregate_udf(
        Arc::new(AggregateUDF::from(LastValue::new())),
        args,
        false,
        ignore_nulls,
    ))
}

fn kurtosis(input: AggFunctionInput) -> PlanResult<FunctionExpr> {
    let args = input
        .arguments
        .into_iter()
        .map(|arg| cast(arg, DataType::Float64))
        .collect();
    Ok(FunctionExpr::aggregate_udf(
        Arc::new(AggregateUDF::from(Kurtosis::new())),
        args,
        input.distinct,
        input.ignore_nulls.unwrap_or(false),
    ))
}

fn product(input: AggFunctionInput) -> PlanResult<FunctionExpr> {
    let args = input
        .arguments
        .into_iter()
        .map(|arg| cast(arg, DataType::Float64))
        .collect();
    Ok(FunctionExpr::aggregate_udf(
        Arc::new(AggregateUDF::from(Product::new())),
        args,
        input.distinct,
        input.ignore_nulls.unwrap_or(false),
    ))
}

fn max_by(input: AggFunctionInput) -> PlanResult<FunctionExpr> {
    Ok(FunctionExpr::aggregate_udf(
        Arc::new(AggregateUDF::from(MaxBy::new())),
        input.arguments,
        input.distinct,
        input.ignore_nulls.unwrap_or(false),
    ))
}

fn min_by(input: AggFunctionInput) -> PlanResult<FunctionExpr> {
    Ok(FunctionExpr::aggregate_udf(
        Arc::new(AggregateUDF::from(MinBy::new())),
        input.arguments,
        input.distinct,
        input.ignore_nulls.unwrap_or(false),
    ))
}

fn mode(input: AggFunctionInput) -> PlanResult<FunctionExpr> {
    Ok(FunctionExpr::aggregate_udf(
        Arc::new(AggregateUDF::from(Mode::new())),
        input.arguments,
        input.distinct,
        input.ignore_nulls.unwrap_or(false),
    ))
}

fn schema_of_variant_agg(input: AggFunctionInput) -> PlanResult<FunctionExpr> {
    Ok(FunctionExpr::aggregate_udf(
        Arc::new(AggregateUDF::from(SchemaOfVariantAgg::new())),
        input.arguments,
        input.distinct,
        input.ignore_nulls.unwrap_or(false),
    ))
}

fn percentile_cont(input: AggFunctionInput) -> PlanResult<FunctionExpr> {
    let column = input.order_by_args.one()?;
    let percentile = input.arguments.one()?;
    let args = vec![column, percentile];
    Ok(FunctionExpr::aggregate_udf(
        percentile_cont::percentile_cont_udaf(),
        args,
        input.distinct,
        input.ignore_nulls.unwrap_or(false),
    ))
}

fn percentile_disc(input: AggFunctionInput) -> PlanResult<FunctionExpr> {
    let column = input.order_by_args.one()?;
    let percentile = input.arguments.one()?;
    let args = vec![column, percentile];
    let ansi_mode = input.function_context.plan_config.ansi_mode;
    Ok(FunctionExpr::aggregate_udf(
        percentile_disc_udaf(ansi_mode),
        args,
        input.distinct,
        input.ignore_nulls.unwrap_or(false),
    ))
}

fn skewness(input: AggFunctionInput) -> PlanResult<FunctionExpr> {
    let args = input
        .arguments
        .into_iter()
        .map(|arg| cast(arg, DataType::Float64))
        .collect();
    Ok(FunctionExpr::aggregate_udf(
        Arc::new(AggregateUDF::from(SkewnessFunc::new())),
        args,
        input.distinct,
        input.ignore_nulls.unwrap_or(false),
    ))
}

fn try_sum(input: AggFunctionInput) -> PlanResult<FunctionExpr> {
    Ok(FunctionExpr::aggregate_udf(
        Arc::new(AggregateUDF::from(SparkTrySum::new())),
        input.arguments,
        input.distinct,
        input.ignore_nulls.unwrap_or(false),
    ))
}

fn try_avg(input: AggFunctionInput) -> PlanResult<FunctionExpr> {
    Ok(FunctionExpr::aggregate_udf(
        Arc::new(AggregateUDF::from(TryAvg::new())),
        input.arguments,
        input.distinct,
        input.ignore_nulls.unwrap_or(false),
    ))
}

fn normalize_nan_and_zero(
    arg: FunctionExpr,
    ctx: &TypeEvalContext<'_>,
) -> PlanResult<FunctionExpr> {
    let (nan, zero) = match arg.data_type(ctx)? {
        DataType::Float16 => (
            ScalarValue::Float16(Some(half::f16::NAN)),
            ScalarValue::Float16(Some(half::f16::ZERO)),
        ),
        DataType::Float32 => (
            ScalarValue::Float32(Some(f32::NAN)),
            ScalarValue::Float32(Some(0.0)),
        ),
        DataType::Float64 => (
            ScalarValue::Float64(Some(f64::NAN)),
            ScalarValue::Float64(Some(0.0)),
        ),
        _ => return Ok(arg),
    };
    when(udf_fn::isnan(arg.clone()), lit(nan))
        .when(arg.clone().eq(lit(zero.clone())), lit(zero))
        .otherwise(arg)
}

fn count(input: AggFunctionInput) -> PlanResult<FunctionExpr> {
    let AggFunctionInput {
        arguments,
        mut distinct,
        ignore_nulls,
        has_filter: _,
        order_by_args,
        function_context,
    } = input;
    let ctx = function_context.type_ctx;
    let ignore_nulls = ignore_nulls.unwrap_or(false);
    let mut args = arguments;
    if args.is_empty() {
        if function_context
            .plan_config
            .legacy_allow_parameterless_count
        {
            args.push(lit(ScalarValue::Null));
        } else {
            return Err(PlanError::invalid(
                "The `count` function requires at least one parameter; set \
                 `spark.sql.legacy.allowParameterlessCount` to true to restore the legacy \
                 COUNT() result of zero",
            ));
        }
    }

    if args.iter().all(|a| is_typed_null_literal(a, ctx)) {
        args = vec![lit(ScalarValue::Null)];
        distinct = false;
    }

    if distinct && order_by_args.is_empty() && args.iter().all(|a| is_non_null_literal(a, ctx)) {
        let rows = FunctionExpr::aggregate_udf(
            count::count_udaf(),
            vec![lit(COUNT_STAR_EXPANSION)],
            false,
            ignore_nulls,
        );
        return when(rows.gt(lit(0_i64)), lit(1_i64)).otherwise(lit(0_i64));
    }

    if !distinct {
        let mut nullable_args = Vec::with_capacity(args.len());
        for argument in args {
            if argument.nullable(ctx)? {
                nullable_args.push(argument);
            }
        }
        args = if nullable_args.is_empty() {
            vec![lit(COUNT_STAR_EXPANSION)]
        } else {
            nullable_args
        };
    }

    let args = if distinct {
        args.into_iter()
            .map(|arg| normalize_nan_and_zero(arg, ctx))
            .collect::<PlanResult<Vec<_>>>()?
    } else {
        args
    };

    let args = if distinct && args.len() > 1 {
        let any_null = args
            .iter()
            .map(|arg| arg.clone().is_null())
            .reduce(|a, b| a.or(b));
        let struct_expr = call_udf(
            ScalarUDF::from(StructFromFields::new(
                (0..args.len()).map(|i| format!("col{i}")).collect(),
            )),
            args,
        );
        match any_null {
            Some(any_null) => vec![FunctionExpr::Case {
                expr: None,
                when_then: vec![(any_null, lit(ScalarValue::Null))],
                else_expr: Some(Box::new(struct_expr)),
            }],
            None => vec![struct_expr],
        }
    } else {
        args
    };

    Ok(FunctionExpr::aggregate_udf(
        count::count_udaf(),
        args,
        distinct,
        ignore_nulls,
    ))
}

fn is_typed_null_literal(expression: &FunctionExpr, ctx: &TypeEvalContext<'_>) -> bool {
    if let Some(v) = expression.as_literal(ctx) {
        return v.is_null();
    }
    match expression {
        FunctionExpr::Alias { expr, .. }
        | FunctionExpr::WithMetadata { expr, .. }
        | FunctionExpr::Cast { expr, .. } => is_typed_null_literal(expr, ctx),
        _ => false,
    }
}

fn is_non_null_literal(expression: &FunctionExpr, ctx: &TypeEvalContext<'_>) -> bool {
    if let Some(v) = expression.as_literal(ctx) {
        return !v.is_null();
    }
    match expression {
        FunctionExpr::Alias { expr, .. } | FunctionExpr::WithMetadata { expr, .. } => {
            is_non_null_literal(expr, ctx)
        }
        _ => false,
    }
}

fn min_value(input: AggFunctionInput) -> PlanResult<FunctionExpr> {
    duplicate_agnostic_extreme(input, || Arc::new(AggregateUDF::from(Min::new())))
}

fn max_value(input: AggFunctionInput) -> PlanResult<FunctionExpr> {
    duplicate_agnostic_extreme(input, || Arc::new(AggregateUDF::from(Max::new())))
}

fn duplicate_agnostic_extreme(
    input: AggFunctionInput,
    function: fn() -> Arc<AggregateUDF>,
) -> PlanResult<FunctionExpr> {
    Ok(FunctionExpr::aggregate_udf(
        function(),
        input.arguments,
        false,
        input.ignore_nulls.unwrap_or(false),
    ))
}

fn count_if(input: AggFunctionInput) -> PlanResult<FunctionExpr> {
    let condition = input
        .arguments
        .one()
        .map_err(|_| PlanError::invalid("`count_if` requires 1 argument"))?;
    Ok(FunctionExpr::aggregate_udf_with_filter(
        count::count_udaf(),
        vec![lit(0)],
        input.distinct,
        input.ignore_nulls.unwrap_or(false),
        Some(condition),
    ))
}

fn collect_set(input: AggFunctionInput) -> PlanResult<FunctionExpr> {
    let ctx = input.function_context.type_ctx;
    let ignore_nulls = input.ignore_nulls.unwrap_or(true);
    let arg = input.arguments.one()?;
    let element_field = arg.infer_field(ctx)?;
    let arg = if input.order_by_args.is_empty() {
        normalize_distinct_floats(arg, element_field.data_type())
    } else {
        arg
    };

    let (extra_filter, agg_ignore_nulls) = if ignore_nulls {
        (Some(arg.clone().is_not_null()), false)
    } else {
        (None, false)
    };

    let agg = FunctionExpr::aggregate_udf_with_filter(
        Arc::new(AggregateUDF::from(ArrayAgg::default())),
        vec![arg],
        true,
        agg_ignore_nulls,
        extra_filter,
    );
    coalesce_to_empty_array(agg, element_field.as_ref())
}

fn array_agg_compacted(input: AggFunctionInput) -> PlanResult<FunctionExpr> {
    let ctx = input.function_context.type_ctx;
    let ignore_nulls = input.ignore_nulls.unwrap_or(true);
    let arg = input.arguments.one()?;
    let element_field = arg.infer_field(ctx)?;
    let arg = if input.distinct && input.order_by_args.is_empty() {
        normalize_distinct_floats(arg, element_field.data_type())
    } else {
        arg
    };

    let (extra_filter, agg_ignore_nulls) = if input.distinct && ignore_nulls {
        (Some(arg.clone().is_not_null()), false)
    } else {
        (None, ignore_nulls)
    };

    let agg = FunctionExpr::aggregate_udf_with_filter(
        Arc::new(AggregateUDF::from(ArrayAgg::default())),
        vec![arg],
        input.distinct,
        agg_ignore_nulls,
        extra_filter,
    );
    coalesce_to_empty_array(agg, element_field.as_ref())
}

fn listagg(input: AggFunctionInput) -> PlanResult<FunctionExpr> {
    let ctx = input.function_context.type_ctx;
    let (agg_col, other_args) = input.arguments.at_least_one()?;
    let agg_col_type = agg_col.data_type(ctx)?;
    if agg_col_type == DataType::Null {
        return Ok(lit(ScalarValue::Null));
    }
    let delim = other_args.first().cloned().unwrap_or_else(|| lit(""));

    let agg = FunctionExpr::aggregate_udf(
        Arc::new(AggregateUDF::from(ArrayAgg::default())),
        vec![agg_col],
        input.distinct,
        true,
    );

    let delim = cast(delim, DataType::Utf8);
    let delim = if delim.nullable(ctx)? {
        call_udf(ScalarUDF::from(CoalesceFunc::new()), vec![delim, lit("")])
    } else {
        delim
    };
    let string_agg = udf_fn::array_to_string(
        cast(
            agg,
            DataType::List(Arc::new(Field::new(
                SAIL_LIST_FIELD_NAME,
                DataType::Utf8,
                true,
            ))),
        ),
        delim,
        None,
    );

    let casted_agg = match agg_col_type {
        DataType::Binary | DataType::BinaryView => cast(string_agg, DataType::Binary),
        DataType::LargeBinary => cast(string_agg, DataType::LargeBinary),
        _ => string_agg,
    };

    when(casted_agg.clone().is_not_null(), casted_agg)
        .when(lit(true), lit(ScalarValue::Null))
        .end()
}

fn histogram_numeric(input: AggFunctionInput) -> PlanResult<FunctionExpr> {
    Ok(FunctionExpr::aggregate_udf(
        Arc::new(AggregateUDF::from(HistogramNumeric::new())),
        input.arguments,
        input.distinct,
        input.ignore_nulls.unwrap_or(false),
    ))
}

fn median(input: AggFunctionInput) -> PlanResult<FunctionExpr> {
    let mut args = input.arguments;
    args.push(lit(0.5_f64));
    Ok(FunctionExpr::aggregate_udf(
        Arc::new(AggregateUDF::from(Percentile::new())),
        args,
        input.distinct,
        input.ignore_nulls.unwrap_or(false),
    ))
}

fn percentile_exact(input: AggFunctionInput) -> PlanResult<FunctionExpr> {
    Ok(FunctionExpr::aggregate_udf(
        Arc::new(AggregateUDF::from(Percentile::new())),
        input.arguments,
        input.distinct,
        input.ignore_nulls.unwrap_or(false),
    ))
}

fn approx_count_distinct(input: AggFunctionInput) -> PlanResult<FunctionExpr> {
    Ok(cast(
        FunctionExpr::aggregate_udf(
            approx_distinct::approx_distinct_udaf(),
            input.arguments,
            input.distinct,
            input.ignore_nulls.unwrap_or(false),
        ),
        DataType::Int64,
    ))
}

fn hll_sketch_agg(input: AggFunctionInput) -> PlanResult<FunctionExpr> {
    let args = hll_args_with_default_lg(input.arguments, "hll_sketch_agg")?;
    Ok(FunctionExpr::aggregate_udf(
        Arc::new(AggregateUDF::from(HllSketchAgg::new())),
        args,
        input.distinct,
        input.ignore_nulls.unwrap_or(false),
    ))
}

fn hll_union_agg(input: AggFunctionInput) -> PlanResult<FunctionExpr> {
    let args = hll_union_args_with_default_allow_different_lg(input.arguments)?;
    Ok(FunctionExpr::aggregate_udf(
        Arc::new(AggregateUDF::from(HllUnionAgg::new())),
        args,
        input.distinct,
        input.ignore_nulls.unwrap_or(false),
    ))
}

fn count_min_sketch(input: AggFunctionInput) -> PlanResult<FunctionExpr> {
    let args = count_min_sketch_args(input.arguments)?;
    Ok(FunctionExpr::aggregate_udf(
        Arc::new(AggregateUDF::from(CountMinSketch::new())),
        args,
        input.distinct,
        input.ignore_nulls.unwrap_or(false),
    ))
}

fn theta_sketch_agg(input: AggFunctionInput) -> PlanResult<FunctionExpr> {
    let args = theta_args_with_default_lg(input.arguments, "theta_sketch_agg")?;
    Ok(FunctionExpr::aggregate_udf(
        Arc::new(AggregateUDF::from(ThetaSketchAgg::new())),
        args,
        input.distinct,
        input.ignore_nulls.unwrap_or(false),
    ))
}

fn theta_union_agg(input: AggFunctionInput) -> PlanResult<FunctionExpr> {
    let args = theta_args_with_default_lg(input.arguments, "theta_union_agg")?;
    Ok(FunctionExpr::aggregate_udf(
        Arc::new(AggregateUDF::from(ThetaUnionAgg::new())),
        args,
        input.distinct,
        input.ignore_nulls.unwrap_or(false),
    ))
}

fn list_built_in_aggregate_functions() -> Vec<(&'static str, AggFunction)> {
    use crate::catalog::common::AggFunctionBuilder as F;

    vec![
        ("any", F::default(bool_and_or::bool_or_udaf)),
        ("any_value", F::custom(first_value)),
        ("approx_count_distinct", F::custom(approx_count_distinct)),
        (
            "approx_percentile",
            F::default(|| Arc::new(AggregateUDF::from(ApproxPercentileCont::new()))),
        ),
        ("approx_top_k", F::unknown("approx_top_k")),
        (
            "approx_top_k_accumulate",
            F::unknown("approx_top_k_accumulate"),
        ),
        ("approx_top_k_combine", F::unknown("approx_top_k_combine")),
        ("array_agg", F::custom(array_agg_compacted)),
        ("avg", F::custom(avg)),
        ("bit_and", F::default(bit_and_or_xor::bit_and_udaf)),
        ("bit_or", F::default(bit_and_or_xor::bit_or_udaf)),
        ("bit_xor", F::default(bit_and_or_xor::bit_xor_udaf)),
        (
            "bitmap_and_agg",
            F::default(|| Arc::new(AggregateUDF::from(BitmapAndAgg::new()))),
        ),
        (
            "bitmap_construct_agg",
            F::default(|| Arc::new(AggregateUDF::from(BitmapConstructAgg::new()))),
        ),
        (
            "bitmap_or_agg",
            F::default(|| Arc::new(AggregateUDF::from(BitmapOrAgg::new()))),
        ),
        ("bool_and", F::default(bool_and_or::bool_and_udaf)),
        ("bool_or", F::default(bool_and_or::bool_or_udaf)),
        ("collect_list", F::custom(array_agg_compacted)),
        ("collect_set", F::custom(collect_set)),
        ("collect_union", F::unknown("collect_union")),
        ("corr", F::default(correlation::corr_udaf)),
        ("count", F::custom(count)),
        ("count_if", F::custom(count_if)),
        ("count_min_sketch", F::custom(count_min_sketch)),
        ("covar_pop", F::default(covariance::covar_pop_udaf)),
        ("covar_samp", F::default(covariance::covar_samp_udaf)),
        ("every", F::default(bool_and_or::bool_and_udaf)),
        ("first", F::custom(first_value)),
        ("first_value", F::custom(first_value)),
        ("grouping", F::default(grouping::grouping_udaf)),
        ("grouping_id", F::custom(grouping_id)),
        ("histogram_numeric", F::custom(histogram_numeric)),
        ("hll_sketch_agg", F::custom(hll_sketch_agg)),
        ("hll_union_agg", F::custom(hll_union_agg)),
        ("kll_merge_agg_bigint", F::unknown("kll_merge_agg_bigint")),
        ("kll_merge_agg_double", F::unknown("kll_merge_agg_double")),
        ("kll_merge_agg_float", F::unknown("kll_merge_agg_float")),
        ("kll_sketch_agg_bigint", F::unknown("kll_sketch_agg_bigint")),
        ("kll_sketch_agg_double", F::unknown("kll_sketch_agg_double")),
        ("kll_sketch_agg_float", F::unknown("kll_sketch_agg_float")),
        (
            "theta_intersection_agg",
            F::default(|| Arc::new(AggregateUDF::from(ThetaIntersectionAgg::new()))),
        ),
        ("theta_sketch_agg", F::custom(theta_sketch_agg)),
        ("theta_union_agg", F::custom(theta_union_agg)),
        ("kurtosis", F::custom(kurtosis)),
        ("last", F::custom(last_value)),
        ("last_value", F::custom(last_value)),
        ("listagg", F::custom(listagg)),
        ("max", F::custom(max_value)),
        ("max_by", F::custom(max_by)),
        ("mean", F::default(average::avg_udaf)),
        ("measure", F::unknown("measure")),
        ("median", F::custom(median)),
        ("min", F::custom(min_value)),
        ("min_by", F::custom(min_by)),
        ("mode", F::custom(mode)),
        ("percentile", F::custom(percentile_exact)),
        (
            "percentile_approx",
            F::default(|| Arc::new(AggregateUDF::from(ApproxPercentileCont::new()))),
        ),
        ("percentile_cont", F::custom(percentile_cont)),
        ("percentile_disc", F::custom(percentile_disc)),
        ("product", F::custom(product)),
        (
            "regr_avgx",
            F::default(|| Arc::new(AggregateUDF::from(Regr::new(RegrType::AvgX, "regr_avgx")))),
        ),
        (
            "regr_avgy",
            F::default(|| Arc::new(AggregateUDF::from(Regr::new(RegrType::AvgY, "regr_avgy")))),
        ),
        (
            "regr_count",
            F::default(|| Arc::new(AggregateUDF::from(Regr::new(RegrType::Count, "regr_count")))),
        ),
        (
            "regr_intercept",
            F::default(|| {
                Arc::new(AggregateUDF::from(Regr::new(
                    RegrType::Intercept,
                    "regr_intercept",
                )))
            }),
        ),
        (
            "regr_r2",
            F::default(|| Arc::new(AggregateUDF::from(Regr::new(RegrType::R2, "regr_r2")))),
        ),
        (
            "regr_slope",
            F::default(|| Arc::new(AggregateUDF::from(Regr::new(RegrType::Slope, "regr_slope")))),
        ),
        (
            "regr_sxx",
            F::default(|| Arc::new(AggregateUDF::from(Regr::new(RegrType::Sxx, "regr_sxx")))),
        ),
        (
            "regr_sxy",
            F::default(|| Arc::new(AggregateUDF::from(Regr::new(RegrType::Sxy, "regr_sxy")))),
        ),
        (
            "regr_syy",
            F::default(|| Arc::new(AggregateUDF::from(Regr::new(RegrType::Syy, "regr_syy")))),
        ),
        ("schema_of_variant_agg", F::custom(schema_of_variant_agg)),
        ("skewness", F::custom(skewness)),
        ("some", F::default(bool_and_or::bool_or_udaf)),
        ("std", F::default(stddev::stddev_udaf)),
        ("stddev", F::default(stddev::stddev_udaf)),
        ("stddev_pop", F::default(stddev::stddev_pop_udaf)),
        ("stddev_samp", F::default(stddev::stddev_udaf)),
        ("string_agg", F::custom(listagg)),
        ("sum", F::custom(spark_sum)),
        (
            "tuple_intersection_agg_double",
            F::unknown("tuple_intersection_agg_double"),
        ),
        (
            "tuple_intersection_agg_integer",
            F::unknown("tuple_intersection_agg_integer"),
        ),
        (
            "tuple_sketch_agg_double",
            F::unknown("tuple_sketch_agg_double"),
        ),
        (
            "tuple_sketch_agg_integer",
            F::unknown("tuple_sketch_agg_integer"),
        ),
        (
            "tuple_union_agg_double",
            F::unknown("tuple_union_agg_double"),
        ),
        (
            "tuple_union_agg_integer",
            F::unknown("tuple_union_agg_integer"),
        ),
        ("try_avg", F::custom(try_avg)),
        ("try_sum", F::custom(try_sum)),
        ("var_pop", F::default(variance::var_pop_udaf)),
        ("var_samp", F::default(variance::var_samp_udaf)),
        ("variance", F::default(variance::var_samp_udaf)),
        (
            "vector_avg",
            F::custom(|input| vector_aggregate(input, VectorAvg::new().into())),
        ),
        (
            "vector_sum",
            F::custom(|input| vector_aggregate(input, VectorSum::new().into())),
        ),
    ]
}

pub(crate) fn get_built_in_aggregate_function(name: &str) -> PlanResult<AggFunction> {
    Ok(BUILT_IN_AGGREGATE_FUNCTIONS
        .get(name)
        .ok_or_else(|| PlanError::unsupported(format!("unknown aggregate function: {name}")))?
        .clone())
}

pub(super) fn is_built_in_aggregate_function(name: &str) -> bool {
    BUILT_IN_AGGREGATE_FUNCTIONS.contains_key(name)
}

pub(crate) fn list_built_in_aggregate_function_names() -> impl Iterator<Item = &'static str> {
    BUILT_IN_AGGREGATE_FUNCTIONS.keys().copied()
}
