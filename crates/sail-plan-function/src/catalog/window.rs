// SPDX-License-Identifier: Apache-2.0

use std::collections::HashMap;
use std::sync::Arc;

use arrow::datatypes::{DataType, Field};
use datafusion::functions_aggregate::{
    approx_distinct, correlation, count, covariance, grouping, median, stddev, sum, variance,
};
use datafusion::functions_window::cume_dist::cume_dist_udwf;
use datafusion::functions_window::lead_lag::{lag_udwf, lead_udwf};
use datafusion::functions_window::nth_value::nth_value_udwf;
use datafusion::functions_window::rank::{dense_rank_udwf, percent_rank_udwf, rank_udwf};
use datafusion::functions_window::row_number::row_number_udwf;
use datafusion_common::ScalarValue;
use datafusion_expr::{AggregateUDF, ScalarUDF, WindowFunctionDefinition};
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
use sail_function::aggregate::histogram_numeric::HistogramNumeric;
use sail_function::aggregate::hll_sketch::{HllSketchAgg, HllUnionAgg};
use sail_function::aggregate::kurtosis::Kurtosis;
use sail_function::aggregate::max_min_by::{MaxBy, MinBy};
use sail_function::aggregate::mode::Mode;
use sail_function::aggregate::percentile::Percentile;
use sail_function::aggregate::product::Product;
use sail_function::aggregate::regr::{Regr, RegrType};
use sail_function::aggregate::skewness::SkewnessFunc;
use sail_function::aggregate::theta_sketch::{ThetaIntersectionAgg, ThetaSketchAgg, ThetaUnionAgg};
use sail_function::aggregate::try_avg::TryAvg;
use sail_function::aggregate::vector_avg::VectorAvg;
use sail_function::aggregate::vector_sum::VectorSum;
use sail_function::aggregate::{average, bit_and_or_xor, bool_and_or};
use sail_function::scalar::conditional::coalesce::CoalesceFunc;
use sail_function::window::{spark_first_value_udwf, spark_last_value_udwf, spark_ntile_udwf};

use crate::catalog::aggregate::coerce_string_sum_arguments;
use crate::catalog::common::{
    WinFunction, WinFunctionInput, coalesce_to_empty_array, count_min_sketch_args,
    get_arguments_and_ignore_nulls, hll_args_with_default_lg,
    hll_union_args_with_default_allow_different_lg, normalize_distinct_floats,
    theta_args_with_default_lg,
};
use crate::catalog::error::{PlanError, PlanResult};
use crate::expr::{FunctionExpr, call_udf, cast, lit, udf_fn, when};

lazy_static! {
    static ref BUILT_IN_WINDOW_FUNCTIONS: HashMap<&'static str, WinFunction> =
        HashMap::from_iter(list_built_in_window_functions());
}

fn nth_value(input: WinFunctionInput) -> PlanResult<FunctionExpr> {
    let WinFunctionInput {
        mut arguments,
        ignore_nulls,
        distinct,
        function_context,
    } = input;
    let ctx = function_context.type_ctx;
    let ignore_nulls = if arguments.len() == 3 {
        arguments
            .pop()
            .map(|e| match e.as_literal(ctx) {
                Some(ScalarValue::Boolean(value)) => Ok(*value),
                _ => Err(PlanError::InvalidArgument(
                    "nth_value third argument should be boolean scalar".to_string(),
                )),
            })
            .transpose()?
            .flatten()
            .unwrap_or(false)
    } else {
        ignore_nulls.unwrap_or(false)
    };
    Ok(FunctionExpr::window_udf(
        WindowFunctionDefinition::WindowUDF(nth_value_udwf()),
        arguments,
        distinct,
        ignore_nulls,
    ))
}

fn avg(input: WinFunctionInput) -> PlanResult<FunctionExpr> {
    let ctx = input.function_context.type_ctx;
    let (args, ignore_nulls) =
        get_arguments_and_ignore_nulls(input.arguments, input.ignore_nulls, ctx)?;
    if args.first().map(|arg| arg.data_type(ctx)).transpose()? == Some(DataType::Null) {
        return Ok(lit(ScalarValue::Null));
    }
    Ok(FunctionExpr::window_udf(
        WindowFunctionDefinition::AggregateUDF(average::avg_udaf()),
        args,
        input.distinct,
        ignore_nulls,
    ))
}

fn spark_sum(input: WinFunctionInput) -> PlanResult<FunctionExpr> {
    let arguments = coerce_string_sum_arguments(
        input.arguments,
        input.function_context.type_ctx,
        input.function_context.plan_config.ansi_mode,
    )?;
    Ok(FunctionExpr::window_udf(
        WindowFunctionDefinition::AggregateUDF(sum::sum_udaf()),
        arguments,
        input.distinct,
        input.ignore_nulls.unwrap_or(false),
    ))
}

fn vector_sum(input: WinFunctionInput) -> PlanResult<FunctionExpr> {
    if input.distinct {
        return Err(PlanError::unsupported(
            "DISTINCT window functions are not supported: vector_sum",
        ));
    }
    Ok(FunctionExpr::window_udf(
        WindowFunctionDefinition::AggregateUDF(Arc::new(AggregateUDF::from(VectorSum::new()))),
        input.arguments,
        false,
        input.ignore_nulls.unwrap_or(false),
    ))
}

fn first_value(input: WinFunctionInput) -> PlanResult<FunctionExpr> {
    let (args, ignore_nulls) = get_arguments_and_ignore_nulls(
        input.arguments,
        input.ignore_nulls,
        input.function_context.type_ctx,
    )?;
    let fun = WindowFunctionDefinition::WindowUDF(spark_first_value_udwf(ignore_nulls));
    Ok(FunctionExpr::window_udf(
        fun,
        args,
        input.distinct,
        ignore_nulls,
    ))
}

fn last_value(input: WinFunctionInput) -> PlanResult<FunctionExpr> {
    let (args, ignore_nulls) = get_arguments_and_ignore_nulls(
        input.arguments,
        input.ignore_nulls,
        input.function_context.type_ctx,
    )?;
    let fun = WindowFunctionDefinition::WindowUDF(spark_last_value_udwf(ignore_nulls));
    Ok(FunctionExpr::window_udf(
        fun,
        args,
        input.distinct,
        ignore_nulls,
    ))
}

fn kurtosis(input: WinFunctionInput) -> PlanResult<FunctionExpr> {
    let args = input
        .arguments
        .into_iter()
        .map(|arg| cast(arg, DataType::Float64))
        .collect();
    Ok(FunctionExpr::window_udf(
        WindowFunctionDefinition::AggregateUDF(Arc::new(AggregateUDF::from(Kurtosis::new()))),
        args,
        input.distinct,
        input.ignore_nulls.unwrap_or(false),
    ))
}

fn product(input: WinFunctionInput) -> PlanResult<FunctionExpr> {
    let args = input
        .arguments
        .into_iter()
        .map(|arg| cast(arg, DataType::Float64))
        .collect();
    Ok(FunctionExpr::window_udf(
        WindowFunctionDefinition::AggregateUDF(Arc::new(AggregateUDF::from(Product::new()))),
        args,
        input.distinct,
        input.ignore_nulls.unwrap_or(false),
    ))
}

fn skewness(input: WinFunctionInput) -> PlanResult<FunctionExpr> {
    let args = input
        .arguments
        .into_iter()
        .map(|arg| cast(arg, DataType::Float64))
        .collect();
    Ok(FunctionExpr::window_udf(
        WindowFunctionDefinition::AggregateUDF(Arc::new(AggregateUDF::from(SkewnessFunc::new()))),
        args,
        input.distinct,
        input.ignore_nulls.unwrap_or(false),
    ))
}

fn hll_sketch_agg(input: WinFunctionInput) -> PlanResult<FunctionExpr> {
    let args = hll_args_with_default_lg(input.arguments, "hll_sketch_agg")?;
    Ok(FunctionExpr::window_udf(
        WindowFunctionDefinition::AggregateUDF(Arc::new(AggregateUDF::from(HllSketchAgg::new()))),
        args,
        input.distinct,
        input.ignore_nulls.unwrap_or(false),
    ))
}

fn hll_union_agg(input: WinFunctionInput) -> PlanResult<FunctionExpr> {
    let args = hll_union_args_with_default_allow_different_lg(input.arguments)?;
    Ok(FunctionExpr::window_udf(
        WindowFunctionDefinition::AggregateUDF(Arc::new(AggregateUDF::from(HllUnionAgg::new()))),
        args,
        input.distinct,
        input.ignore_nulls.unwrap_or(false),
    ))
}

fn count_min_sketch(input: WinFunctionInput) -> PlanResult<FunctionExpr> {
    let args = count_min_sketch_args(input.arguments)?;
    Ok(FunctionExpr::window_udf(
        WindowFunctionDefinition::AggregateUDF(Arc::new(AggregateUDF::from(CountMinSketch::new()))),
        args,
        input.distinct,
        input.ignore_nulls.unwrap_or(false),
    ))
}

fn theta_sketch_agg(input: WinFunctionInput) -> PlanResult<FunctionExpr> {
    let args = theta_args_with_default_lg(input.arguments, "theta_sketch_agg")?;
    Ok(FunctionExpr::window_udf(
        WindowFunctionDefinition::AggregateUDF(Arc::new(AggregateUDF::from(ThetaSketchAgg::new()))),
        args,
        input.distinct,
        input.ignore_nulls.unwrap_or(false),
    ))
}

fn theta_union_agg(input: WinFunctionInput) -> PlanResult<FunctionExpr> {
    let args = theta_args_with_default_lg(input.arguments, "theta_union_agg")?;
    Ok(FunctionExpr::window_udf(
        WindowFunctionDefinition::AggregateUDF(Arc::new(AggregateUDF::from(ThetaUnionAgg::new()))),
        args,
        input.distinct,
        input.ignore_nulls.unwrap_or(false),
    ))
}

fn count(input: WinFunctionInput) -> PlanResult<FunctionExpr> {
    Ok(FunctionExpr::window_udf(
        WindowFunctionDefinition::AggregateUDF(count::count_udaf()),
        input.arguments,
        input.distinct,
        input.ignore_nulls.unwrap_or(false),
    ))
}

fn count_if(input: WinFunctionInput) -> PlanResult<FunctionExpr> {
    let predicate = input
        .arguments
        .one()
        .map_err(|_| PlanError::invalid("`count_if` requires 1 argument"))?;
    let arg = when(predicate, lit(0)).otherwise(lit(ScalarValue::Int32(None)))?;
    Ok(FunctionExpr::window_udf(
        WindowFunctionDefinition::AggregateUDF(count::count_udaf()),
        vec![arg],
        input.distinct,
        input.ignore_nulls.unwrap_or(false),
    ))
}

fn collect_set(input: WinFunctionInput) -> PlanResult<FunctionExpr> {
    let ctx = input.function_context.type_ctx;
    let arg = input.arguments.one()?;
    let element_field = arg.infer_field(ctx)?;
    let arg = normalize_distinct_floats(arg, element_field.data_type());
    let ignore_nulls = input.ignore_nulls.unwrap_or(true);
    let agg = FunctionExpr::window_udf(
        WindowFunctionDefinition::AggregateUDF(Arc::new(AggregateUDF::from(ArrayAgg::default()))),
        vec![arg],
        true,
        ignore_nulls,
    );
    coalesce_to_empty_array(agg, element_field.as_ref())
}

fn array_agg_compacted(input: WinFunctionInput) -> PlanResult<FunctionExpr> {
    let ctx = input.function_context.type_ctx;
    let arg = input.arguments.one()?;
    let element_field = arg.infer_field(ctx)?;
    let arg = if input.distinct {
        normalize_distinct_floats(arg, element_field.data_type())
    } else {
        arg
    };
    let ignore_nulls = input.ignore_nulls.unwrap_or(true);
    let agg = FunctionExpr::window_udf(
        WindowFunctionDefinition::AggregateUDF(Arc::new(AggregateUDF::from(ArrayAgg::default()))),
        vec![arg],
        input.distinct,
        ignore_nulls,
    );
    coalesce_to_empty_array(agg, element_field.as_ref())
}

fn listagg(input: WinFunctionInput) -> PlanResult<FunctionExpr> {
    let ctx = input.function_context.type_ctx;
    let (agg_col, other_args) = input.arguments.at_least_one()?;
    let agg_col_type = agg_col.data_type(ctx)?;
    if agg_col_type == DataType::Null {
        return Ok(lit(ScalarValue::Null));
    }
    let delim = other_args.first().cloned().unwrap_or_else(|| lit(""));

    let agg = FunctionExpr::window_udf(
        WindowFunctionDefinition::AggregateUDF(Arc::new(AggregateUDF::from(ArrayAgg::default()))),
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

fn median(input: WinFunctionInput) -> PlanResult<FunctionExpr> {
    Ok(cast(
        FunctionExpr::window_udf(
            WindowFunctionDefinition::AggregateUDF(median::median_udaf()),
            input.arguments,
            input.distinct,
            input.ignore_nulls.unwrap_or(false),
        ),
        DataType::Float64,
    ))
}

fn percentile_exact_agg(input: WinFunctionInput) -> PlanResult<FunctionExpr> {
    Ok(FunctionExpr::window_udf(
        WindowFunctionDefinition::AggregateUDF(Arc::new(AggregateUDF::from(Percentile::new()))),
        input.arguments,
        input.distinct,
        input.ignore_nulls.unwrap_or(false),
    ))
}

fn approx_count_distinct(input: WinFunctionInput) -> PlanResult<FunctionExpr> {
    Ok(cast(
        FunctionExpr::window_udf(
            WindowFunctionDefinition::AggregateUDF(approx_distinct::approx_distinct_udaf()),
            input.arguments,
            input.distinct,
            input.ignore_nulls.unwrap_or(false),
        ),
        DataType::Int64,
    ))
}

fn list_built_in_window_functions() -> Vec<(&'static str, WinFunction)> {
    use crate::catalog::common::WinFunctionBuilder as F;
    vec![
        ("counter_diff", F::unknown("counter_diff")),
        ("cume_dist", F::window(cume_dist_udwf)),
        ("dense_rank", F::window(dense_rank_udwf)),
        ("lag", F::window(lag_udwf)),
        ("lead", F::window(lead_udwf)),
        ("nth_value", F::custom(nth_value)),
        ("ntile", F::window(spark_ntile_udwf)),
        ("rank", F::window(rank_udwf)),
        ("row_number", F::window(row_number_udwf)),
        ("percent_rank", F::window(percent_rank_udwf)),
        ("any", F::aggregate(bool_and_or::bool_or_udaf)),
        ("any_value", F::custom(first_value)),
        ("approx_count_distinct", F::custom(approx_count_distinct)),
        (
            "approx_percentile",
            F::aggregate(|| Arc::new(AggregateUDF::from(ApproxPercentileCont::new()))),
        ),
        ("array_agg", F::custom(array_agg_compacted)),
        ("array_join", F::custom(listagg)),
        ("avg", F::custom(avg)),
        ("bit_and", F::aggregate(bit_and_or_xor::bit_and_udaf)),
        ("bit_or", F::aggregate(bit_and_or_xor::bit_or_udaf)),
        ("bit_xor", F::aggregate(bit_and_or_xor::bit_xor_udaf)),
        (
            "bitmap_and_agg",
            F::aggregate(|| Arc::new(AggregateUDF::from(BitmapAndAgg::new()))),
        ),
        (
            "bitmap_construct_agg",
            F::aggregate(|| Arc::new(AggregateUDF::from(BitmapConstructAgg::new()))),
        ),
        (
            "bitmap_or_agg",
            F::aggregate(|| Arc::new(AggregateUDF::from(BitmapOrAgg::new()))),
        ),
        ("bool_and", F::aggregate(bool_and_or::bool_and_udaf)),
        ("bool_or", F::aggregate(bool_and_or::bool_or_udaf)),
        ("collect_list", F::custom(array_agg_compacted)),
        ("collect_set", F::custom(collect_set)),
        ("corr", F::aggregate(correlation::corr_udaf)),
        ("count", F::custom(count)),
        ("count_if", F::custom(count_if)),
        ("count_min_sketch", F::custom(count_min_sketch)),
        ("covar_pop", F::aggregate(covariance::covar_pop_udaf)),
        ("covar_samp", F::aggregate(covariance::covar_samp_udaf)),
        ("every", F::aggregate(bool_and_or::bool_and_udaf)),
        ("first", F::custom(first_value)),
        ("first_value", F::custom(first_value)),
        ("grouping", F::aggregate(grouping::grouping_udaf)),
        ("grouping_id", F::unknown("grouping_id")),
        (
            "histogram_numeric",
            F::aggregate(|| Arc::new(AggregateUDF::from(HistogramNumeric::new()))),
        ),
        ("hll_sketch_agg", F::custom(hll_sketch_agg)),
        ("hll_union_agg", F::custom(hll_union_agg)),
        (
            "theta_intersection_agg",
            F::aggregate(|| Arc::new(AggregateUDF::from(ThetaIntersectionAgg::new()))),
        ),
        ("theta_sketch_agg", F::custom(theta_sketch_agg)),
        ("theta_union_agg", F::custom(theta_union_agg)),
        ("kurtosis", F::custom(kurtosis)),
        ("last", F::custom(last_value)),
        ("last_value", F::custom(last_value)),
        ("listagg", F::custom(listagg)),
        (
            "max",
            F::aggregate(|| Arc::new(AggregateUDF::from(Max::new()))),
        ),
        (
            "max_by",
            F::aggregate(|| Arc::new(AggregateUDF::from(MaxBy::new()))),
        ),
        ("mean", F::aggregate(average::avg_udaf)),
        ("median", F::custom(median)),
        (
            "min",
            F::aggregate(|| Arc::new(AggregateUDF::from(Min::new()))),
        ),
        (
            "min_by",
            F::aggregate(|| Arc::new(AggregateUDF::from(MinBy::new()))),
        ),
        (
            "mode",
            F::aggregate(|| Arc::new(AggregateUDF::from(Mode::new()))),
        ),
        ("percentile", F::custom(percentile_exact_agg)),
        (
            "percentile_approx",
            F::aggregate(|| Arc::new(AggregateUDF::from(ApproxPercentileCont::new()))),
        ),
        ("percentile_cont", F::unknown("percentile_cont")),
        ("percentile_disc", F::unknown("percentile_disc")),
        ("product", F::custom(product)),
        (
            "regr_avgx",
            F::aggregate(|| Arc::new(AggregateUDF::from(Regr::new(RegrType::AvgX, "regr_avgx")))),
        ),
        (
            "regr_avgy",
            F::aggregate(|| Arc::new(AggregateUDF::from(Regr::new(RegrType::AvgY, "regr_avgy")))),
        ),
        (
            "regr_count",
            F::aggregate(|| Arc::new(AggregateUDF::from(Regr::new(RegrType::Count, "regr_count")))),
        ),
        (
            "regr_intercept",
            F::aggregate(|| {
                Arc::new(AggregateUDF::from(Regr::new(
                    RegrType::Intercept,
                    "regr_intercept",
                )))
            }),
        ),
        (
            "regr_r2",
            F::aggregate(|| Arc::new(AggregateUDF::from(Regr::new(RegrType::R2, "regr_r2")))),
        ),
        (
            "regr_slope",
            F::aggregate(|| Arc::new(AggregateUDF::from(Regr::new(RegrType::Slope, "regr_slope")))),
        ),
        (
            "regr_sxx",
            F::aggregate(|| Arc::new(AggregateUDF::from(Regr::new(RegrType::Sxx, "regr_sxx")))),
        ),
        (
            "regr_sxy",
            F::aggregate(|| Arc::new(AggregateUDF::from(Regr::new(RegrType::Sxy, "regr_sxy")))),
        ),
        (
            "regr_syy",
            F::aggregate(|| Arc::new(AggregateUDF::from(Regr::new(RegrType::Syy, "regr_syy")))),
        ),
        ("skewness", F::custom(skewness)),
        ("some", F::aggregate(bool_and_or::bool_or_udaf)),
        ("std", F::aggregate(stddev::stddev_udaf)),
        ("stddev", F::aggregate(stddev::stddev_udaf)),
        ("stddev_pop", F::aggregate(stddev::stddev_pop_udaf)),
        ("stddev_samp", F::aggregate(stddev::stddev_udaf)),
        ("string_agg", F::custom(listagg)),
        ("sum", F::custom(spark_sum)),
        (
            "try_avg",
            F::aggregate(|| Arc::new(AggregateUDF::from(TryAvg::new()))),
        ),
        (
            "try_sum",
            F::aggregate(|| Arc::new(AggregateUDF::from(SparkTrySum::new()))),
        ),
        ("var_pop", F::aggregate(variance::var_pop_udaf)),
        ("var_samp", F::aggregate(variance::var_samp_udaf)),
        ("variance", F::aggregate(variance::var_samp_udaf)),
        (
            "vector_avg",
            F::aggregate(|| Arc::new(AggregateUDF::from(VectorAvg::new()))),
        ),
        ("vector_sum", F::custom(vector_sum)),
    ]
}

pub(crate) fn get_built_in_window_function(name: &str) -> PlanResult<WinFunction> {
    if let Some(function) = BUILT_IN_WINDOW_FUNCTIONS.get(name) {
        return Ok(function.clone());
    }
    if super::aggregate::is_built_in_aggregate_function(name) {
        return Err(PlanError::todo(format!("window function: {name}")));
    }
    Err(PlanError::unsupported(format!(
        "unknown window function: {name}"
    )))
}

pub(crate) fn list_built_in_window_function_names() -> impl Iterator<Item = &'static str> {
    BUILT_IN_WINDOW_FUNCTIONS.keys().copied()
}
