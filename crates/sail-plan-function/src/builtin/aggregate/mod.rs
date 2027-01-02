// SPDX-License-Identifier: Apache-2.0

mod collection;
mod numeric;
mod sketch;

use std::collections::HashMap;
use std::sync::Arc;

use datafusion::functions_aggregate::{correlation, covariance, grouping, stddev, variance};
use datafusion_expr::AggregateUDF;
use lazy_static::lazy_static;
use sail_function::aggregate::approx_percentile::ApproxPercentileCont;
use sail_function::aggregate::bitmap_and_agg::BitmapAndAgg;
use sail_function::aggregate::bitmap_construct_agg::BitmapConstructAgg;
use sail_function::aggregate::bitmap_or_agg::BitmapOrAgg;
use sail_function::aggregate::regr::{Regr, RegrType};
use sail_function::aggregate::theta_sketch::ThetaIntersectionAgg;
use sail_function::aggregate::vector_avg::VectorAvg;
use sail_function::aggregate::vector_sum::VectorSum;
use sail_function::aggregate::{average, bit_and_or_xor, bool_and_or};

use crate::builtin::aggregate::collection::{
    array_agg_compacted, collect_set, first_value, grouping_id, last_value, listagg, max_by,
    min_by, mode, schema_of_variant_agg,
};
pub(super) use crate::builtin::aggregate::numeric::coerce_string_sum_arguments;
use crate::builtin::aggregate::numeric::{
    avg, count, count_if, histogram_numeric, kurtosis, max_value, median, min_value,
    percentile_cont, percentile_disc, percentile_exact, product, skewness, spark_sum, try_avg,
    try_sum, vector_aggregate,
};
use crate::builtin::aggregate::sketch::{
    approx_count_distinct, count_min_sketch, hll_sketch_agg, hll_union_agg, theta_sketch_agg,
    theta_union_agg,
};
use crate::builtin::common::AggFunction;
use crate::error::{PlanFunctionError, PlanFunctionResult};

lazy_static! {
    static ref BUILT_IN_AGGREGATE_FUNCTIONS: HashMap<&'static str, AggFunction> =
        HashMap::from_iter(list_built_in_aggregate_functions());
}

pub(crate) fn require_built_in_aggregate_function(name: &str) -> PlanFunctionResult<AggFunction> {
    Ok(BUILT_IN_AGGREGATE_FUNCTIONS
        .get(name)
        .ok_or_else(|| {
            PlanFunctionError::unsupported(format!("unknown aggregate function: {name}"))
        })?
        .clone())
}

pub(super) fn is_built_in_aggregate_function(name: &str) -> bool {
    BUILT_IN_AGGREGATE_FUNCTIONS.contains_key(name)
}

pub(crate) fn list_built_in_aggregate_function_names() -> impl Iterator<Item = &'static str> {
    BUILT_IN_AGGREGATE_FUNCTIONS.keys().copied()
}

fn list_built_in_aggregate_functions() -> Vec<(&'static str, AggFunction)> {
    use crate::builtin::common::AggFunctionBuilder as F;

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
