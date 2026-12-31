// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use arrow::datatypes::DataType;
use datafusion::functions_aggregate::approx_distinct;
use datafusion_expr::AggregateUDF;
use sail_function::aggregate::count_min_sketch::CountMinSketch;
use sail_function::aggregate::hll_sketch::{HllSketchAgg, HllUnionAgg};
use sail_function::aggregate::theta_sketch::{ThetaSketchAgg, ThetaUnionAgg};

use crate::builtin::common::{
    AggFunctionInput, count_min_sketch_args, hll_args_with_default_lg,
    hll_union_args_with_default_allow_different_lg, theta_args_with_default_lg,
};
use crate::error::PlanFunctionResult;
use crate::kernel::{AggregatePlan, cast};

pub(super) fn approx_count_distinct(input: AggFunctionInput) -> PlanFunctionResult<AggregatePlan> {
    let plan = AggregatePlan::udf(
        approx_distinct::approx_distinct_udaf(),
        input.arguments,
        input.distinct,
        input.ignore_nulls.unwrap_or(false),
    )?;
    plan.with_post(|slot| Ok(cast(slot, DataType::Int64)))
}

pub(super) fn hll_sketch_agg(input: AggFunctionInput) -> PlanFunctionResult<AggregatePlan> {
    let args = hll_args_with_default_lg(input.arguments, "hll_sketch_agg")?;
    AggregatePlan::udf(
        Arc::new(AggregateUDF::from(HllSketchAgg::new())),
        args,
        input.distinct,
        input.ignore_nulls.unwrap_or(false),
    )
}

pub(super) fn hll_union_agg(input: AggFunctionInput) -> PlanFunctionResult<AggregatePlan> {
    let args = hll_union_args_with_default_allow_different_lg(input.arguments)?;
    AggregatePlan::udf(
        Arc::new(AggregateUDF::from(HllUnionAgg::new())),
        args,
        input.distinct,
        input.ignore_nulls.unwrap_or(false),
    )
}

pub(super) fn count_min_sketch(input: AggFunctionInput) -> PlanFunctionResult<AggregatePlan> {
    let args = count_min_sketch_args(input.arguments)?;
    AggregatePlan::udf(
        Arc::new(AggregateUDF::from(CountMinSketch::new())),
        args,
        input.distinct,
        input.ignore_nulls.unwrap_or(false),
    )
}

pub(super) fn theta_sketch_agg(input: AggFunctionInput) -> PlanFunctionResult<AggregatePlan> {
    let args = theta_args_with_default_lg(input.arguments, "theta_sketch_agg")?;
    AggregatePlan::udf(
        Arc::new(AggregateUDF::from(ThetaSketchAgg::new())),
        args,
        input.distinct,
        input.ignore_nulls.unwrap_or(false),
    )
}

pub(super) fn theta_union_agg(input: AggFunctionInput) -> PlanFunctionResult<AggregatePlan> {
    let args = theta_args_with_default_lg(input.arguments, "theta_union_agg")?;
    AggregatePlan::udf(
        Arc::new(AggregateUDF::from(ThetaUnionAgg::new())),
        args,
        input.distinct,
        input.ignore_nulls.unwrap_or(false),
    )
}
