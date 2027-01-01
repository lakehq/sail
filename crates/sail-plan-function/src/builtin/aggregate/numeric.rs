// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use arrow::datatypes::DataType;
use datafusion::functions_aggregate::{count, percentile_cont, sum};
use datafusion::physical_expr::expressions::{BinaryExpr, Literal};
use datafusion_common::ScalarValue;
use datafusion_common::utils::expr::COUNT_STAR_EXPANSION;
use datafusion_expr::{AggregateUDF, HigherOrderUDF, Operator, ScalarUDF};
use datafusion_spark::function::aggregate::try_sum::SparkTrySum;
use sail_common_datafusion::min_max::min_max_agg::{Max, Min};
use sail_common_datafusion::utils::items::ItemTaker;
use sail_function::aggregate::average;
use sail_function::aggregate::histogram_numeric::HistogramNumeric;
use sail_function::aggregate::kurtosis::Kurtosis;
use sail_function::aggregate::percentile::Percentile;
use sail_function::aggregate::percentile_disc::percentile_disc_udaf;
use sail_function::aggregate::product::Product;
use sail_function::aggregate::skewness::SkewnessFunc;
use sail_function::aggregate::try_avg::TryAvg;
use sail_function::scalar::array::array_transform::ArrayTransform;
use sail_function::scalar::r#struct::struct_from_fields::StructFromFields;

use crate::builtin::common::{AggFunctionInput, extract_arguments_and_ignore_nulls};
use crate::error::{PlanFunctionError, PlanFunctionResult};
use crate::kernel::scalar::BoundExprValue;
use crate::kernel::{
    AggregatePlan, BoundExpr, builtin, call_higher_order, call_udf, case_expr, cast, lambda,
    lambda_var, lit, try_cast, when,
};

pub(crate) fn coerce_string_sum_arguments(
    arguments: Vec<BoundExpr>,
    ansi_mode: bool,
) -> PlanFunctionResult<Vec<BoundExpr>> {
    arguments
        .into_iter()
        .map(|argument| {
            let argument_type = argument.data_type()?;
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

pub(super) fn avg(input: AggFunctionInput) -> PlanFunctionResult<AggregatePlan> {
    let (args, ignore_nulls) =
        extract_arguments_and_ignore_nulls(input.arguments, input.ignore_nulls)?;
    if args.first().map(BoundExpr::data_type).transpose()? == Some(DataType::Null) {
        return AggregatePlan::constant(lit(ScalarValue::Null));
    }
    AggregatePlan::udf(average::avg_udaf(), args, input.distinct, ignore_nulls)
}

pub(super) fn vector_aggregate(
    input: AggFunctionInput,
    func: AggregateUDF,
) -> PlanFunctionResult<AggregatePlan> {
    let mut args = input.arguments;
    if input.distinct && args.len() == 1 {
        args = args
            .into_iter()
            .map(normalize_vector_aggregate_argument)
            .collect::<PlanFunctionResult<_>>()?;
    }
    AggregatePlan::udf(
        Arc::new(func),
        args,
        input.distinct,
        input.ignore_nulls.unwrap_or(false),
    )
}

pub(super) fn spark_sum(input: AggFunctionInput) -> PlanFunctionResult<AggregatePlan> {
    let AggFunctionInput {
        arguments,
        distinct,
        ignore_nulls,
        has_filter,
        order_by_arguments,
        function_context,
    } = input;
    let supports_linear_rewrite =
        !distinct && ignore_nulls.is_none() && !has_filter && order_by_arguments.is_empty();
    let arguments = coerce_string_sum_arguments(arguments, function_context.plan_config.ansi_mode)?;
    let arguments = if supports_linear_rewrite {
        arguments
            .into_iter()
            .map(widen_safe_linear_sum_argument)
            .collect()
    } else {
        arguments
    };

    AggregatePlan::udf(
        sum::sum_udaf(),
        arguments,
        distinct,
        ignore_nulls.unwrap_or(false),
    )
}

pub(super) fn kurtosis(input: AggFunctionInput) -> PlanFunctionResult<AggregatePlan> {
    let args = input
        .arguments
        .into_iter()
        .map(|arg| cast(arg, DataType::Float64))
        .collect();
    AggregatePlan::udf(
        Arc::new(AggregateUDF::from(Kurtosis::new())),
        args,
        input.distinct,
        input.ignore_nulls.unwrap_or(false),
    )
}

pub(super) fn product(input: AggFunctionInput) -> PlanFunctionResult<AggregatePlan> {
    let args = input
        .arguments
        .into_iter()
        .map(|arg| cast(arg, DataType::Float64))
        .collect();
    AggregatePlan::udf(
        Arc::new(AggregateUDF::from(Product::new())),
        args,
        input.distinct,
        input.ignore_nulls.unwrap_or(false),
    )
}

pub(super) fn percentile_cont(input: AggFunctionInput) -> PlanFunctionResult<AggregatePlan> {
    let column = input.order_by_arguments.one()?;
    let percentile = input.arguments.one()?;
    let args = vec![column, percentile];
    AggregatePlan::udf(
        percentile_cont::percentile_cont_udaf(),
        args,
        input.distinct,
        input.ignore_nulls.unwrap_or(false),
    )
}

pub(super) fn percentile_disc(input: AggFunctionInput) -> PlanFunctionResult<AggregatePlan> {
    let column = input.order_by_arguments.one()?;
    let percentile = input.arguments.one()?;
    let args = vec![column, percentile];
    let ansi_mode = input.function_context.plan_config.ansi_mode;
    AggregatePlan::udf(
        percentile_disc_udaf(ansi_mode),
        args,
        input.distinct,
        input.ignore_nulls.unwrap_or(false),
    )
}

pub(super) fn skewness(input: AggFunctionInput) -> PlanFunctionResult<AggregatePlan> {
    let args = input
        .arguments
        .into_iter()
        .map(|arg| cast(arg, DataType::Float64))
        .collect();
    AggregatePlan::udf(
        Arc::new(AggregateUDF::from(SkewnessFunc::new())),
        args,
        input.distinct,
        input.ignore_nulls.unwrap_or(false),
    )
}

pub(super) fn try_sum(input: AggFunctionInput) -> PlanFunctionResult<AggregatePlan> {
    AggregatePlan::udf(
        Arc::new(AggregateUDF::from(SparkTrySum::new())),
        input.arguments,
        input.distinct,
        input.ignore_nulls.unwrap_or(false),
    )
}

pub(super) fn try_avg(input: AggFunctionInput) -> PlanFunctionResult<AggregatePlan> {
    AggregatePlan::udf(
        Arc::new(AggregateUDF::from(TryAvg::new())),
        input.arguments,
        input.distinct,
        input.ignore_nulls.unwrap_or(false),
    )
}

pub(super) fn count(input: AggFunctionInput) -> PlanFunctionResult<AggregatePlan> {
    let AggFunctionInput {
        arguments,
        mut distinct,
        ignore_nulls,
        has_filter: _,
        order_by_arguments,
        function_context,
    } = input;
    let ignore_nulls = ignore_nulls.unwrap_or(false);
    let mut args = arguments;
    if args.is_empty() {
        if function_context
            .plan_config
            .legacy_allow_parameterless_count
        {
            args.push(lit(ScalarValue::Null));
        } else {
            return Err(PlanFunctionError::invalid(
                "The `count` function requires at least one parameter; set \
                 `spark.sql.legacy.allowParameterlessCount` to true to restore the legacy \
                 COUNT() result of zero",
            ));
        }
    }

    if args.iter().all(BoundExpr::is_typed_null_literal) {
        args = vec![lit(ScalarValue::Null)];
        distinct = false;
    }

    if distinct
        && order_by_arguments.is_empty()
        && args
            .iter()
            .all(|a| a.as_literal().is_some_and(|v| !v.is_null()))
    {
        let plan = AggregatePlan::udf(
            count::count_udaf(),
            vec![lit(COUNT_STAR_EXPANSION)],
            false,
            ignore_nulls,
        )?;
        return plan.with_post(|rows| when(rows.gt(lit(0_i64)), lit(1_i64)).otherwise(lit(0_i64)));
    }

    if !distinct {
        let mut nullable_args = Vec::with_capacity(args.len());
        for argument in args {
            if argument.nullable()? {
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
            .map(normalize_nan_and_zero)
            .collect::<PlanFunctionResult<Vec<_>>>()?
    } else {
        args
    };

    let args = if distinct && args.len() > 1 {
        let any_null = args
            .iter()
            .map(|arg| arg.clone().is_null())
            .reduce(|a, b| a.or(b));
        let struct_expression = call_udf(
            ScalarUDF::from(StructFromFields::new(
                (0..args.len()).map(|i| format!("col{i}")).collect(),
            )),
            args,
        );
        match any_null {
            Some(any_null) => vec![case_expr(
                None,
                vec![(any_null, lit(ScalarValue::Null))],
                Some(struct_expression),
            )],
            None => vec![struct_expression],
        }
    } else {
        args
    };

    AggregatePlan::udf(count::count_udaf(), args, distinct, ignore_nulls)
}

pub(super) fn min_value(input: AggFunctionInput) -> PlanFunctionResult<AggregatePlan> {
    duplicate_agnostic_extreme(input, || Arc::new(AggregateUDF::from(Min::new())))
}

pub(super) fn max_value(input: AggFunctionInput) -> PlanFunctionResult<AggregatePlan> {
    duplicate_agnostic_extreme(input, || Arc::new(AggregateUDF::from(Max::new())))
}

pub(super) fn count_if(input: AggFunctionInput) -> PlanFunctionResult<AggregatePlan> {
    let condition = input
        .arguments
        .one()
        .map_err(|_| PlanFunctionError::invalid("`count_if` requires 1 argument"))?;
    AggregatePlan::udf_with_filter(
        count::count_udaf(),
        vec![lit(0)],
        input.distinct,
        input.ignore_nulls.unwrap_or(false),
        Some(condition),
    )
}

pub(super) fn histogram_numeric(input: AggFunctionInput) -> PlanFunctionResult<AggregatePlan> {
    AggregatePlan::udf(
        Arc::new(AggregateUDF::from(HistogramNumeric::new())),
        input.arguments,
        input.distinct,
        input.ignore_nulls.unwrap_or(false),
    )
}

pub(super) fn median(input: AggFunctionInput) -> PlanFunctionResult<AggregatePlan> {
    let mut args = input.arguments;
    args.push(lit(0.5_f64));
    AggregatePlan::udf(
        Arc::new(AggregateUDF::from(Percentile::new())),
        args,
        input.distinct,
        input.ignore_nulls.unwrap_or(false),
    )
}

pub(super) fn percentile_exact(input: AggFunctionInput) -> PlanFunctionResult<AggregatePlan> {
    AggregatePlan::udf(
        Arc::new(AggregateUDF::from(Percentile::new())),
        input.arguments,
        input.distinct,
        input.ignore_nulls.unwrap_or(false),
    )
}

fn normalize_vector_aggregate_argument(arg: BoundExpr) -> PlanFunctionResult<BoundExpr> {
    let field = match arg.data_type()? {
        DataType::List(field) | DataType::LargeList(field)
            if field.data_type() == &DataType::Float32 =>
        {
            field
        }
        _ => return Ok(arg),
    };
    let parameter = "__sail_vector_aggregate_element".to_string();
    let variable = lambda_var(parameter.clone(), Some(field));
    let body = when(builtin::isnan(variable.clone()), lit(f32::NAN))
        .when(variable.clone().eq(lit(0.0f32)), lit(0.0f32))
        .otherwise(variable)?;
    Ok(call_higher_order(
        HigherOrderUDF::new_from_impl(ArrayTransform::new()),
        vec![arg, lambda(vec![parameter], body)],
    ))
}

fn widen_safe_linear_sum_argument(argument: BoundExpr) -> BoundExpr {
    if argument.data_type().ok() != Some(DataType::Int32) {
        return argument;
    }
    let Ok(val) = argument.value_ref() else {
        return argument;
    };
    let Some(bin) = val.expression.downcast_ref::<BinaryExpr>() else {
        return argument;
    };
    if *bin.op() != Operator::Plus {
        return argument;
    }
    let Some(env) = &val.env else {
        return argument;
    };
    let left_lit = bin
        .left()
        .downcast_ref::<Literal>()
        .and_then(|l| match l.value() {
            ScalarValue::Int32(Some(v)) => Some(i64::from(*v)),
            _ => None,
        });
    let right_lit = bin
        .right()
        .downcast_ref::<Literal>()
        .and_then(|l| match l.value() {
            ScalarValue::Int32(Some(v)) => Some(i64::from(*v)),
            _ => None,
        });
    let (value, value_phys, literal_is_left) = match (left_lit, right_lit) {
        (Some(v), None) => (v, Arc::clone(bin.right()), true),
        (None, Some(v)) => (v, Arc::clone(bin.left()), false),
        _ => return argument,
    };
    let Ok(value_field) = value_phys.return_field(env.input_schema.as_ref()) else {
        return argument;
    };
    let Some((minimum, maximum)) = signed_integer_bounds(value_field.data_type()) else {
        return argument;
    };
    if minimum + value < i64::from(i32::MIN) || maximum + value > i64::from(i32::MAX) {
        return argument;
    }

    let widened_literal = lit(ScalarValue::Int64(Some(value)));
    let value_bound = BoundExpr::ok(BoundExprValue {
        expression: value_phys,
        field: value_field,
        constant: None,
        alias: None,
        argument_index: None,
        lambda_parameters: None,
        env: Some(env.clone()),
    });
    let widened_value = cast(value_bound, DataType::Int64);
    if literal_is_left {
        widened_literal + widened_value
    } else {
        widened_value + widened_literal
    }
}

fn signed_integer_bounds(data_type: &DataType) -> Option<(i64, i64)> {
    match data_type {
        DataType::Int8 => Some((i64::from(i8::MIN), i64::from(i8::MAX))),
        DataType::Int16 => Some((i64::from(i16::MIN), i64::from(i16::MAX))),
        DataType::Int32 => Some((i64::from(i32::MIN), i64::from(i32::MAX))),
        _ => None,
    }
}

fn normalize_nan_and_zero(arg: BoundExpr) -> PlanFunctionResult<BoundExpr> {
    let (nan, zero) = match arg.data_type()? {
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
    when(builtin::isnan(arg.clone()), lit(nan))
        .when(arg.clone().eq(lit(zero.clone())), lit(zero))
        .otherwise(arg)
}

fn duplicate_agnostic_extreme(
    input: AggFunctionInput,
    function: fn() -> Arc<AggregateUDF>,
) -> PlanFunctionResult<AggregatePlan> {
    AggregatePlan::udf(
        function(),
        input.arguments,
        false,
        input.ignore_nulls.unwrap_or(false),
    )
}
