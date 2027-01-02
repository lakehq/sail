// SPDX-License-Identifier: Apache-2.0

use std::collections::HashMap;
use std::sync::Arc;

use arrow::datatypes::{DataType, Field};
use datafusion::functions_aggregate::{
    approx_distinct, correlation, count, covariance, grouping, median, stddev, sum, variance,
};
use datafusion::functions_nested::string::array_to_string;
use datafusion::functions_window::cume_dist::cume_dist_udwf;
use datafusion::functions_window::lead_lag::{lag_udwf, lead_udwf};
use datafusion::functions_window::rank::{dense_rank_udwf, percent_rank_udwf, rank_udwf};
use datafusion::functions_window::row_number::row_number_udwf;
use datafusion_common::ScalarValue;
use datafusion_expr::expr::{NullTreatment, WindowFunctionParams};
use datafusion_expr::{
    AggregateUDF, ExprSchemable, ScalarUDF, WindowFrame, WindowFunctionDefinition, WindowUDF, cast,
    expr, lit, when,
};
use datafusion_spark::function::aggregate::try_sum::SparkTrySum;
use lazy_static::lazy_static;
use sail_common::spec::SAIL_LIST_FIELD_NAME;
use sail_common_datafusion::array::container_walk::StructMatchMode;
use sail_common_datafusion::data_type::data_types_have_aligned_struct_names;
use sail_common_datafusion::literal::LiteralEvaluator;
use sail_common_datafusion::metadata::{
    cast_expr_to_field, data_type_contains_time, field_with_type_metadata,
    unwrap_field_time_encodings,
};
use sail_common_datafusion::min_max::min_max_agg::{Max, Min};
use sail_common_datafusion::session::plan::PlanFormatter as _;
use sail_common_datafusion::string_to_time::field_has_string_to_time_leaf;
use sail_common_datafusion::time_truncate::truncate_time_expr_for_coercion_if_needed;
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
use sail_function::window::{
    spark_first_value_udwf, spark_last_value_udwf, spark_nth_value_udwf, spark_ntile_udwf,
};
use sail_logical_optimizer::type_coercion::coerce_expr_to_target_field;

use crate::error::{PlanError, PlanResult};
use crate::formatter::SparkPlanFormatter;
use crate::function::aggregate::coerce_string_sum_arguments;
use crate::function::common::{
    WinFunction, WinFunctionInput, coalesce_to_empty_array, count_min_sketch_args,
    get_arguments_and_null_treatment, get_null_treatment, hll_args_with_default_lg,
    hll_union_args_with_default_allow_different_lg, normalize_distinct_floats,
    theta_args_with_default_lg,
};
use crate::function::datetime_utils::{
    can_implicit_cast_with_time, field_has_ansi_time_precision_narrowing,
};
use crate::function::transform_count_star_wildcard_expr;

lazy_static! {
    static ref BUILT_IN_WINDOW_FUNCTIONS: HashMap<&'static str, WinFunction> =
        HashMap::from_iter(list_built_in_window_functions());
}

fn nth_value(input: WinFunctionInput) -> PlanResult<expr::Expr> {
    let WinFunctionInput {
        arguments,
        partition_by,
        order_by,
        window_frame,
        ignore_nulls,
        distinct,
        function_context: _,
    } = input;
    let mut args = arguments;
    let null_treatment = get_null_treatment(if args.len() == 3 {
        args.pop()
            .map(|e| match e {
                expr::Expr::Literal(ScalarValue::Boolean(value), _) => Ok(value),
                _ => Err(PlanError::InvalidArgument(
                    "nth_value third argument should be boolean scalar".to_string(),
                )),
            })
            .transpose()?
            .flatten()
    } else {
        ignore_nulls
    });
    if args
        .get(1)
        .is_some_and(|offset| offset.is_volatile() || !offset.column_refs().is_empty())
    {
        return Err(PlanError::AnalysisError(
            "[DATATYPE_MISMATCH.NON_FOLDABLE_INPUT] Cannot resolve \"nth_value\" due to data type mismatch: the input `offset` should be a foldable expression.".to_string(),
        ));
    }
    let ignore_nulls = matches!(null_treatment, Some(NullTreatment::IgnoreNulls));
    Ok(expr::Expr::WindowFunction(Box::new(expr::WindowFunction {
        fun: WindowFunctionDefinition::WindowUDF(spark_nth_value_udwf(ignore_nulls)),
        params: WindowFunctionParams {
            args,
            partition_by,
            order_by,
            window_frame,
            filter: None,
            null_treatment,
            distinct,
        },
    })))
}

fn lead_or_lag(
    input: WinFunctionInput,
    udwf: Arc<WindowUDF>,
    name: &'static str,
) -> PlanResult<expr::Expr> {
    let WinFunctionInput {
        arguments,
        partition_by,
        order_by,
        window_frame,
        ignore_nulls,
        distinct,
        function_context,
    } = input;
    let mut args = arguments;
    let null_treatment = get_null_treatment(if args.len() == 4 {
        args.pop()
            .map(|e| match e {
                expr::Expr::Literal(ScalarValue::Boolean(value), _) => Ok(value),
                _ => Err(PlanError::InvalidArgument(format!(
                    "{name} fourth argument should be boolean scalar"
                ))),
            })
            .transpose()?
            .flatten()
    } else {
        ignore_nulls
    });
    let schema = function_context.schema.as_ref();
    if let Some(input_expr) = args.first_mut() {
        let (_, input_field) = input_expr.to_field(schema)?;
        let unwrapped = unwrap_field_time_encodings(&input_field);
        if unwrapped.data_type() != input_field.data_type() {
            *input_expr =
                cast_expr_to_field(input_expr.clone(), input_field.as_ref(), unwrapped.as_ref());
        }
    }
    if let [input_expr, _, default_expr] = args.as_mut_slice() {
        let (_, input_field) = input_expr.to_field(schema)?;
        let (_, default_field) = default_expr.to_field(schema)?;
        if !input_field.data_type().is_null()
            && !default_field.data_type().is_null()
            && (data_type_contains_time(input_field.data_type())
                || data_type_contains_time(default_field.data_type()))
        {
            let ansi_mode = function_context.plan_config.ansi_mode;
            let target_field = field_with_type_metadata("default", input_field.as_ref(), true);
            if (ansi_mode
                && field_has_ansi_time_precision_narrowing(default_field.as_ref(), &target_field))
                || !can_implicit_cast_with_time(default_field.as_ref(), &target_field)
            {
                let req_ty = SparkPlanFormatter
                    .field_to_simple_string(&target_field)?
                    .to_ascii_uppercase();
                let got_ty = SparkPlanFormatter
                    .field_to_simple_string(default_field.as_ref())?
                    .to_ascii_uppercase();
                let default_display = function_context
                    .argument_display_names
                    .get(2)
                    .map_or("default", String::as_str);
                return Err(PlanError::AnalysisError(format!(
                    "[DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE] Cannot resolve \"{name}\" due to \
                     data type mismatch: The third parameter requires the (\"{req_ty}\" or \
                     \"VOID\") type, however \"{default_display}\" has the type \"{got_ty}\"."
                )));
            }
            let has_str_to_time = field_has_string_to_time_leaf(
                default_field.as_ref(),
                &target_field,
                StructMatchMode::Coercion,
            );
            let mut coerced_default = if !ansi_mode
                && has_str_to_time
                && data_types_have_aligned_struct_names(
                    default_field.data_type(),
                    target_field.data_type(),
                ) {
                let field = Arc::new(target_field.clone());
                let casted = expr::Expr::TryCast(expr::TryCast::new_from_field(
                    Box::new(default_expr.clone()),
                    field,
                ));
                truncate_time_expr_for_coercion_if_needed(
                    casted,
                    Some(default_field.as_ref()),
                    &target_field,
                )
            } else {
                coerce_expr_to_target_field(
                    default_expr.clone(),
                    default_field.as_ref(),
                    &target_field,
                    schema,
                )?
            };
            if ansi_mode
                && has_str_to_time
                && coerced_default.column_refs().is_empty()
                && !coerced_default.is_volatile()
            {
                match LiteralEvaluator::new()
                    .with_ansi_mode(true)
                    .evaluate(&coerced_default)
                {
                    Ok(scalar) => {
                        let meta = (!target_field.metadata().is_empty())
                            .then(|| target_field.metadata().clone().into());
                        coerced_default = expr::Expr::Literal(scalar, meta);
                    }
                    Err(e) if e.to_string().contains("CAST_INVALID_INPUT") => {
                        return Err(e.into());
                    }
                    Err(_) => {}
                }
            }
            *default_expr = coerced_default;
        }
    }
    Ok(expr::Expr::WindowFunction(Box::new(expr::WindowFunction {
        fun: WindowFunctionDefinition::WindowUDF(udwf),
        params: WindowFunctionParams {
            args,
            partition_by,
            order_by,
            window_frame,
            filter: None,
            null_treatment,
            distinct,
        },
    })))
}

fn avg(input: WinFunctionInput) -> PlanResult<expr::Expr> {
    let WinFunctionInput {
        arguments,
        partition_by,
        order_by,
        window_frame,
        ignore_nulls,
        distinct,
        function_context: _,
    } = input;
    let (args, null_treatment) = get_arguments_and_null_treatment(arguments, ignore_nulls)?;
    if args
        .first()
        .map(|arg| arg.get_type(input.function_context.schema))
        .transpose()?
        == Some(DataType::Null)
    {
        return Ok(lit(ScalarValue::Null));
    }
    Ok(expr::Expr::WindowFunction(Box::new(expr::WindowFunction {
        fun: WindowFunctionDefinition::AggregateUDF(average::avg_udaf()),
        params: WindowFunctionParams {
            args,
            partition_by,
            order_by,
            window_frame,
            filter: None,
            null_treatment,
            distinct,
        },
    })))
}

fn spark_sum(input: WinFunctionInput) -> PlanResult<expr::Expr> {
    let WinFunctionInput {
        arguments,
        partition_by,
        order_by,
        window_frame,
        ignore_nulls,
        distinct,
        function_context,
    } = input;
    let arguments = coerce_string_sum_arguments(
        arguments,
        None,
        function_context.schema.as_ref(),
        function_context.plan_config.ansi_mode,
    )?;
    Ok(expr::Expr::WindowFunction(Box::new(expr::WindowFunction {
        fun: WindowFunctionDefinition::AggregateUDF(sum::sum_udaf()),
        params: WindowFunctionParams {
            args: arguments,
            partition_by,
            order_by,
            window_frame,
            filter: None,
            null_treatment: get_null_treatment(ignore_nulls),
            distinct,
        },
    })))
}

fn vector_sum(input: WinFunctionInput) -> PlanResult<expr::Expr> {
    if input.distinct {
        return Err(PlanError::unsupported(
            "DISTINCT window functions are not supported: vector_sum",
        ));
    }
    Ok(aggregate_udf_window_expr(
        Arc::new(AggregateUDF::from(VectorSum::new())),
        input.arguments,
        input.partition_by,
        input.order_by,
        input.window_frame,
        input.ignore_nulls,
        false,
    ))
}

fn first_value(input: WinFunctionInput) -> PlanResult<expr::Expr> {
    let WinFunctionInput {
        arguments,
        partition_by,
        order_by,
        window_frame,
        ignore_nulls,
        distinct,
        function_context: _,
    } = input;
    let (args, null_treatment) = get_arguments_and_null_treatment(arguments, ignore_nulls)?;
    // Always use Sail's UDWF so IGNORE NULLS survives physical proto encoding
    // and output field derivation strips column metadata while keeping type metadata.
    let ignore_nulls = matches!(null_treatment, Some(NullTreatment::IgnoreNulls));
    let fun = WindowFunctionDefinition::WindowUDF(spark_first_value_udwf(ignore_nulls));
    Ok(expr::Expr::WindowFunction(Box::new(expr::WindowFunction {
        fun,
        params: WindowFunctionParams {
            args,
            partition_by,
            order_by,
            window_frame,
            filter: None,
            null_treatment,
            distinct,
        },
    })))
}

fn last_value(input: WinFunctionInput) -> PlanResult<expr::Expr> {
    let WinFunctionInput {
        arguments,
        partition_by,
        order_by,
        window_frame,
        ignore_nulls,
        distinct,
        function_context: _,
    } = input;
    let (args, null_treatment) = get_arguments_and_null_treatment(arguments, ignore_nulls)?;
    let ignore_nulls = matches!(null_treatment, Some(NullTreatment::IgnoreNulls));
    let fun = WindowFunctionDefinition::WindowUDF(spark_last_value_udwf(ignore_nulls));
    Ok(expr::Expr::WindowFunction(Box::new(expr::WindowFunction {
        fun,
        params: WindowFunctionParams {
            args,
            partition_by,
            order_by,
            window_frame,
            filter: None,
            null_treatment,
            distinct,
        },
    })))
}

fn kurtosis(input: WinFunctionInput) -> PlanResult<expr::Expr> {
    let WinFunctionInput {
        arguments,
        partition_by,
        order_by,
        window_frame,
        ignore_nulls,
        distinct,
        function_context: _,
    } = input;
    let args = arguments
        .into_iter()
        .map(|arg| expr::Expr::Cast(expr::Cast::new(Box::new(arg), DataType::Float64)))
        .collect();
    Ok(expr::Expr::WindowFunction(Box::new(expr::WindowFunction {
        fun: WindowFunctionDefinition::AggregateUDF(Arc::new(AggregateUDF::from(Kurtosis::new()))),
        params: WindowFunctionParams {
            args,
            partition_by,
            order_by,
            window_frame,
            filter: None,
            null_treatment: get_null_treatment(ignore_nulls),
            distinct,
        },
    })))
}

fn aggregate_udf_window_expr(
    func: Arc<AggregateUDF>,
    args: Vec<expr::Expr>,
    partition_by: Vec<expr::Expr>,
    order_by: Vec<expr::Sort>,
    window_frame: WindowFrame,
    ignore_nulls: Option<bool>,
    distinct: bool,
) -> expr::Expr {
    expr::Expr::WindowFunction(Box::new(expr::WindowFunction {
        fun: WindowFunctionDefinition::AggregateUDF(func),
        params: WindowFunctionParams {
            args,
            partition_by,
            order_by,
            window_frame,
            filter: None,
            null_treatment: get_null_treatment(ignore_nulls),
            distinct,
        },
    }))
}

fn product(input: WinFunctionInput) -> PlanResult<expr::Expr> {
    let WinFunctionInput {
        arguments,
        partition_by,
        order_by,
        window_frame,
        ignore_nulls,
        distinct,
        function_context: _,
    } = input;
    let args = arguments
        .into_iter()
        .map(|arg| expr::Expr::Cast(expr::Cast::new(Box::new(arg), DataType::Float64)))
        .collect();
    Ok(aggregate_udf_window_expr(
        Arc::new(AggregateUDF::from(Product::new())),
        args,
        partition_by,
        order_by,
        window_frame,
        ignore_nulls,
        distinct,
    ))
}

fn skewness(input: WinFunctionInput) -> PlanResult<expr::Expr> {
    let WinFunctionInput {
        arguments,
        partition_by,
        order_by,
        window_frame,
        ignore_nulls,
        distinct,
        function_context: _,
    } = input;
    let args = arguments
        .into_iter()
        .map(|arg| expr::Expr::Cast(expr::Cast::new(Box::new(arg), DataType::Float64)))
        .collect();
    Ok(expr::Expr::WindowFunction(Box::new(expr::WindowFunction {
        fun: WindowFunctionDefinition::AggregateUDF(Arc::new(AggregateUDF::from(
            SkewnessFunc::new(),
        ))),
        params: WindowFunctionParams {
            args,
            partition_by,
            order_by,
            window_frame,
            filter: None,
            null_treatment: get_null_treatment(ignore_nulls),
            distinct,
        },
    })))
}

fn hll_sketch_agg(input: WinFunctionInput) -> PlanResult<expr::Expr> {
    let WinFunctionInput {
        arguments,
        partition_by,
        order_by,
        window_frame,
        ignore_nulls,
        distinct,
        function_context: _,
    } = input;
    let args = hll_args_with_default_lg(arguments, "hll_sketch_agg")?;
    Ok(aggregate_udf_window_expr(
        Arc::new(AggregateUDF::from(HllSketchAgg::new())),
        args,
        partition_by,
        order_by,
        window_frame,
        ignore_nulls,
        distinct,
    ))
}

fn hll_union_agg(input: WinFunctionInput) -> PlanResult<expr::Expr> {
    let WinFunctionInput {
        arguments,
        partition_by,
        order_by,
        window_frame,
        ignore_nulls,
        distinct,
        function_context: _,
    } = input;
    let args = hll_union_args_with_default_allow_different_lg(arguments)?;
    Ok(aggregate_udf_window_expr(
        Arc::new(AggregateUDF::from(HllUnionAgg::new())),
        args,
        partition_by,
        order_by,
        window_frame,
        ignore_nulls,
        distinct,
    ))
}

fn count_min_sketch(input: WinFunctionInput) -> PlanResult<expr::Expr> {
    let WinFunctionInput {
        arguments,
        partition_by,
        order_by,
        window_frame,
        ignore_nulls,
        distinct,
        function_context: _,
    } = input;
    let args = count_min_sketch_args(arguments)?;
    Ok(aggregate_udf_window_expr(
        Arc::new(AggregateUDF::from(CountMinSketch::new())),
        args,
        partition_by,
        order_by,
        window_frame,
        ignore_nulls,
        distinct,
    ))
}

fn theta_sketch_agg(input: WinFunctionInput) -> PlanResult<expr::Expr> {
    let WinFunctionInput {
        arguments,
        partition_by,
        order_by,
        window_frame,
        ignore_nulls,
        distinct,
        function_context: _,
    } = input;
    let args = theta_args_with_default_lg(arguments, "theta_sketch_agg")?;
    Ok(aggregate_udf_window_expr(
        Arc::new(AggregateUDF::from(ThetaSketchAgg::new())),
        args,
        partition_by,
        order_by,
        window_frame,
        ignore_nulls,
        distinct,
    ))
}

fn theta_union_agg(input: WinFunctionInput) -> PlanResult<expr::Expr> {
    let WinFunctionInput {
        arguments,
        partition_by,
        order_by,
        window_frame,
        ignore_nulls,
        distinct,
        function_context: _,
    } = input;
    let args = theta_args_with_default_lg(arguments, "theta_union_agg")?;
    Ok(aggregate_udf_window_expr(
        Arc::new(AggregateUDF::from(ThetaUnionAgg::new())),
        args,
        partition_by,
        order_by,
        window_frame,
        ignore_nulls,
        distinct,
    ))
}

fn count(input: WinFunctionInput) -> PlanResult<expr::Expr> {
    let WinFunctionInput {
        arguments,
        partition_by,
        order_by,
        window_frame,
        ignore_nulls,
        distinct,
        function_context: _,
    } = input;
    let args = transform_count_star_wildcard_expr(arguments);
    Ok(expr::Expr::WindowFunction(Box::new(expr::WindowFunction {
        fun: WindowFunctionDefinition::AggregateUDF(count::count_udaf()),
        params: WindowFunctionParams {
            args,
            partition_by,
            order_by,
            window_frame,
            filter: None,
            null_treatment: get_null_treatment(ignore_nulls),
            distinct,
        },
    })))
}

fn count_if(input: WinFunctionInput) -> PlanResult<expr::Expr> {
    let WinFunctionInput {
        arguments,
        partition_by,
        order_by,
        window_frame,
        ignore_nulls,
        distinct,
        function_context: _,
    } = input;
    match arguments.len() {
        1 => {
            let predicate = arguments
                .first()
                .ok_or_else(|| PlanError::invalid("`count_if` requires 1 argument"))?
                .clone();
            let arg = when(predicate, lit(0)).otherwise(lit(ScalarValue::Int32(None)))?;
            Ok(expr::Expr::WindowFunction(Box::new(expr::WindowFunction {
                fun: WindowFunctionDefinition::AggregateUDF(count::count_udaf()),
                params: WindowFunctionParams {
                    args: vec![arg],
                    partition_by,
                    order_by,
                    window_frame,
                    filter: None,
                    null_treatment: get_null_treatment(ignore_nulls),
                    distinct,
                },
            })))
        }
        _ => Err(PlanError::invalid("`count_if` requires 1 argument")),
    }
}

fn collect_set(input: WinFunctionInput) -> PlanResult<expr::Expr> {
    // Spark's collect_set returns distinct values and ignores NULLs by default. With RESPECT NULLS,
    // it keeps one NULL.
    let WinFunctionInput {
        arguments,
        partition_by,
        order_by,
        window_frame,
        ignore_nulls,
        distinct: _,
        function_context,
    } = input;
    let arg = arguments.one()?;
    let (_, element_field) = arg.to_field(function_context.schema)?;
    let arg = normalize_distinct_floats(arg, element_field.data_type());
    let null_treatment = get_null_treatment(Some(ignore_nulls.unwrap_or(true)));
    let agg = expr::Expr::WindowFunction(Box::new(expr::WindowFunction {
        fun: WindowFunctionDefinition::AggregateUDF(Arc::new(AggregateUDF::from(
            ArrayAgg::default(),
        ))),
        params: WindowFunctionParams {
            args: vec![arg],
            partition_by,
            order_by,
            window_frame,
            filter: None,
            null_treatment,
            distinct: true,
        },
    }));
    coalesce_to_empty_array(agg, element_field.as_ref())
}

fn array_agg_compacted(input: WinFunctionInput) -> PlanResult<expr::Expr> {
    let WinFunctionInput {
        arguments,
        partition_by,
        order_by,
        window_frame,
        ignore_nulls,
        distinct,
        function_context,
    } = input;
    let arg = arguments.one()?;
    let (_, element_field) = arg.to_field(function_context.schema)?;
    let arg = if distinct {
        normalize_distinct_floats(arg, element_field.data_type())
    } else {
        arg
    };
    // Spark's collect_list ignores NULLs by default.
    let null_treatment = get_null_treatment(Some(ignore_nulls.unwrap_or(true)));
    let agg = expr::Expr::WindowFunction(Box::new(expr::WindowFunction {
        fun: WindowFunctionDefinition::AggregateUDF(Arc::new(AggregateUDF::from(
            ArrayAgg::default(),
        ))),
        params: WindowFunctionParams {
            args: vec![arg],
            partition_by,
            order_by,
            window_frame,
            filter: None,
            null_treatment,
            distinct,
        },
    }));
    coalesce_to_empty_array(agg, element_field.as_ref())
}

fn listagg(input: WinFunctionInput) -> PlanResult<expr::Expr> {
    let WinFunctionInput {
        arguments,
        partition_by,
        order_by,
        window_frame,
        ignore_nulls: _,
        distinct,
        function_context,
    } = input;
    let schema = function_context.schema;
    let (agg_col, other_args) = arguments.at_least_one()?;
    if agg_col.get_type(schema)? == DataType::Null {
        return Ok(lit(ScalarValue::Null));
    }
    let delim = other_args.first().cloned().unwrap_or_else(|| lit(""));

    let agg = expr::Expr::WindowFunction(Box::new(expr::WindowFunction {
        fun: WindowFunctionDefinition::AggregateUDF(Arc::new(AggregateUDF::from(
            ArrayAgg::default(),
        ))),
        params: WindowFunctionParams {
            args: vec![agg_col.clone()],
            partition_by,
            order_by,
            // order_by: if input.distinct {
            //     vec![agg_col.clone().sort(true, true)]
            // } else {
            //     input.order_by
            // },
            window_frame,
            filter: None,
            null_treatment: get_null_treatment(Some(true)),
            distinct,
        },
    }));

    // Spark joins the values without a delimiter when the delimiter is NULL.
    // <https://github.com/apache/spark/blob/v4.2.0/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/expressions/aggregate/collect.scala#L586-L600>
    let delim = delim.cast_to(&DataType::Utf8, schema)?;
    let delim = if delim.nullable(schema)? {
        ScalarUDF::from(CoalesceFunc::new()).call(vec![delim, lit("")])
    } else {
        delim
    };
    let string_agg = array_to_string(
        agg.cast_to(
            &DataType::List(Arc::new(Field::new(
                SAIL_LIST_FIELD_NAME,
                DataType::Utf8,
                true,
            ))),
            schema,
        )?,
        delim,
    );

    let casted_agg = match agg_col.get_type(schema)? {
        DataType::Binary | DataType::BinaryView => string_agg.cast_to(&DataType::Binary, schema)?,
        DataType::LargeBinary => string_agg.cast_to(&DataType::LargeBinary, schema)?,
        _ => string_agg,
    };

    Ok(when(casted_agg.clone().is_not_null(), casted_agg)
        .when(lit(true), lit(ScalarValue::Null))
        .end()?)
}

fn median(input: WinFunctionInput) -> PlanResult<expr::Expr> {
    let WinFunctionInput {
        arguments,
        partition_by,
        order_by,
        window_frame,
        ignore_nulls,
        distinct,
        function_context: _,
    } = input;
    Ok(cast(
        expr::Expr::WindowFunction(Box::new(expr::WindowFunction {
            fun: WindowFunctionDefinition::AggregateUDF(median::median_udaf()),
            params: WindowFunctionParams {
                args: arguments,
                partition_by,
                order_by,
                window_frame,
                filter: None,
                null_treatment: get_null_treatment(ignore_nulls),
                distinct,
            },
        })),
        DataType::Float64,
    ))
}

fn percentile_exact_agg(input: WinFunctionInput) -> PlanResult<expr::Expr> {
    let WinFunctionInput {
        arguments,
        partition_by,
        order_by,
        window_frame,
        ignore_nulls,
        distinct,
        function_context: _,
    } = input;
    Ok(expr::Expr::WindowFunction(Box::new(expr::WindowFunction {
        fun: WindowFunctionDefinition::AggregateUDF(Arc::new(
            AggregateUDF::from(Percentile::new()),
        )),
        params: WindowFunctionParams {
            args: arguments,
            partition_by,
            order_by,
            window_frame,
            filter: None,
            null_treatment: get_null_treatment(ignore_nulls),
            distinct,
        },
    })))
}

fn approx_count_distinct(input: WinFunctionInput) -> PlanResult<expr::Expr> {
    let WinFunctionInput {
        arguments,
        partition_by,
        order_by,
        window_frame,
        ignore_nulls,
        distinct,
        function_context: _,
    } = input;
    Ok(cast(
        expr::Expr::WindowFunction(Box::new(expr::WindowFunction {
            fun: WindowFunctionDefinition::AggregateUDF(approx_distinct::approx_distinct_udaf()),
            params: WindowFunctionParams {
                args: arguments,
                partition_by,
                order_by,
                window_frame,
                filter: None,
                null_treatment: get_null_treatment(ignore_nulls),
                distinct,
            },
        })),
        DataType::Int64,
    ))
}

fn list_built_in_window_functions() -> Vec<(&'static str, WinFunction)> {
    use crate::function::common::WinFunctionBuilder as F;
    vec![
        // Window
        ("counter_diff", F::unknown("counter_diff")),
        ("cume_dist", F::window(cume_dist_udwf)),
        ("dense_rank", F::window(dense_rank_udwf)),
        (
            "lag",
            F::custom(|input| lead_or_lag(input, lag_udwf(), "lag")),
        ),
        (
            "lead",
            F::custom(|input| lead_or_lag(input, lead_udwf(), "lead")),
        ),
        ("nth_value", F::custom(nth_value)),
        ("ntile", F::window(spark_ntile_udwf)),
        ("rank", F::window(rank_udwf)),
        ("row_number", F::window(row_number_udwf)),
        ("percent_rank", F::window(percent_rank_udwf)),
        // Aggregate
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

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow::datatypes::Schema;
    use datafusion::prelude::SessionContext;
    use datafusion_common::DFSchema;
    use datafusion_expr::{ExprSchemable, col, try_cast};

    use super::*;
    use crate::config::PlanConfig;
    use crate::function::common::FunctionContextInput;

    #[test]
    fn string_sum_window_reuses_mode_specific_coercion_and_window_spec() -> PlanResult<()> {
        let schema = Arc::new(DFSchema::try_from(Schema::new(vec![
            Field::new("group_name", DataType::Utf8, false),
            Field::new("id", DataType::Int32, false),
            Field::new("value", DataType::Utf8, false),
        ]))?);
        let session_context = SessionContext::new();
        let argument_display_names = ["value".to_string()];

        for ansi_mode in [false, true] {
            let plan_config = Arc::new(PlanConfig {
                ansi_mode,
                ..PlanConfig::default()
            });
            let partition_by = vec![col("group_name")];
            let order_by = vec![col("id").sort(true, true)];
            let window_frame = WindowFrame::new(Some(true));
            let function = get_built_in_window_function("sum")?;
            let expression = function(WinFunctionInput {
                arguments: vec![col("value")],
                partition_by: partition_by.clone(),
                order_by: order_by.clone(),
                window_frame: window_frame.clone(),
                ignore_nulls: None,
                distinct: false,
                function_context: FunctionContextInput {
                    argument_display_names: &argument_display_names,
                    plan_config: &plan_config,
                    session_context: &session_context,
                    schema: &schema,
                },
            })?;

            assert_eq!(expression.get_type(schema.as_ref())?, DataType::Float64);
            assert!(expression.nullable(schema.as_ref())?);
            let expr::Expr::WindowFunction(sum) = expression else {
                return Err(PlanError::internal("expected window SUM expression"));
            };
            let expected_argument = if ansi_mode {
                cast(col("value"), DataType::Float64)
            } else {
                try_cast(col("value"), DataType::Float64)
            };
            assert_eq!(sum.params.args, vec![expected_argument]);
            assert_eq!(sum.params.partition_by, partition_by);
            assert_eq!(sum.params.order_by, order_by);
            assert_eq!(sum.params.window_frame, window_frame);
            assert_eq!(sum.params.filter, None);
            assert!(!sum.params.distinct);
        }
        Ok(())
    }
}
