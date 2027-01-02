// SPDX-License-Identifier: Apache-2.0

use datafusion::arrow::datatypes::DataType;
use datafusion_common::ScalarValue;
use datafusion_expr::{ExprSchemable, ScalarUDF, cast, expr, lit, when};
use datafusion_functions::math::expr_fn::abs;
use datafusion_functions_nested::expr_fn;
use sail_common_datafusion::data_type::unwrap_dictionary_and_ree;
use sail_common_datafusion::utils::items::ItemTaker;
use sail_function::scalar::collection::concat::Concat;
use sail_function::scalar::collection::element::{array_element, map_element};
use sail_function::scalar::collection::reverse::Reverse;
use sail_function::scalar::conditional::coalesce::CoalesceFunc;
use sail_function::scalar::misc::raise_error::RaiseError;

use crate::error::{PlanError, PlanResult};
use crate::function::common::{ScalarFunction, ScalarFunctionInput};
use crate::function::datetime_utils::widen_time_map_element;

fn size(input: ScalarFunctionInput) -> PlanResult<expr::Expr> {
    let value = input.arguments.one()?;

    let result = match unwrap_dictionary_and_ree(&value.get_type(input.function_context.schema)?) {
        DataType::List(_)
        | DataType::ListView(_)
        | DataType::FixedSizeList(..)
        | DataType::LargeList(_)
        | DataType::LargeListView(_) => Ok(cast(expr_fn::array_length(value), DataType::Int32)),
        DataType::Map(..) => Ok(cast(expr_fn::cardinality(value), DataType::Int32)),
        wrong_type => Err(PlanError::InvalidArgument(format!(
            "size expects List or Map as argument, got {wrong_type:?}"
        ))),
    }?;

    let config = input.function_context.plan_config;
    if config.legacy_size_of_null && !config.ansi_mode {
        Ok(ScalarUDF::from(CoalesceFunc::new()).call(vec![result, lit(-1_i32)]))
    } else {
        // TODO: Preserve input nullability in nonlegacy mode; see the size/cardinality schema tests.
        Ok(result)
    }
}

fn element_at(input: ScalarFunctionInput, is_try: bool) -> PlanResult<expr::Expr> {
    let (collection, element) = input.arguments.two()?;
    let name = if is_try {
        "try_element_at"
    } else {
        "element_at"
    };
    let null_or_out_of_bounds = if is_try || !input.function_context.plan_config.ansi_mode {
        lit(ScalarValue::Null)
    } else {
        ScalarUDF::from(RaiseError::new()).call(vec![lit("element_at: the index is out of bounds")])
    };

    Ok(
        match unwrap_dictionary_and_ree(&collection.get_type(input.function_context.schema)?) {
            DataType::List(_)
            | DataType::ListView(_)
            | DataType::FixedSizeList(..)
            | DataType::LargeList(_)
            | DataType::LargeListView(_) => {
                when(
                    element.clone().eq(lit(0)),
                    ScalarUDF::from(RaiseError::new()).call(vec![lit(format!(
                        "{name}: the index 0 is invalid. An index shall be either < 0 or > 0 (the first element has index 1)"
                    ))]),
                )
                .when(
                    abs(element.clone())
                        .not_between(lit(1), expr_fn::array_length(collection.clone())),
                    null_or_out_of_bounds,
                )
                .when(lit(true), array_element(collection, element))
                .end()?
            }
            DataType::Map(..) => {
                let tz_label = input.function_context.plan_config.session_timezone_label();
                let (collection, element) = widen_time_map_element(
                    collection,
                    element,
                    input.function_context.schema,
                    Some(tz_label.as_ref()),
                    name,
                )?;
                map_element(collection, element)
            }
            wrong_type => ScalarUDF::from(RaiseError::new()).call(vec![lit(format!(
                "{name} expects List or Map type as first argument, got {wrong_type:?}",
            ))]),
        },
    )
}

pub(super) fn list_built_in_collection_functions() -> Vec<(&'static str, ScalarFunction)> {
    use crate::function::common::ScalarFunctionBuilder as F;

    vec![
        ("cardinality", F::custom(size)),
        ("deep_size", F::unary(expr_fn::cardinality)),
        ("element_at", F::custom(|input| element_at(input, false))),
        ("size", F::custom(size)),
        ("array_concat", F::udf(Concat::new())),
        ("concat", F::udf(Concat::new())),
        ("reverse", F::udf(Reverse::new())),
        ("try_element_at", F::custom(|input| element_at(input, true))),
    ]
}
