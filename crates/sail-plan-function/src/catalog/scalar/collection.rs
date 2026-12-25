// SPDX-License-Identifier: Apache-2.0

use datafusion::arrow::datatypes::DataType;
use datafusion_common::ScalarValue;
use datafusion_expr::ScalarUDF;
use sail_common_datafusion::utils::items::ItemTaker;
use sail_function::scalar::collection::concat::Concat;
use sail_function::scalar::collection::element::CollectionElement;
use sail_function::scalar::collection::reverse::Reverse;
use sail_function::scalar::conditional::coalesce::CoalesceFunc;
use sail_function::scalar::misc::raise_error::RaiseError;

use crate::catalog::common::{ScalarFunction, ScalarFunctionInput};
use crate::catalog::error::{PlanError, PlanResult};
use crate::expr::{FunctionExpr, call_udf, cast, lit, udf_fn, when};

fn size(input: ScalarFunctionInput) -> PlanResult<FunctionExpr> {
    let value = input.arguments.one()?;

    let result = match value.data_type(input.function_context.type_ctx)? {
        DataType::List(_)
        | DataType::ListView(_)
        | DataType::FixedSizeList(..)
        | DataType::LargeList(_)
        | DataType::LargeListView(_) => Ok(cast(udf_fn::array_length(value), DataType::Int32)),
        DataType::Map(..) => Ok(cast(udf_fn::cardinality(value), DataType::Int32)),
        wrong_type => Err(PlanError::InvalidArgument(format!(
            "size expects List or Map as argument, got {wrong_type:?}"
        ))),
    }?;

    let config = input.function_context.plan_config;
    if config.legacy_size_of_null && !config.ansi_mode {
        Ok(call_udf(
            ScalarUDF::from(CoalesceFunc::new()),
            vec![result, lit(-1_i32)],
        ))
    } else {
        Ok(result)
    }
}

fn element_at(input: ScalarFunctionInput, is_try: bool) -> PlanResult<FunctionExpr> {
    let (collection, element) = input.arguments.two()?;
    let name = if is_try {
        "try_element_at"
    } else {
        "element_at"
    };
    let null_or_out_of_bounds = if is_try || !input.function_context.plan_config.ansi_mode {
        lit(ScalarValue::Null)
    } else {
        call_udf(
            ScalarUDF::from(RaiseError::new()),
            vec![lit("element_at: the index is out of bounds")],
        )
    };

    Ok(match collection.data_type(input.function_context.type_ctx)? {
        DataType::List(_)
        | DataType::ListView(_)
        | DataType::FixedSizeList(..)
        | DataType::LargeList(_)
        | DataType::LargeListView(_) => when(
            element.clone().eq(lit(0)),
            call_udf(
                ScalarUDF::from(RaiseError::new()),
                vec![lit(format!(
                    "{name}: the index 0 is invalid. An index shall be either < 0 or > 0 (the first element has index 1)"
                ))],
            ),
        )
        .when(
            udf_fn::abs(element.clone())
                .not_between(lit(1), udf_fn::array_length(collection.clone())),
            null_or_out_of_bounds,
        )
        .when(
            lit(true),
            call_udf(
                ScalarUDF::from(CollectionElement::array()),
                vec![collection, element],
            ),
        )
        .end()?,
        DataType::Map(..) => call_udf(
            ScalarUDF::from(CollectionElement::map()),
            vec![collection, element],
        ),
        wrong_type => call_udf(
            ScalarUDF::from(RaiseError::new()),
            vec![lit(format!(
                "{name} expects List or Map type as first argument, got {wrong_type:?}",
            ))],
        ),
    })
}

pub(super) fn list_built_in_collection_functions() -> Vec<(&'static str, ScalarFunction)> {
    use crate::catalog::common::ScalarFunctionBuilder as F;

    vec![
        ("cardinality", F::custom(size)),
        ("deep_size", F::unary(udf_fn::cardinality)),
        ("element_at", F::custom(|input| element_at(input, false))),
        ("size", F::custom(size)),
        ("array_concat", F::udf(Concat::new())),
        ("concat", F::udf(Concat::new())),
        ("reverse", F::udf(Reverse::new())),
        ("try_element_at", F::custom(|input| element_at(input, true))),
    ]
}
