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

use crate::builtin::common::{ScalarFunction, ScalarFunctionInput};
use crate::error::{PlanFunctionError, PlanFunctionResult};
use crate::kernel::{BoundExpr, builtin, call_udf, cast, lit, private_cast, when};

fn array_length_compat(value: BoundExpr) -> PlanFunctionResult<BoundExpr> {
    match value.data_type()? {
        DataType::ListView(field) => Ok(builtin::array_length(private_cast(
            value,
            DataType::List(field),
        ))),
        DataType::LargeListView(field) => Ok(builtin::array_length(private_cast(
            value,
            DataType::LargeList(field),
        ))),
        _ => Ok(builtin::array_length(value)),
    }
}

fn size(input: ScalarFunctionInput) -> PlanFunctionResult<BoundExpr> {
    let value = input.arguments.one()?;

    let result = match value.data_type()? {
        DataType::List(_)
        | DataType::ListView(_)
        | DataType::FixedSizeList(..)
        | DataType::LargeList(_)
        | DataType::LargeListView(_) => Ok(cast(array_length_compat(value)?, DataType::Int32)),
        DataType::Map(..) => Ok(cast(builtin::cardinality(value), DataType::Int32)),
        wrong_type => Err(PlanFunctionError::InvalidArgument(format!(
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

fn literal_int_value(expr: &BoundExpr) -> Option<i128> {
    match expr.as_literal()? {
        ScalarValue::Int8(Some(v)) => Some(i128::from(*v)),
        ScalarValue::Int16(Some(v)) => Some(i128::from(*v)),
        ScalarValue::Int32(Some(v)) => Some(i128::from(*v)),
        ScalarValue::Int64(Some(v)) => Some(i128::from(*v)),
        ScalarValue::UInt8(Some(v)) => Some(i128::from(*v)),
        ScalarValue::UInt16(Some(v)) => Some(i128::from(*v)),
        ScalarValue::UInt32(Some(v)) => Some(i128::from(*v)),
        ScalarValue::UInt64(Some(v)) => Some(i128::from(*v)),
        _ => None,
    }
}

fn element_at(input: ScalarFunctionInput, is_try: bool) -> PlanFunctionResult<BoundExpr> {
    let (collection, element) = input.arguments.two()?;
    let name = if is_try {
        "try_element_at"
    } else {
        "element_at"
    };
    let use_null = is_try || !input.function_context.plan_config.ansi_mode;
    let null_or_out_of_bounds = if use_null {
        lit(ScalarValue::Null)
    } else {
        call_udf(
            ScalarUDF::from(RaiseError::new()),
            vec![lit("element_at: the index is out of bounds")],
        )
    };

    Ok(match collection.data_type()? {
        DataType::List(elem_field)
        | DataType::ListView(elem_field)
        | DataType::FixedSizeList(elem_field, _)
        | DataType::LargeList(elem_field)
        | DataType::LargeListView(elem_field) => {
            let zero_err = call_udf(
                ScalarUDF::from(RaiseError::new()),
                vec![lit(format!(
                    "{name}: the index 0 is invalid. An index shall be either < 0 or > 0 (the first element has index 1)"
                ))],
            );
            let lookup = call_udf(
                ScalarUDF::from(CollectionElement::array()),
                vec![collection.clone(), element.clone()],
            );
            if let Some(lit_idx) = literal_int_value(&element) {
                if lit_idx == 0 {
                    return Ok(cast(zero_err, elem_field.data_type().clone()));
                }
                let abs_val = lit_idx.unsigned_abs();
                let len_expr = array_length_compat(collection)?;
                let out_of_bounds = if let Ok(v) = u64::try_from(abs_val) {
                    lit(ScalarValue::UInt64(Some(v))).gt(len_expr)
                } else {
                    builtin::abs(element.clone()).not_between(lit(1), len_expr)
                };
                let oob_result = if use_null {
                    lit(ScalarValue::try_from(elem_field.data_type())?)
                } else {
                    null_or_out_of_bounds
                };
                when(out_of_bounds, oob_result).otherwise(lookup)?
            } else {
                when(element.clone().eq(lit(0)), zero_err)
                    .when(
                        builtin::abs(element.clone())
                            .not_between(lit(1), array_length_compat(collection)?),
                        null_or_out_of_bounds,
                    )
                    .otherwise(lookup)?
            }
        }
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
    use crate::builtin::common::ScalarFunctionBuilder as F;

    vec![
        ("cardinality", F::custom(size)),
        ("deep_size", F::unary(builtin::cardinality)),
        ("element_at", F::custom(|input| element_at(input, false))),
        ("size", F::custom(size)),
        ("array_concat", F::udf(Concat::new())),
        ("concat", F::udf(Concat::new())),
        ("reverse", F::udf(Reverse::new())),
        ("try_element_at", F::custom(|input| element_at(input, true))),
    ]
}
