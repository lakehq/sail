// SPDX-License-Identifier: Apache-2.0

use datafusion::arrow::datatypes::DataType;
use datafusion_common::ScalarValue;
use datafusion_expr::ScalarUDF;
use sail_common_datafusion::utils::items::ItemTaker;
use sail_function::scalar::array::array_from_values::ArrayFromValues;
use sail_function::scalar::array::arrays_zip::ArraysZip;
use sail_function::scalar::explode::{Explode, ExplodeKind};
use sail_function::scalar::variant::variant_explode::VariantExplodeUdf;

use crate::builtin::common::{ScalarFunction, ScalarFunctionInput};
use crate::builtin::scalar::datetime::window;
use crate::builtin::scalar::json::json_tuple;
use crate::error::{PlanFunctionError, PlanFunctionResult};
use crate::kernel::{BoundExpr, call_udf, lit};

pub(super) fn list_built_in_generator_functions() -> Vec<(&'static str, ScalarFunction)> {
    use crate::builtin::common::ScalarFunctionBuilder as F;

    vec![
        ("explode", F::udf(Explode::new(ExplodeKind::Explode))),
        (
            "explode_outer",
            F::udf(Explode::new(ExplodeKind::ExplodeOuter)),
        ),
        ("inline", F::udf(Explode::new(ExplodeKind::Inline))),
        (
            "inline_outer",
            F::udf(Explode::new(ExplodeKind::InlineOuter)),
        ),
        ("posexplode", F::udf(Explode::new(ExplodeKind::PosExplode))),
        (
            "posexplode_outer",
            F::udf(Explode::new(ExplodeKind::PosExplodeOuter)),
        ),
        ("json_tuple", F::custom(json_tuple)),
        ("stack", F::custom(stack)),
        ("variant_explode", F::custom(variant_explode)),
        ("variant_explode_outer", F::custom(variant_explode)),
        ("window", F::custom(window)),
    ]
}

fn stack(input: ScalarFunctionInput) -> PlanFunctionResult<BoundExpr> {
    let ScalarFunctionInput { arguments, .. } = input;

    let (n_expr, mut args) = arguments.at_least_one()?;

    let err_int = || {
        Err(PlanFunctionError::invalid(
            "stack expects integer literal as first argument",
        ))
    };

    let Some(n_scalar) = n_expr.as_literal() else {
        return err_int();
    };

    if !n_scalar.data_type().is_integer() {
        return err_int();
    }

    let n = match n_scalar.cast_to(&DataType::Int32)? {
        ScalarValue::Int32(Some(n)) if n > 0 => n as usize,
        wrong_value => {
            return Err(PlanFunctionError::invalid(format!(
                "stack expects first argument to be between (0, INT32::MAX], got {wrong_value}"
            )));
        }
    };

    let num_cols = args.len().div_ceil(n);
    args.resize(num_cols * n, lit(ScalarValue::Null));

    let field_names = (0..num_cols).map(|i| format!("col{i}")).collect::<Vec<_>>();

    let arrays = (0..num_cols)
        .map(|i| args.iter().skip(i).step_by(num_cols).cloned().collect())
        .map(|col| call_udf(ScalarUDF::from(ArrayFromValues::new()), col))
        .collect::<Vec<_>>();

    let zipped = call_udf(ScalarUDF::from(ArraysZip::new(field_names)), arrays);

    Ok(call_udf(
        ScalarUDF::from(Explode::new(ExplodeKind::Inline)),
        vec![zipped],
    ))
}

fn variant_explode(input: ScalarFunctionInput) -> PlanFunctionResult<BoundExpr> {
    let ScalarFunctionInput { arguments, .. } = input;
    let arg = arguments.one()?;
    let explode_arr = call_udf(ScalarUDF::from(VariantExplodeUdf::new()), vec![arg]);
    Ok(call_udf(
        ScalarUDF::from(Explode::new(ExplodeKind::Inline)),
        vec![explode_arr],
    ))
}
