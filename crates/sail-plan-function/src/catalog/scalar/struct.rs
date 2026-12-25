// SPDX-License-Identifier: Apache-2.0

use datafusion_expr::ScalarUDF;
use sail_function::scalar::r#struct::struct_from_fields::StructFromFields;

use crate::catalog::common::{ScalarFunction, ScalarFunctionInput};
use crate::catalog::error::PlanResult;
use crate::expr::{FunctionExpr, call_udf, udf_fn};

fn r#struct(input: ScalarFunctionInput) -> PlanResult<FunctionExpr> {
    let field_names: Vec<String> = input
        .arguments
        .iter()
        .zip(input.function_context.argument_display_names)
        .enumerate()
        .map(|(i, (expr, name))| {
            if let Some(alias) = expr.alias_name(input.function_context.type_ctx) {
                alias
            } else if !name.is_empty() && expr.as_literal(input.function_context.type_ctx).is_none()
            {
                name.clone()
            } else {
                format!("col{}", i + 1)
            }
        })
        .collect();
    Ok(call_udf(
        ScalarUDF::from(StructFromFields::new(field_names)),
        input.arguments,
    ))
}

fn named_struct(input: ScalarFunctionInput) -> PlanResult<FunctionExpr> {
    let (pairs, remainder) = input.arguments.as_chunks::<2>();
    if !pairs.is_empty() && remainder.is_empty() {
        let names = pairs
            .iter()
            .map(|[name, _]| {
                name.as_literal(input.function_context.type_ctx)
                    .and_then(|v| v.try_as_str().flatten())
                    .map(str::to_owned)
            })
            .collect::<Option<Vec<_>>>();
        if let Some(names) = names {
            let values = pairs.iter().map(|[_, value]| value.clone()).collect();
            return Ok(call_udf(
                ScalarUDF::from(StructFromFields::new(names)),
                values,
            ));
        }
    }
    Ok(udf_fn::named_struct(input.arguments))
}

pub(super) fn list_built_in_struct_functions() -> Vec<(&'static str, ScalarFunction)> {
    use crate::catalog::common::ScalarFunctionBuilder as F;

    vec![
        ("named_struct", F::custom(named_struct)),
        ("struct", F::custom(r#struct)),
    ]
}
