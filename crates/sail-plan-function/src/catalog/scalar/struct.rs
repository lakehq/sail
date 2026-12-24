// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use datafusion::functions::expr_fn;
use datafusion_expr::{Expr, ScalarUDF, expr};
use sail_function::scalar::r#struct::struct_from_fields::StructFromFields;

use crate::catalog::common::{ScalarFunction, ScalarFunctionInput};
use crate::catalog::error::{PlanError, PlanResult};

fn r#struct(input: ScalarFunctionInput) -> PlanResult<Expr> {
    let field_names: Vec<String> = input
        .arguments
        .iter()
        .zip(input.function_context.argument_display_names)
        .enumerate()
        .map(|(i, (expr, name))| -> PlanResult<_> {
            match expr {
                Expr::Column(_) => Ok(name.clone()),
                Expr::Alias(alias) => Ok(alias.name.clone()),
                #[expect(deprecated)]
                Expr::Wildcard { .. } => Err(PlanError::internal(
                    "wildcard should have been expanded before struct",
                )),
                _ => Ok(format!("col{}", i + 1)),
            }
        })
        .collect::<PlanResult<_>>()?;
    Ok(Expr::ScalarFunction(expr::ScalarFunction {
        func: Arc::new(ScalarUDF::from(StructFromFields::new(field_names))),
        args: input.arguments,
    }))
}

fn named_struct(input: ScalarFunctionInput) -> PlanResult<Expr> {
    let (pairs, remainder) = input.arguments.as_chunks::<2>();
    // Lower valid constant-key `named_struct` calls to Sail's `StructFromFields`,
    // matching Spark's `CreateNamedStruct` (preserving child nullability, metadata,
    // empty/duplicate field names, and non-nullable outer struct). Invalid arity or
    // non-string/null keys fall through to DataFusion's `named_struct` for diagnostics.
    if !pairs.is_empty() && remainder.is_empty() {
        let names = pairs
            .iter()
            .map(|[name, _]| match name {
                Expr::Literal(value, _) => value.try_as_str().flatten().map(str::to_owned),
                _ => None,
            })
            .collect::<Option<Vec<_>>>();
        if let Some(names) = names {
            let values = pairs.iter().map(|[_, value]| value.clone()).collect();
            return Ok(ScalarUDF::from(StructFromFields::new(names)).call(values));
        }
    }
    Ok(expr_fn::named_struct(input.arguments))
}

pub(super) fn list_built_in_struct_functions() -> Vec<(&'static str, ScalarFunction)> {
    use crate::catalog::common::ScalarFunctionBuilder as F;

    vec![
        ("named_struct", F::custom(named_struct)),
        ("struct", F::custom(r#struct)),
    ]
}
