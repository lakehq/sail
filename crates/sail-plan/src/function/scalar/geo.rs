// SPDX-License-Identifier: Apache-2.0

use sail_common_datafusion::utils::items::ItemTaker;
use sail_function::scalar::geo::st_asbinary::StAsBinary;
use sail_function::scalar::geo::st_geogfromwkb::StGeogFromWKB;
use sail_function::scalar::geo::st_geomfromwkb::StGeomFromWKB;
use sail_function::scalar::geo::st_setsrid::StSetSrid;
use sail_function::scalar::geo::st_srid::StSrid;

use crate::function::common::{ScalarFunction, ScalarFunctionBuilder as F, ScalarFunctionInput};

pub(super) fn list_built_in_geo_functions() -> Vec<(&'static str, ScalarFunction)> {
    vec![
        ("st_asbinary", F::custom(st_asbinary)),
        ("st_geomfromwkb", F::custom(st_geomfromwkb)),
        ("st_geogfromwkb", F::custom(st_geogfromwkb)),
        ("st_setsrid", F::custom(st_setsrid)),
        ("st_srid", F::udf(StSrid::new())),
    ]
}

/// The SRID must be known at planning time, so fold a constant expression such as
/// `CAST(4326 AS BIGINT)` into a literal.
fn st_setsrid(
    ScalarFunctionInput { mut arguments, .. }: ScalarFunctionInput,
) -> crate::error::PlanResult<datafusion_expr::Expr> {
    use datafusion_expr::{Expr, ScalarUDF};
    use sail_common_datafusion::literal::LiteralEvaluator;

    if arguments.len() == 2
        && !matches!(&arguments[1], Expr::Literal(_, _))
        && let Ok(scalar) = LiteralEvaluator::new().evaluate(&arguments[1])
    {
        arguments[1] = Expr::Literal(scalar, None);
    }
    Ok(ScalarUDF::from(StSetSrid::new()).call(arguments))
}

fn st_geomfromwkb(input: ScalarFunctionInput) -> crate::error::PlanResult<datafusion_expr::Expr> {
    use datafusion_expr::{Expr, ScalarUDF};

    let arg = input.arguments.one()?;

    let func = StGeomFromWKB::new();
    Ok(Expr::ScalarFunction(
        datafusion_expr::expr::ScalarFunction {
            func: std::sync::Arc::new(ScalarUDF::from(func)),
            args: vec![arg],
        },
    ))
}

fn st_geogfromwkb(input: ScalarFunctionInput) -> crate::error::PlanResult<datafusion_expr::Expr> {
    use datafusion_expr::{Expr, ScalarUDF};

    let arg = input.arguments.one()?;

    let func = StGeogFromWKB::new();
    Ok(Expr::ScalarFunction(
        datafusion_expr::expr::ScalarFunction {
            func: std::sync::Arc::new(ScalarUDF::from(func)),
            args: vec![arg],
        },
    ))
}

fn st_asbinary(input: ScalarFunctionInput) -> crate::error::PlanResult<datafusion_expr::Expr> {
    use datafusion_expr::{Expr, ScalarUDF};

    let arg = input.arguments.one()?;

    let func = StAsBinary::new();
    Ok(Expr::ScalarFunction(
        datafusion_expr::expr::ScalarFunction {
            func: std::sync::Arc::new(ScalarUDF::from(func)),
            args: vec![arg],
        },
    ))
}
