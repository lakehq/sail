// SPDX-License-Identifier: Apache-2.0

use sail_common_datafusion::utils::items::ItemTaker;
use sail_function::scalar::geo::st_asbinary::StAsBinary;
use sail_function::scalar::geo::st_geogfromwkb::StGeogFromWKB;
use sail_function::scalar::geo::st_geomfromwkb::StGeomFromWKB;

use crate::function::common::{ScalarFunction, ScalarFunctionBuilder as F, ScalarFunctionInput};

pub(super) fn list_built_in_geo_functions() -> Vec<(&'static str, ScalarFunction)> {
    vec![
        ("st_asbinary", F::custom(st_asbinary)),
        ("st_geomfromwkb", F::custom(st_geomfromwkb)),
        ("st_geogfromwkb", F::custom(st_geogfromwkb)),
        ("st_setsrid", F::unknown("st_setsrid")),
        ("st_srid", F::unknown("st_srid")),
    ]
}

fn st_geomfromwkb(input: ScalarFunctionInput) -> crate::error::PlanResult<datafusion_expr::Expr> {
    use std::sync::Arc;

    use datafusion_common::ScalarValue;
    use datafusion_expr::expr::Cast;
    use datafusion_expr::{Expr, ExprSchemable, ScalarUDF};
    use sail_common::spec;
    use sail_common_datafusion::data_type::DataTypeResolver;

    use crate::error::PlanError;

    let func = ScalarUDF::from(StGeomFromWKB::new());
    if input.arguments.len() == 1 {
        return Ok(func.call(input.arguments));
    }
    let (wkb, srid) = input.arguments.two()?;
    let Expr::Literal(ScalarValue::Int32(Some(srid)), _) = srid else {
        return Err(PlanError::unsupported(
            "ST_GeomFromWKB requires a literal integer SRID",
        ));
    };
    // The SRID describes the coordinate system of the input WKB. It does
    // not transform the coordinates. Keep it on the logical result field.
    let geometry = func.call(vec![wkb]);
    let resolver = DataTypeResolver {
        session_timezone: Arc::clone(&input.function_context.plan_config.session_timezone),
        default_timestamp_ltz: true,
        use_large_var_types: false,
    };
    let field = resolver.resolve_field(&spec::Field {
        name: "st_geomfromwkb".to_owned(),
        data_type: spec::DataType::Geometry { srid },
        nullable: geometry.nullable(input.function_context.schema.as_ref())?,
        metadata: vec![],
    })?;
    Ok(Expr::Cast(Cast::new_from_field(
        Box::new(geometry),
        Arc::new(field),
    )))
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
