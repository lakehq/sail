// SPDX-License-Identifier: Apache-2.0

use datafusion_expr::ScalarUDF;
use sail_common_datafusion::utils::items::ItemTaker;
use sail_function::scalar::geo::st_asbinary::StAsBinary;
use sail_function::scalar::geo::st_geogfromwkb::StGeogFromWKB;
use sail_function::scalar::geo::st_geomfromwkb::StGeomFromWKB;

use crate::builtin::common::{ScalarFunction, ScalarFunctionBuilder as F, ScalarFunctionInput};
use crate::error::PlanFunctionResult;
use crate::kernel::{BoundExpr, call_udf};

pub(super) fn list_built_in_geo_functions() -> Vec<(&'static str, ScalarFunction)> {
    vec![
        ("st_asbinary", F::custom(st_asbinary)),
        ("st_geomfromwkb", F::custom(st_geomfromwkb)),
        ("st_geogfromwkb", F::custom(st_geogfromwkb)),
        ("st_setsrid", F::unknown("st_setsrid")),
        ("st_srid", F::unknown("st_srid")),
    ]
}

fn st_geomfromwkb(input: ScalarFunctionInput) -> PlanFunctionResult<BoundExpr> {
    let arg = input.arguments.one()?;
    Ok(call_udf(ScalarUDF::from(StGeomFromWKB::new()), vec![arg]))
}

fn st_geogfromwkb(input: ScalarFunctionInput) -> PlanFunctionResult<BoundExpr> {
    let arg = input.arguments.one()?;
    Ok(call_udf(ScalarUDF::from(StGeogFromWKB::new()), vec![arg]))
}

fn st_asbinary(input: ScalarFunctionInput) -> PlanFunctionResult<BoundExpr> {
    let arg = input.arguments.one()?;
    Ok(call_udf(ScalarUDF::from(StAsBinary::new()), vec![arg]))
}
