// SPDX-License-Identifier: Apache-2.0

use datafusion_expr::ScalarUDF;
use sail_function::scalar::csv::SchemaOfCsv;
use sail_function::scalar::csv::from_csv::FromCSV;
use sail_function::scalar::csv::to_csv::ToCsv;

use crate::builtin::common::{ScalarFunction, ScalarFunctionBuilder as F, ScalarFunctionInput};
use crate::error::PlanFunctionResult;
use crate::kernel::{BoundExpr, call_udf};

fn from_csv(
    ScalarFunctionInput {
        arguments,
        function_context,
    }: ScalarFunctionInput,
) -> PlanFunctionResult<BoundExpr> {
    let tz = function_context.plan_config.session_timezone.clone();
    Ok(call_udf(ScalarUDF::from(FromCSV::new(tz)), arguments))
}

fn to_csv(
    ScalarFunctionInput {
        arguments,
        function_context,
    }: ScalarFunctionInput,
) -> PlanFunctionResult<BoundExpr> {
    let tz = function_context.plan_config.session_timezone.clone();
    Ok(call_udf(ScalarUDF::from(ToCsv::new(tz)), arguments))
}

pub(super) fn list_built_in_csv_functions() -> Vec<(&'static str, ScalarFunction)> {
    vec![
        ("from_csv", F::custom(from_csv)),
        ("schema_of_csv", F::udf(SchemaOfCsv::new())),
        ("to_csv", F::custom(to_csv)),
    ]
}
