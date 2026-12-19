// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use datafusion_expr::{Expr, ScalarUDF, expr};
use sail_function::scalar::csv::SchemaOfCsv;
use sail_function::scalar::csv::from_csv::FromCSV;
use sail_function::scalar::csv::to_csv::ToCsv;

use crate::config::DefaultTimestampType;
use crate::error::PlanResult;
use crate::function::common::{ScalarFunction, ScalarFunctionBuilder as F, ScalarFunctionInput};

fn from_csv(
    ScalarFunctionInput {
        mut arguments,
        function_context,
    }: ScalarFunctionInput,
) -> PlanResult<Expr> {
    let tz = function_context.plan_config.session_timezone.clone();
    let timestamp_ntz = matches!(
        function_context.plan_config.default_timestamp_type,
        DefaultTimestampType::TimestampNtz
    );
    // Try to constant-fold the schema argument (index 1) if it's not already a literal.
    // This handles cases like `from_csv(col, schema_of_csv(value))` where the schema
    // is a constant expression that can be evaluated at planning time.
    if let Some(schema_arg) = arguments.get_mut(1)
        && !matches!(schema_arg, expr::Expr::Literal(_, _))
        && let Ok(scalar) = function_context.evaluate_constant(schema_arg.clone())
    {
        *schema_arg = expr::Expr::Literal(scalar, None);
    }
    let udf = ScalarUDF::from(FromCSV::new(tz).with_timestamp_ntz(timestamp_ntz));
    Ok(udf.call(arguments))
}

fn schema_of_csv(input: ScalarFunctionInput) -> PlanResult<Expr> {
    let config = &input.function_context.plan_config;
    let timestamp_ntz = matches!(
        config.default_timestamp_type,
        DefaultTimestampType::TimestampNtz
    );
    let udf = ScalarUDF::from(
        SchemaOfCsv::new()
            .with_session_timezone(Arc::clone(&config.session_timezone))
            .with_timestamp_ntz(timestamp_ntz),
    );
    Ok(udf.call(input.arguments))
}

fn to_csv(
    ScalarFunctionInput {
        arguments,
        function_context,
    }: ScalarFunctionInput,
) -> PlanResult<Expr> {
    // Pass the current session timezone to the `to_csv` UDF.
    // It is used to localize TIMESTAMP (LTZ) values when formatting to CSV,
    // following the same pattern as `from_csv`.
    let tz = function_context.plan_config.session_timezone.clone();
    let udf = ScalarUDF::from(ToCsv::new(tz));
    Ok(udf.call(arguments))
}

pub(super) fn list_built_in_csv_functions() -> Vec<(&'static str, ScalarFunction)> {
    vec![
        ("from_csv", F::custom(from_csv)),
        ("schema_of_csv", F::custom(schema_of_csv)),
        ("to_csv", F::custom(to_csv)),
    ]
}
