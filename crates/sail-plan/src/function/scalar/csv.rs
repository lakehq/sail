// SPDX-License-Identifier: Apache-2.0

use datafusion_expr::{Expr, ScalarUDF, expr};
use sail_common_datafusion::literal::LiteralEvaluator;
use sail_function::scalar::csv::SchemaOfCsv;
use sail_function::scalar::csv::from_csv::FromCSV;
use sail_function::scalar::csv::to_csv::ToCsv;

use crate::error::PlanResult;
use crate::function::common::{ScalarFunction, ScalarFunctionBuilder as F, ScalarFunctionInput};

fn from_csv(
    ScalarFunctionInput {
        mut arguments,
        function_context,
    }: ScalarFunctionInput,
) -> PlanResult<Expr> {
    let config = &function_context.plan_config;
    // Try to constant-fold the schema argument (index 1) if it's not already a literal.
    // This handles cases like `from_csv(col, schema_of_csv(value))` where the schema
    // is a constant expression that can be evaluated at planning time.
    if let Some(schema_arg) = arguments.get_mut(1)
        && !matches!(schema_arg, expr::Expr::Literal(_, _))
    {
        let evaluator = LiteralEvaluator::with_config_options(std::sync::Arc::clone(
            function_context.session_context.copied_config().options(),
        ));
        if let Ok(scalar) = evaluator.evaluate(schema_arg) {
            *schema_arg = expr::Expr::Literal(scalar, None);
        }
    }
    let udf = ScalarUDF::from(
        FromCSV::new(config.session_timezone.clone()).with_timestamp_ntz(config.is_timestamp_ntz()),
    );
    Ok(udf.call(arguments))
}

fn schema_of_csv(input: ScalarFunctionInput) -> PlanResult<Expr> {
    let udf = ScalarUDF::from(
        SchemaOfCsv::new()
            .with_timestamp_ntz(input.function_context.plan_config.is_timestamp_ntz()),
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
