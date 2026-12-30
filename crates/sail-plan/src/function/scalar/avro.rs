// SPDX-License-Identifier: Apache-2.0

use datafusion_expr::{Expr, ScalarUDF};
use sail_common_datafusion::literal::LiteralEvaluator;
use sail_function::scalar::avro::from_avro::FromAvro;
use sail_function::scalar::avro::schema_of_avro::SchemaOfAvro;
use sail_function::scalar::avro::to_avro::ToAvro;

use crate::error::PlanResult;
use crate::function::common::{ScalarFunction, ScalarFunctionBuilder as F, ScalarFunctionInput};

fn from_avro(
    ScalarFunctionInput {
        mut arguments,
        function_context,
    }: ScalarFunctionInput,
) -> PlanResult<Expr> {
    let timezone = function_context.plan_config.session_timezone.clone();
    // The schema must be known at planning time to give the result its type, so fold a constant
    // expression such as `concat('{...', '}')` into a literal.
    if arguments.len() >= 2
        && !matches!(&arguments[1], Expr::Literal(_, _))
        && let Ok(scalar) = LiteralEvaluator::new().evaluate(&arguments[1])
    {
        arguments[1] = Expr::Literal(scalar, None);
    }
    Ok(ScalarUDF::from(FromAvro::new(timezone)).call(arguments))
}

pub(super) fn list_built_in_avro_functions() -> Vec<(&'static str, ScalarFunction)> {
    vec![
        ("from_avro", F::custom(from_avro)),
        ("schema_of_avro", F::udf(SchemaOfAvro::new())),
        ("to_avro", F::udf(ToAvro::new())),
    ]
}
