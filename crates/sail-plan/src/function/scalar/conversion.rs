// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use datafusion::arrow::datatypes::{DataType, Field, TimeUnit};
use datafusion_expr::expr;
use sail_common_datafusion::utils::items::ItemTaker;

use crate::error::{PlanError, PlanResult};
use crate::function::common::{ScalarFunction, ScalarFunctionInput};
use crate::resolver::PlanResolver;

fn cast_alias(
    name: &'static str,
    target_type: DataType,
    input: ScalarFunctionInput,
) -> PlanResult<expr::Expr> {
    let n = input.arguments.len();
    let Ok(arg) = input.arguments.one() else {
        return Err(PlanError::invalid(format!(
            "[WRONG_NUM_ARGS.WITHOUT_SUGGESTION] The `{name}` requires 1 parameters but the actual number is {n}."
        )));
    };
    let resolver = PlanResolver::new(
        input.function_context.session_context,
        Arc::clone(input.function_context.plan_config),
    );
    resolver.resolve_resolved_cast(
        arg,
        Field::new(name, target_type, true),
        None,
        None,
        false,
        input.function_context.schema,
    )
}

pub(super) fn list_built_in_conversion_functions() -> Vec<(&'static str, ScalarFunction)> {
    use crate::function::common::ScalarFunctionBuilder as F;

    vec![
        (
            "bigint",
            F::custom(|input| cast_alias("bigint", DataType::Int64, input)),
        ),
        (
            "binary",
            F::custom(|input| cast_alias("binary", DataType::Binary, input)),
        ),
        (
            "boolean",
            F::custom(|input| cast_alias("boolean", DataType::Boolean, input)),
        ),
        ("cast", F::unknown("cast")),
        (
            "date",
            F::custom(|input| cast_alias("date", DataType::Date32, input)),
        ),
        (
            "decimal",
            F::custom(|input| cast_alias("decimal", DataType::Decimal128(10, 0), input)),
        ),
        (
            "double",
            F::custom(|input| cast_alias("double", DataType::Float64, input)),
        ),
        (
            "float",
            F::custom(|input| cast_alias("float", DataType::Float32, input)),
        ),
        (
            "int",
            F::custom(|input| cast_alias("int", DataType::Int32, input)),
        ),
        (
            "smallint",
            F::custom(|input| cast_alias("smallint", DataType::Int16, input)),
        ),
        (
            "string",
            F::custom(|input| cast_alias("string", DataType::Utf8, input)),
        ),
        (
            "time",
            F::custom(|input| cast_alias("time", DataType::Time64(TimeUnit::Microsecond), input)),
        ),
        (
            "timestamp",
            F::custom(|input| {
                cast_alias(
                    "timestamp",
                    DataType::Timestamp(TimeUnit::Microsecond, Some(Arc::from("UTC"))),
                    input,
                )
            }),
        ),
        (
            "tinyint",
            F::custom(|input| cast_alias("tinyint", DataType::Int8, input)),
        ),
    ]
}
