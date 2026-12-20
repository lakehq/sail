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

fn cast_alias_fn(name: &'static str, target_type: DataType) -> ScalarFunction {
    crate::function::common::ScalarFunctionBuilder::custom(move |input| {
        cast_alias(name, target_type.clone(), input)
    })
}

pub(super) fn list_built_in_conversion_functions() -> Vec<(&'static str, ScalarFunction)> {
    use crate::function::common::ScalarFunctionBuilder as F;

    vec![
        ("bigint", cast_alias_fn("bigint", DataType::Int64)),
        ("binary", cast_alias_fn("binary", DataType::Binary)),
        ("boolean", cast_alias_fn("boolean", DataType::Boolean)),
        ("cast", F::unknown("cast")),
        ("date", cast_alias_fn("date", DataType::Date32)),
        (
            "decimal",
            cast_alias_fn("decimal", DataType::Decimal128(10, 0)),
        ),
        ("double", cast_alias_fn("double", DataType::Float64)),
        ("float", cast_alias_fn("float", DataType::Float32)),
        ("int", cast_alias_fn("int", DataType::Int32)),
        ("smallint", cast_alias_fn("smallint", DataType::Int16)),
        ("string", cast_alias_fn("string", DataType::Utf8)),
        (
            "time",
            cast_alias_fn("time", DataType::Time64(TimeUnit::Microsecond)),
        ),
        (
            "timestamp",
            cast_alias_fn(
                "timestamp",
                DataType::Timestamp(TimeUnit::Microsecond, Some(Arc::from("UTC"))),
            ),
        ),
        ("tinyint", cast_alias_fn("tinyint", DataType::Int8)),
    ]
}
