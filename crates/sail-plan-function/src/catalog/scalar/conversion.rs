// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use datafusion::arrow::datatypes::{DataType, TimeUnit};
use datafusion_expr::ScalarUDF;
use sail_common_datafusion::utils::items::ItemTaker;
use sail_function::scalar::conversion::to_string::ToUtf8;
use sail_function::scalar::datetime::date::Date;
use sail_function::scalar::datetime::time::Time;

use super::datetime::to_timestamp;
use crate::catalog::common::{ScalarFunction, ScalarFunctionInput};
use crate::catalog::error::PlanResult;
use crate::expr::{FunctionExpr, call_udf, cast};

pub(crate) fn cast_to_date(input: ScalarFunctionInput) -> PlanResult<FunctionExpr> {
    let arg = input.arguments.one()?;
    let data_type = arg.data_type(input.function_context.type_ctx)?;
    if matches!(
        data_type,
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View
    ) {
        Ok(call_udf(ScalarUDF::from(Date::new(false)), vec![arg]))
    } else {
        Ok(cast(arg, DataType::Date32))
    }
}

fn cast_to_time(input: ScalarFunctionInput) -> PlanResult<FunctionExpr> {
    let arg = input.arguments.one()?;
    let data_type = arg.data_type(input.function_context.type_ctx)?;
    if matches!(
        data_type,
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View
    ) {
        Ok(call_udf(ScalarUDF::from(Time::new(false)), vec![arg]))
    } else {
        Ok(cast(arg, DataType::Time64(TimeUnit::Microsecond)))
    }
}

fn cast_to_timestamp(input: ScalarFunctionInput) -> PlanResult<FunctionExpr> {
    if input.arguments.len() != 1 {
        return Err(crate::catalog::error::PlanError::invalid(
            "timestamp requires 1 argument",
        ));
    }
    to_timestamp(input, false)
}

fn cast_to_string(input: ScalarFunctionInput) -> PlanResult<FunctionExpr> {
    let value = input.arguments.one()?;
    let data_type = value.data_type(input.function_context.type_ctx)?;
    if matches!(
        data_type,
        DataType::Timestamp(_, _)
            | DataType::List(_)
            | DataType::LargeList(_)
            | DataType::FixedSizeList(_, _)
            | DataType::Struct(_)
            | DataType::Map(_, _)
    ) {
        let timezone = Arc::clone(&input.function_context.plan_config.session_timezone);
        Ok(call_udf(
            ScalarUDF::from(ToUtf8::new().with_timezone(Some(timezone))),
            vec![value],
        ))
    } else {
        Ok(cast(value, DataType::Utf8))
    }
}

pub(super) fn list_built_in_conversion_functions() -> Vec<(&'static str, ScalarFunction)> {
    use crate::catalog::common::ScalarFunctionBuilder as F;

    vec![
        ("bigint", F::cast(DataType::Int64)),
        ("binary", F::cast(DataType::Binary)),
        ("boolean", F::cast(DataType::Boolean)),
        ("cast", F::unknown("cast")),
        ("date", F::custom(cast_to_date)),
        ("decimal", F::cast(DataType::Decimal128(10, 0))),
        ("double", F::cast(DataType::Float64)),
        ("float", F::cast(DataType::Float32)),
        ("int", F::cast(DataType::Int32)),
        ("smallint", F::cast(DataType::Int16)),
        ("string", F::custom(cast_to_string)),
        ("time", F::custom(cast_to_time)),
        ("timestamp", F::custom(cast_to_timestamp)),
        ("tinyint", F::cast(DataType::Int8)),
    ]
}
