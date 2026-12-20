// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use datafusion::arrow::compute::can_cast_types;
use datafusion::arrow::datatypes::{DataType, TimeUnit};
use datafusion_common::DFSchemaRef;
use datafusion_expr::expr::{self, Expr};
use datafusion_expr::{ExprSchemable, HigherOrderUDF, ScalarUDF, cast, lit};
use sail_common_datafusion::data_type::unwrap_dictionary_and_ree;
use sail_common_datafusion::utils::items::ItemTaker;
use sail_common_datafusion::variant::is_variant_storage_field;
use sail_function::scalar::datetime::convert_tz::{ConvertTz, ConvertTzLazy};
use sail_function::scalar::datetime::timestamp::Timestamp;
use sail_function::scalar::datetime::timestamp_cast::{
    cast_timestamp_ntz_to_ltz, session_wall_clock,
};
use sail_function::scalar::variant::variant_get::VariantGet;
use sail_python_udf::udf::expr_contains_python_udf;

use super::super::lambda::lambda_with_fresh_parameter;
use crate::error::{PlanError, PlanResult};
use crate::function::common::{
    ScalarFunction, ScalarFunctionBuilder as F, ScalarFunctionInput,
    expr_contains_spark_cast_to_variant,
};

fn current_timezone(input: ScalarFunctionInput) -> PlanResult<Expr> {
    let session_tz = lit(input
        .function_context
        .plan_config
        .session_timezone_id
        .to_string());
    input.arguments.zero()?;
    Ok(session_tz)
}

fn coerce_timezone_arg(
    expr: Expr,
    fn_name: &str,
    schema: &DFSchemaRef,
    session_tz: &Arc<str>,
) -> PlanResult<Expr> {
    let field = expr.to_field(schema)?.1;
    if is_variant_storage_field(field.as_ref()) {
        return Ok(
            ScalarUDF::from(VariantGet::new(false, Arc::clone(session_tz))).call(vec![
                expr,
                lit("$"),
                lit("string"),
            ]),
        );
    }
    let raw = unwrap_dictionary_and_ree(field.data_type());
    if raw.is_nested() || !can_cast_types(raw, &DataType::Utf8) {
        return Err(PlanError::invalid(format!(
            "[DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE] `{fn_name}` requires STRING time zone type, got {raw}"
        )));
    }
    if raw.is_string() || raw.is_null() {
        Ok(expr)
    } else {
        Ok(cast(expr, DataType::Utf8))
    }
}

fn ntz_timestamp_argument(
    ts: Expr,
    session_tz: &Arc<str>,
    schema: &DFSchemaRef,
    ansi_mode: bool,
) -> PlanResult<Expr> {
    let field = ts.to_field(schema)?.1;
    if is_variant_storage_field(field.as_ref()) {
        return Ok(
            ScalarUDF::from(VariantGet::new(false, Arc::clone(session_tz))).call(vec![
                ts,
                lit("$"),
                lit("timestamp_ntz"),
            ]),
        );
    }
    let dt = field.data_type();
    let raw = unwrap_dictionary_and_ree(dt);
    match raw {
        DataType::Timestamp(unit, Some(_)) => {
            let unpacked = if dt == raw { ts } else { cast(ts, raw.clone()) };
            Ok(session_wall_clock(
                unpacked,
                *unit,
                &DataType::Timestamp(TimeUnit::Microsecond, None),
                session_tz,
            ))
        }
        DataType::Timestamp(_, None) => Ok(ts),
        DataType::Date32 | DataType::Date64 => Ok(ScalarUDF::from(
            Timestamp::try_new(Some(Arc::clone(session_tz)), ansi_mode, false)?.with_is_ltz(false),
        )
        .call(vec![ts])),
        DataType::Null => Ok(cast(ts, DataType::Timestamp(TimeUnit::Microsecond, None))),
        ty if ty.is_string() => Ok(ScalarUDF::from(
            Timestamp::try_new(Some(Arc::clone(session_tz)), ansi_mode, false)?.with_is_ltz(false),
        )
        .call(vec![ts])),
        x => Err(PlanError::invalid(format!(
            "[DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE] invalid NTZ timestamp type: {x:?}"
        ))),
    }
}

fn convert_timezone(input: ScalarFunctionInput) -> PlanResult<Expr> {
    let session_tz = Arc::clone(&input.function_context.plan_config.session_timezone);
    let schema = input.function_context.schema;
    let args = input.arguments;
    let (from_tz, to_tz, ts) = match args.len() {
        3 => {
            let (from_tz, to_tz, ts) = args.three()?;
            (
                coerce_timezone_arg(from_tz, "convert_timezone", schema, &session_tz)?,
                coerce_timezone_arg(to_tz, "convert_timezone", schema, &session_tz)?,
                ts,
            )
        }
        2 => {
            let (to_tz, ts) = args.two()?;
            (
                lit(session_tz.to_string()),
                coerce_timezone_arg(to_tz, "convert_timezone", schema, &session_tz)?,
                ts,
            )
        }
        _ => {
            return Err(PlanError::invalid(format!(
                "convert_timezone takes 2 or 3 arguments, got {args:?}"
            )));
        }
    };
    let ts = ntz_timestamp_argument(
        ts,
        &session_tz,
        schema,
        input.function_context.plan_config.ansi_mode,
    )?;
    let requires_scalar_evaluation =
        [&from_tz, &to_tz, &ts]
            .into_iter()
            .try_fold(false, |found, argument| {
                if found {
                    PlanResult::Ok(true)
                } else {
                    Ok(expr_contains_python_udf(argument)?
                        || expr_contains_spark_cast_to_variant(argument)?)
                }
            })?;
    if requires_scalar_evaluation {
        Ok(ScalarUDF::from(ConvertTz::new()).call(vec![from_tz, to_tz, ts]))
    } else {
        let arguments = [from_tz, to_tz, ts]
            .into_iter()
            .map(|argument| lambda_with_fresh_parameter(argument, "_convert_tz"))
            .collect::<PlanResult<Vec<_>>>()?;
        Ok(Expr::HigherOrderFunction(expr::HigherOrderFunction::new(
            Arc::new(HigherOrderUDF::new_from_impl(ConvertTzLazy::new(
                ConvertTz::new(),
            ))),
            arguments,
        )))
    }
}

fn utc_instant_timestamp_argument(
    ts: Expr,
    schema: &DFSchemaRef,
    session_tz: &Arc<str>,
    ansi_mode: bool,
) -> PlanResult<Expr> {
    let field = ts.to_field(schema)?.1;
    if is_variant_storage_field(field.as_ref()) {
        return Ok(
            ScalarUDF::from(VariantGet::new(false, Arc::clone(session_tz))).call(vec![
                ts,
                lit("$"),
                lit("timestamp"),
            ]),
        );
    }
    let dt = field.data_type();
    let raw = unwrap_dictionary_and_ree(dt);
    match raw {
        DataType::Timestamp(_, Some(_)) => Ok(ts),
        DataType::Timestamp(_, None) => {
            let unpacked = if dt == raw { ts } else { cast(ts, raw.clone()) };
            Ok(cast_timestamp_ntz_to_ltz(unpacked, session_tz, false))
        }
        DataType::Date32 | DataType::Date64 => Ok(ScalarUDF::from(
            Timestamp::try_new(Some(Arc::clone(session_tz)), ansi_mode, false)?.with_is_ltz(true),
        )
        .call(vec![ts])),
        DataType::Null => Ok(cast(
            ts,
            DataType::Timestamp(TimeUnit::Microsecond, Some(Arc::from("UTC"))),
        )),
        ty if ty.is_string() => Ok(ScalarUDF::from(
            Timestamp::try_new(Some(Arc::clone(session_tz)), ansi_mode, false)?.with_is_ltz(true),
        )
        .call(vec![ts])),
        x => Err(PlanError::invalid(format!(
            "[DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE] invalid UTC timestamp type: {x:?}"
        ))),
    }
}

fn from_utc_timestamp(input: ScalarFunctionInput) -> PlanResult<Expr> {
    let session_tz = Arc::clone(&input.function_context.plan_config.session_timezone);
    let schema = input.function_context.schema;
    let (ts, to_tz) = input.arguments.two()?;
    let to_tz = coerce_timezone_arg(to_tz, "from_utc_timestamp", schema, &session_tz)?;
    let ts = utc_instant_timestamp_argument(
        ts,
        schema,
        &session_tz,
        input.function_context.plan_config.ansi_mode,
    )?;
    Ok(ScalarUDF::from(ConvertTz::new_with_ltz_output()).call(vec![lit("UTC"), to_tz, ts]))
}

fn to_utc_timestamp(input: ScalarFunctionInput) -> PlanResult<Expr> {
    let session_tz = Arc::clone(&input.function_context.plan_config.session_timezone);
    let schema = input.function_context.schema;
    let (ts, from_tz) = input.arguments.two()?;
    let from_tz = coerce_timezone_arg(from_tz, "to_utc_timestamp", schema, &session_tz)?;
    let ts = utc_instant_timestamp_argument(
        ts,
        schema,
        &session_tz,
        input.function_context.plan_config.ansi_mode,
    )?;
    Ok(ScalarUDF::from(ConvertTz::new_with_ltz_output()).call(vec![from_tz, lit("UTC"), ts]))
}

pub(super) fn list_functions() -> Vec<(&'static str, ScalarFunction)> {
    vec![
        ("convert_timezone", F::custom(convert_timezone)),
        ("current_timezone", F::custom(current_timezone)),
        ("from_utc_timestamp", F::custom(from_utc_timestamp)),
        ("to_utc_timestamp", F::custom(to_utc_timestamp)),
    ]
}
