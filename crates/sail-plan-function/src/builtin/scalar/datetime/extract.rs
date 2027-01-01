// SPDX-License-Identifier: Apache-2.0

use datafusion::arrow::compute::kernels::cast_utils;
use datafusion::arrow::datatypes::{DataType, TimeUnit};
use datafusion_expr::ScalarUDF;
use sail_common::utils::datetime::is_fixed_zero_offset_timezone;
use sail_common_datafusion::utils::items::ItemTaker;
use sail_function::scalar::datetime::date_part::DatePart;
use sail_function::scalar::datetime::date_trunc::DateTrunc;
use sail_function::scalar::datetime::next_day::NextDay;

use crate::builtin::common::{FunctionContextInput, ScalarFunctionInput};
use crate::builtin::scalar::datetime::utils::{
    cast_timestamp_ltz_to_ntz, cast_timestamp_ntz_to_ltz, with_session_timezone_label,
};
use crate::builtin::scalar::datetime::{calendar_date_argument, integer_part, session_timestamp};
use crate::error::{PlanFunctionError, PlanFunctionResult};
use crate::kernel::{BoundExpr, builtin, call_udf, case_expr, cast, lit, private_cast};

pub(super) fn date_udf(
    mut input: ScalarFunctionInput,
    udf: ScalarUDF,
) -> PlanFunctionResult<BoundExpr> {
    if let Some(value) = input.arguments.first_mut() {
        *value = calendar_date_argument(value.clone(), &input.function_context)?;
    }
    Ok(call_udf(udf, input.arguments))
}

pub(super) fn session_date_part(
    input: ScalarFunctionInput,
    part: &str,
) -> PlanFunctionResult<BoundExpr> {
    let value = input.arguments.one()?;
    let context = &input.function_context;
    let value = date_part_argument(value, Some(part), context)?;
    Ok(integer_part(value, part))
}

pub(super) fn date_part(input: ScalarFunctionInput) -> PlanFunctionResult<BoundExpr> {
    let (part, date) = input.arguments.two()?;
    let field = part.as_str_literal().map(str::to_owned);
    let date = date_part_argument(date, field.as_deref(), &input.function_context)?;
    let udf = ScalarUDF::from(DatePart::new());
    match field.as_deref().map(str::to_ascii_uppercase).as_deref() {
        Some("DOW" | "DAYOFWEEK") => Ok(call_udf(udf, vec![lit("DOW"), date]) + lit(1)),
        Some("DOW_ISO" | "DAYOFWEEK_ISO") => Ok(call_udf(udf, vec![lit("ISODOW"), date])),
        _ => Ok(call_udf(udf, vec![part, date])),
    }
}

pub(super) fn trunc(input: ScalarFunctionInput) -> PlanFunctionResult<BoundExpr> {
    let (date, part) = input.arguments.two()?;
    let date = date_part_argument(date, Some("day"), &input.function_context)?;
    Ok(cast(
        builtin::date_trunc(trunc_part_conversion(part), date),
        DataType::Date32,
    ))
}

pub(super) fn date_trunc(input: ScalarFunctionInput) -> PlanFunctionResult<BoundExpr> {
    let (part, timestamp) = input.arguments.two()?;
    let timestamp = with_session_timezone_label(
        session_timestamp(timestamp, &input.function_context)?,
        &input.function_context.plan_config.session_timezone_label(),
    )?;
    let context = &input.function_context;
    let timestamp = if needs_wall_clock(context) {
        cast_timestamp_ltz_to_ntz(timestamp, &context.plan_config.session_timezone, false)
    } else {
        timestamp
    };
    let truncated = call_udf(
        ScalarUDF::from(DateTrunc::new()),
        vec![trunc_part_conversion(part), timestamp],
    );
    let truncated = match truncated.data_type()? {
        DataType::Timestamp(TimeUnit::Microsecond, _) => truncated,
        DataType::Timestamp(_, tz) => {
            private_cast(truncated, DataType::Timestamp(TimeUnit::Microsecond, tz))
        }
        other => {
            return Err(PlanFunctionError::InternalError(format!(
                "date_trunc expected a timestamp result, got {other:?}"
            )));
        }
    };
    Ok(if needs_wall_clock(context) {
        cast_timestamp_ntz_to_ltz(truncated, &context.plan_config.session_timezone, false)
    } else {
        truncated
    })
}

pub(super) fn next_day(input: ScalarFunctionInput) -> PlanFunctionResult<BoundExpr> {
    let ansi_mode = input.function_context.plan_config.ansi_mode;
    let udf = ScalarUDF::from(NextDay::new(ansi_mode));
    date_udf(input, udf)
}

fn date_part_argument(
    value: BoundExpr,
    part: Option<&str>,
    context: &FunctionContextInput,
) -> PlanFunctionResult<BoundExpr> {
    if part.is_some_and(|p| p.trim_matches(['\'', '"']).eq_ignore_ascii_case("epoch")) {
        return Ok(value);
    }
    let value = if value.data_type()?.is_string()
        && part.is_some_and(|p| {
            matches!(
                p.parse::<cast_utils::IntervalUnit>(),
                Ok(cast_utils::IntervalUnit::Hour
                    | cast_utils::IntervalUnit::Minute
                    | cast_utils::IntervalUnit::Second)
            )
        }) {
        session_timestamp(value, context)?
    } else if part.is_some() {
        calendar_date_argument(value, context)?
    } else {
        value
    };
    let timezone = &context.plan_config.session_timezone;
    let label = context.plan_config.session_timezone_label();
    if needs_wall_clock(context) && matches!(value.data_type()?, DataType::Timestamp(_, Some(_))) {
        return Ok(cast_timestamp_ltz_to_ntz(value, timezone, false));
    }
    with_session_timezone_label(value, &label)
}

fn needs_wall_clock(context: &FunctionContextInput) -> bool {
    context.plan_config.session_timezone_label().as_ref() == "UTC"
        && !is_fixed_zero_offset_timezone(&context.plan_config.session_timezone)
}

fn trunc_part_conversion(part: BoundExpr) -> BoundExpr {
    case_expr(
        None,
        vec![
            (
                part.clone()
                    .ilike(lit("mon"))
                    .or(part.clone().ilike(lit("mm"))),
                lit("month"),
            ),
            (
                part.clone()
                    .ilike(lit("yy"))
                    .or(part.clone().ilike(lit("yyyy"))),
                lit("year"),
            ),
            (part.clone().ilike(lit("dd")), lit("day")),
        ],
        Some(part),
    )
}
