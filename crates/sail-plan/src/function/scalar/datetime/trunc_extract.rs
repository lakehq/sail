// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use datafusion::arrow::compute::kernels::cast_utils::IntervalUnit as DatePartUnit;
use datafusion::arrow::datatypes::{DataType, TimeUnit};
use datafusion::functions::expr_fn;
use datafusion_expr::expr::Expr;
use datafusion_expr::{ExprSchemable, ScalarUDF, cast, lit};
use sail_common_datafusion::data_type::unwrap_dictionary_and_ree;
use sail_common_datafusion::metadata::field_spark_interval_metadata_raw;
use sail_common_datafusion::utils::items::ItemTaker;
use sail_function::scalar::datetime::date::Date;
use sail_function::scalar::datetime::date_part::DatePart;
use sail_function::scalar::datetime::date_trunc::DateTrunc;
use sail_function::scalar::datetime::time_trunc::TimeTrunc;
use sail_function::scalar::datetime::timestamp_cast::TimestampUnitDownscale;
use sail_function::scalar::datetime::year::Year;
use sail_python_udf::udf::expr_contains_python_udf;

use super::{calendar_date_argument, session_timestamp};
use crate::error::{PlanError, PlanResult};
use crate::function::common::{
    FunctionContextInput, ScalarFunction, ScalarFunctionBuilder as F, ScalarFunctionInput,
};

pub(super) fn integer_part(expr: Expr, part: &str, timezone: Option<Arc<str>>) -> Expr {
    cast(
        ScalarUDF::from(DatePart::integer().with_timezone(timezone))
            .call(vec![lit(part.to_uppercase()), expr]),
        DataType::Int32,
    )
}

pub(super) fn date_udf(mut input: ScalarFunctionInput, udf: ScalarUDF) -> PlanResult<Expr> {
    if let Some(value) = input.arguments.first_mut() {
        *value = calendar_date_argument(value.clone(), &input.function_context)?;
    }
    Ok(udf.call(input.arguments))
}

fn date_part_argument(
    value: Expr,
    part: Option<&str>,
    context: &FunctionContextInput,
) -> PlanResult<(Expr, Option<Arc<str>>)> {
    let (_, field) = value.to_field(context.schema)?;
    let qualifier = field_spark_interval_metadata_raw(&field).map(Arc::from);
    if part.is_some_and(|p| p.trim_matches(['\'', '"']).eq_ignore_ascii_case("epoch")) {
        let dt = value.get_type(context.schema)?;
        if unwrap_dictionary_and_ree(&dt).is_string() {
            return Ok((session_timestamp(value, context)?, qualifier));
        }
        return Ok((value, qualifier));
    }
    let dt = value.get_type(context.schema)?;
    let value = if unwrap_dictionary_and_ree(&dt).is_string()
        && part.is_some_and(|p| {
            matches!(
                p.parse::<DatePartUnit>(),
                Ok(DatePartUnit::Hour | DatePartUnit::Minute | DatePartUnit::Second)
            )
        }) {
        session_timestamp(value, context)?
    } else if part.is_some() {
        calendar_date_argument(value, context)?
    } else {
        value
    };
    Ok((value, qualifier))
}

fn session_date_part(input: ScalarFunctionInput, part: &str) -> PlanResult<Expr> {
    let value = input.arguments.one()?;
    let context = &input.function_context;
    let (value, qualifier) = date_part_argument(value, Some(part), context)?;
    let timezone = Some(Arc::clone(&context.plan_config.session_timezone));
    if let Some(qualifier) = qualifier {
        Ok(cast(
            ScalarUDF::from(
                DatePart::integer()
                    .with_timezone(timezone)
                    .with_interval_qualifier(Some(qualifier)),
            )
            .call(vec![lit(part.to_uppercase()), value]),
            DataType::Int32,
        ))
    } else {
        Ok(integer_part(value, part, timezone))
    }
}

fn date_part(input: ScalarFunctionInput) -> PlanResult<Expr> {
    let (mut part, date) = input.arguments.two()?;
    if !matches!(&part, Expr::Literal(_, _))
        && !part.is_volatile()
        && !expr_contains_python_udf(&part)?
        && let Ok(value) = input.function_context.evaluate_constant(part.clone())
    {
        part = Expr::Literal(value, None);
    }
    let field = match &part {
        Expr::Literal(value, _) => value.try_as_str().flatten(),
        _ => None,
    };
    let (date, qualifier) = date_part_argument(date, field, &input.function_context)?;
    let timezone = Some(Arc::clone(
        &input.function_context.plan_config.session_timezone,
    ));
    let udf = ScalarUDF::from(
        DatePart::new()
            .with_timezone(timezone)
            .with_interval_qualifier(qualifier),
    );
    match field.map(str::to_ascii_uppercase).as_deref() {
        Some("DOW" | "DAYOFWEEK") => Ok(udf.call(vec![lit("DOW"), date]) + lit(1)),
        Some("DOW_ISO" | "DAYOFWEEK_ISO") => Ok(udf.call(vec![lit("ISODOW"), date])),
        _ => Ok(udf.call(vec![part, date])),
    }
}

fn trunc(input: ScalarFunctionInput) -> PlanResult<Expr> {
    let (date, part) = input.arguments.two()?;
    let context = &input.function_context;
    let session_tz = Arc::clone(&context.plan_config.session_timezone);
    let ansi_mode = context.plan_config.ansi_mode;
    let dt = date.get_type(context.schema)?;
    let raw = unwrap_dictionary_and_ree(&dt);
    let date_arg = if raw.is_string() {
        ScalarUDF::from(
            Date::with_timezone(!ansi_mode, Some(Arc::clone(&session_tz)))
                .with_ansi_mode(ansi_mode),
        )
        .call(vec![date])
    } else if matches!(raw, DataType::Timestamp(_, Some(_)) | DataType::Date64) {
        ScalarUDF::from(Date::with_timezone(false, Some(Arc::clone(&session_tz)))).call(vec![date])
    } else if matches!(raw, DataType::Date32) && &dt == raw {
        date
    } else {
        cast(date, DataType::Date32)
    };
    Ok(
        ScalarUDF::from(DateTrunc::new().with_timezone(Some(session_tz)))
            .call(vec![part, date_arg]),
    )
}

fn date_trunc(input: ScalarFunctionInput) -> PlanResult<Expr> {
    let (part, timestamp) = input.arguments.two()?;
    let context = &input.function_context;
    let session_tz = Arc::clone(&context.plan_config.session_timezone);
    let timestamp = session_timestamp(timestamp, context)?;
    let truncated = ScalarUDF::from(DateTrunc::new().with_timezone(Some(session_tz)))
        .call(vec![part, timestamp]);
    match truncated.get_type(context.schema)? {
        DataType::Timestamp(TimeUnit::Microsecond, _) => Ok(truncated),
        DataType::Timestamp(TimeUnit::Nanosecond, tz) => Ok(ScalarUDF::from(
            TimestampUnitDownscale::new(TimeUnit::Microsecond, tz.is_some()),
        )
        .call(vec![truncated])),
        DataType::Timestamp(_, tz) => Ok(cast(
            truncated,
            DataType::Timestamp(TimeUnit::Microsecond, tz),
        )),
        other => Err(PlanError::InternalError(format!(
            "date_trunc expected a timestamp result, got {other:?}"
        ))),
    }
}

fn date_to_char(input: ScalarFunctionInput, format: &str) -> PlanResult<Expr> {
    let value = calendar_date_argument(input.arguments.one()?, &input.function_context)?;
    let dt = value.get_type(input.function_context.schema)?;
    let value = match unwrap_dictionary_and_ree(&dt) {
        DataType::Timestamp(_, Some(_)) | DataType::Date64 => ScalarUDF::from(Date::with_timezone(
            false,
            Some(Arc::clone(
                &input.function_context.plan_config.session_timezone,
            )),
        ))
        .call(vec![value]),
        DataType::Timestamp(_, None) => cast(value, DataType::Date32),
        _ => value,
    };
    Ok(expr_fn::to_char(value, lit(format)))
}

pub(super) fn list_functions() -> Vec<(&'static str, ScalarFunction)> {
    vec![
        ("date_part", F::custom(date_part)),
        ("date_trunc", F::custom(date_trunc)),
        ("datepart", F::custom(date_part)),
        ("day", F::custom(|input| session_date_part(input, "DAY"))),
        ("dayname", F::custom(|input| date_to_char(input, "%a"))),
        (
            "dayofmonth",
            F::custom(|input| session_date_part(input, "DAY")),
        ),
        (
            "dayofweek",
            F::custom(|input| Ok(session_date_part(input, "DOW")? + lit(1))),
        ),
        (
            "dayofyear",
            F::custom(|input| session_date_part(input, "DOY")),
        ),
        ("extract", F::custom(date_part)),
        ("hour", F::custom(|input| session_date_part(input, "HOUR"))),
        (
            "minute",
            F::custom(|input| session_date_part(input, "MINUTE")),
        ),
        (
            "month",
            F::custom(|input| session_date_part(input, "MONTH")),
        ),
        ("monthname", F::custom(|input| date_to_char(input, "%b"))),
        (
            "quarter",
            F::custom(|input| session_date_part(input, "QUARTER")),
        ),
        (
            "second",
            F::custom(|input| session_date_part(input, "SECOND")),
        ),
        ("time_trunc", F::udf(TimeTrunc::new())),
        ("trunc", F::custom(trunc)),
        (
            "weekday",
            F::custom(|input| Ok((session_date_part(input, "DOW")? + lit(6)) % lit(7))),
        ),
        (
            "weekofyear",
            F::custom(|input| Ok(cast(date_to_char(input, "%V")?, DataType::Int32))),
        ),
        (
            "year",
            F::custom(|input| date_udf(input, ScalarUDF::from(Year::new()))),
        ),
        ("years", F::custom(|input| session_date_part(input, "YEAR"))),
    ]
}
