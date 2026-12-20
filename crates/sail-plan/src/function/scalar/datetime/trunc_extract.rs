// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use datafusion::arrow::datatypes::{DataType, TimeUnit};
use datafusion_expr::expr::Expr;
use datafusion_expr::{ExprSchemable, ScalarUDF, cast, lit};
use sail_common_datafusion::data_type::unwrap_dictionary_and_ree;
use sail_common_datafusion::metadata::field_spark_interval_metadata_raw;
use sail_common_datafusion::utils::items::ItemTaker;
use sail_common_datafusion::variant::is_variant_storage_field;
use sail_function::scalar::datetime::date::Date;
use sail_function::scalar::datetime::date_arithmetic::{DayName, MonthName, WeekOfYear};
use sail_function::scalar::datetime::date_part::DatePart;
use sail_function::scalar::datetime::date_trunc::DateTrunc;
use sail_function::scalar::datetime::time::Time;
use sail_function::scalar::datetime::time_trunc::TimeTrunc;
use sail_function::scalar::datetime::timestamp_cast::cast_timestamp_ntz_to_ltz;
use sail_function::scalar::datetime::year::Year;
use sail_function::scalar::variant::variant_get::VariantGet;
use sail_python_udf::udf::expr_contains_python_udf;

use super::{calendar_date_argument, session_timestamp};
use crate::error::{PlanError, PlanResult};
use crate::function::common::{
    FunctionContextInput, ScalarFunction, ScalarFunctionBuilder as F, ScalarFunctionInput,
};

fn integer_part(expr: Expr, part: &str, timezone: Option<Arc<str>>) -> Expr {
    ScalarUDF::from(DatePart::integer().with_timezone(timezone))
        .call(vec![lit(part.to_uppercase()), expr])
}

/// Coerces `String`, `Timestamp(_, Some(_) | None)`, and `Date64` arguments to calendar `DATE`
/// in `session_timezone` via Sail's `Date` UDF (preserving `Date32` / `Date64` when already `DATE`).
pub(super) fn coerce_to_session_date(
    value: Expr,
    context: &FunctionContextInput,
    preserve_date64: bool,
) -> PlanResult<Expr> {
    let dt = value.get_type(context.schema)?;
    let raw = unwrap_dictionary_and_ree(&dt);
    let session_tz = Arc::clone(&context.plan_config.session_timezone);
    let ansi_mode = context.plan_config.ansi_mode;
    if raw.is_string() {
        Ok(ScalarUDF::from(
            Date::with_timezone(!ansi_mode, Some(session_tz)).with_ansi_mode(ansi_mode),
        )
        .call(vec![value]))
    } else if matches!(raw, DataType::Timestamp(_, Some(_))) {
        Ok(ScalarUDF::from(Date::with_timezone(false, Some(session_tz))).call(vec![value]))
    } else if matches!(raw, DataType::Timestamp(_, None)) {
        Ok(ScalarUDF::from(Date::with_timezone(false, None)).call(vec![value]))
    } else if matches!(raw, DataType::Date64) && !preserve_date64 {
        Ok(ScalarUDF::from(Date::with_timezone(false, Some(session_tz))).call(vec![value]))
    } else {
        Ok(value)
    }
}

pub(super) fn date_udf(mut input: ScalarFunctionInput, udf: ScalarUDF) -> PlanResult<Expr> {
    if let Some(value) = input.arguments.first_mut() {
        *value = coerce_to_session_date(value.clone(), &input.function_context, false)?;
    }
    Ok(udf.call(input.arguments))
}

#[inline]
fn is_time_of_day_part(part: &str) -> bool {
    let stripped = part.trim_matches(['\'', '"']);
    matches!(
        stripped.to_ascii_lowercase().as_str(),
        "hour"
            | "h"
            | "hours"
            | "hr"
            | "hrs"
            | "minute"
            | "m"
            | "min"
            | "mins"
            | "minutes"
            | "second"
            | "s"
            | "sec"
            | "seconds"
            | "secs"
    )
}

#[inline]
fn is_epoch_part(part: &str) -> bool {
    part.trim_matches(['\'', '"']).eq_ignore_ascii_case("epoch")
}

fn date_part_argument(
    value: Expr,
    part: Option<&str>,
    context: &FunctionContextInput,
) -> PlanResult<(Expr, Option<Arc<str>>)> {
    let (_, field) = value.to_field(context.schema)?;
    let qualifier = field_spark_interval_metadata_raw(&field).map(Arc::from);
    let raw = unwrap_dictionary_and_ree(field.data_type());
    if part.is_some_and(is_epoch_part) {
        if raw.is_string() {
            return Ok((session_timestamp(value, context)?, qualifier));
        }
        return Ok((value, qualifier));
    }
    let value = if part.is_some_and(is_time_of_day_part)
        && (raw.is_string() || matches!(raw, DataType::Date32 | DataType::Date64))
    {
        // Spark implicitly coerces both `STRING` and `DATE` (`00:00:00` in `session_timezone`,
        // e.g. `America/Sao_Paulo` midnight DST jump -> `HOUR = 1`) to `TIMESTAMP_LTZ`.
        session_timestamp(value, context)?
    } else if part.is_some() && raw.is_string() {
        calendar_date_argument(value, context)?
    } else if part.is_none() && raw.is_string() {
        session_timestamp(value, context)?
    } else {
        value
    };
    Ok((value, qualifier))
}

fn session_date_part(input: ScalarFunctionInput, fn_name: &str, part: &str) -> PlanResult<Expr> {
    let value = input.arguments.one()?;
    let context = &input.function_context;
    let dt = value.get_type(context.schema)?;
    let raw = unwrap_dictionary_and_ree(&dt);
    if matches!(raw, DataType::Interval(_) | DataType::Duration(_)) {
        return Err(PlanError::AnalysisError(format!(
            "[DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE] `{fn_name}` does not accept interval type {dt}"
        )));
    }
    let (value, _) = date_part_argument(value, Some(part), context)?;
    let timezone = Some(Arc::clone(&context.plan_config.session_timezone));
    Ok(integer_part(value, part, timezone))
}

fn date_part(input: ScalarFunctionInput) -> PlanResult<Expr> {
    let (mut part, date) = input.arguments.two()?;
    let context = &input.function_context;
    let part_dt = part.get_type(context.schema)?;
    let part_raw = unwrap_dictionary_and_ree(&part_dt);
    if !part_raw.is_null() && !part_raw.is_string() {
        return Err(PlanError::AnalysisError(format!(
            "[DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE] `date_part` field must be STRING, got {part_dt}"
        )));
    }
    if !matches!(&part, Expr::Literal(_, _))
        && !part.is_volatile()
        && !expr_contains_python_udf(&part)?
        && let Ok(value) = context.evaluate_constant(part.clone())
    {
        part = Expr::Literal(value, None);
    }
    let is_null_part = matches!(&part, Expr::Literal(sv, _) if sv.is_null());
    let field = match &part {
        Expr::Literal(value, _) => value.try_as_str().flatten(),
        _ => None,
    };
    let (date, qualifier) = if is_null_part {
        let dt = date.get_type(context.schema)?;
        let raw = unwrap_dictionary_and_ree(&dt);
        let coerced = if raw.is_string() {
            session_timestamp(date, context)?
        } else {
            date
        };
        (coerced, None)
    } else {
        date_part_argument(date, field, context)?
    };
    let timezone = Some(Arc::clone(&context.plan_config.session_timezone));
    let udf = ScalarUDF::from(
        DatePart::new()
            .with_timezone(timezone)
            .with_interval_qualifier(qualifier),
    );
    match field.map(str::to_ascii_uppercase).as_deref() {
        Some("DOW" | "DAYOFWEEK") => Ok(udf.call(vec![lit("DOW"), date])),
        Some("DOW_ISO" | "DAYOFWEEK_ISO") => Ok(udf.call(vec![lit("ISODOW"), date])),
        _ => Ok(udf.call(vec![part, date])),
    }
}

fn trunc(input: ScalarFunctionInput) -> PlanResult<Expr> {
    let (date, part) = input.arguments.two()?;
    let context = &input.function_context;
    let dt = date.get_type(context.schema)?;
    let date_arg = if unwrap_dictionary_and_ree(&dt).is_null() {
        cast(date, DataType::Date32)
    } else {
        coerce_to_session_date(date, context, true)?
    };
    Ok(ScalarUDF::from(DateTrunc::new()).call(vec![part, date_arg]))
}

fn date_trunc(input: ScalarFunctionInput) -> PlanResult<Expr> {
    let (part, timestamp) = input.arguments.two()?;
    let context = &input.function_context;
    let session_tz = Arc::clone(&context.plan_config.session_timezone);
    let (_, part_field) = part.to_field(context.schema)?;
    let part = if is_variant_storage_field(part_field.as_ref()) {
        ScalarUDF::from(VariantGet::new(false, Arc::clone(&session_tz))).call(vec![
            part,
            lit("$"),
            lit("string"),
        ])
    } else {
        let part_dt = part_field.data_type();
        let part_raw = unwrap_dictionary_and_ree(part_dt);
        if !part_raw.is_string() && !part_raw.is_null() {
            return Err(PlanError::AnalysisError(format!(
                "[DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE] Cannot resolve `date_trunc` due to data type mismatch: parameter 1 requires the \"STRING\" type, however got \"{part_dt}\"."
            )));
        }
        part
    };

    let (_, ts_field) = timestamp.to_field(context.schema)?;
    let timestamp = if is_variant_storage_field(ts_field.as_ref()) {
        ScalarUDF::from(VariantGet::new(false, Arc::clone(&session_tz))).call(vec![
            timestamp,
            lit("$"),
            lit("timestamp"),
        ])
    } else {
        let dt = ts_field.data_type();
        let raw = unwrap_dictionary_and_ree(dt);
        match raw {
            // Preserve all 4 `TimeUnit`s (`Second | Millisecond | Microsecond | Nanosecond`) so wide
            // `Timestamp(Second | Millisecond)` beyond `±294,247` years never overflows `Microsecond`.
            DataType::Timestamp(_, Some(_)) => timestamp,
            DataType::Timestamp(_, None) => {
                let unpacked = if dt == raw {
                    timestamp
                } else {
                    cast(timestamp, raw.clone())
                };
                cast_timestamp_ntz_to_ltz(unpacked, &session_tz, false)
            }
            DataType::Date32 | DataType::Date64 => session_timestamp(timestamp, context)?,
            DataType::Null => cast(
                timestamp,
                DataType::Timestamp(TimeUnit::Microsecond, Some(Arc::from("UTC"))),
            ),
            ty if ty.is_string() => session_timestamp(timestamp, context)?,
            _ => {
                return Err(PlanError::AnalysisError(format!(
                    "[DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE] Cannot resolve `date_trunc` due to data type mismatch: parameter 2 requires the \"TIMESTAMP\" type, however got \"{dt}\"."
                )));
            }
        }
    };
    Ok(
        ScalarUDF::from(DateTrunc::new().with_timezone(Some(session_tz)))
            .call(vec![part, timestamp]),
    )
}

/// Coerces `STRING` and `TIMESTAMP` arguments to `Time64(Microsecond)` via `Time::new_cast`
/// in `session_timezone`, preserving `Time32(Second | Millisecond)` / `Time64(Microsecond | Nanosecond)`
/// precisions and rejecting `DATE`, numeric, and interval inputs at analysis.
pub(super) fn coerce_time_argument(
    value: Expr,
    fn_name: &str,
    context: &FunctionContextInput,
) -> PlanResult<Expr> {
    let dt = value.get_type(context.schema)?;
    let raw = unwrap_dictionary_and_ree(&dt);
    match raw {
        DataType::Time32(_) | DataType::Time64(_) => Ok(value),
        DataType::Null => Ok(cast(
            value,
            DataType::Time64(arrow::datatypes::TimeUnit::Microsecond),
        )),
        DataType::Timestamp(_, _) => Ok(ScalarUDF::from(Time::new_cast(
            context.plan_config.ansi_mode,
            Some(Arc::clone(&context.plan_config.session_timezone)),
            6,
            false,
        ))
        .call(vec![value])),
        ty if ty.is_string() => Ok(ScalarUDF::from(Time::new_cast(
            context.plan_config.ansi_mode,
            Some(Arc::clone(&context.plan_config.session_timezone)),
            6,
            false,
        ))
        .call(vec![value])),
        _ => Err(PlanError::AnalysisError(format!(
            "[DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE] `{fn_name}` requires TIME type, got {dt}"
        ))),
    }
}

fn time_trunc(input: ScalarFunctionInput) -> PlanResult<Expr> {
    let (unit, time) = input.arguments.two()?;
    let context = &input.function_context;
    let unit_dt = unit.get_type(context.schema)?;
    let unit_raw = unwrap_dictionary_and_ree(&unit_dt);
    if !unit_raw.is_null() && !unit_raw.is_string() {
        return Err(PlanError::AnalysisError(format!(
            "[DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE] `time_trunc` unit must be STRING, got {unit_dt}"
        )));
    }
    let time = coerce_time_argument(time, "time_trunc", context)?;
    Ok(ScalarUDF::from(TimeTrunc::new()).call(vec![unit, time]))
}

fn wide_date_udf(input: ScalarFunctionInput, udf: ScalarUDF, fn_name: &str) -> PlanResult<Expr> {
    let value = input.arguments.one()?;
    let context = &input.function_context;
    let dt = value.get_type(context.schema)?;
    let raw = unwrap_dictionary_and_ree(&dt);
    if !raw.is_null()
        && !raw.is_string()
        && !matches!(
            raw,
            DataType::Date32 | DataType::Date64 | DataType::Timestamp(_, _)
        )
    {
        return Err(PlanError::AnalysisError(format!(
            "[DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE] `{fn_name}` requires DATE type, got {dt}"
        )));
    }
    let value = coerce_to_session_date(value, context, true)?;
    Ok(udf.call(vec![value]))
}

pub(super) fn list_functions() -> Vec<(&'static str, ScalarFunction)> {
    vec![
        ("date_part", F::custom(date_part)),
        ("date_trunc", F::custom(date_trunc)),
        ("datepart", F::custom(date_part)),
        (
            "day",
            F::custom(|input| session_date_part(input, "day", "DAY")),
        ),
        (
            "dayname",
            F::custom(|input| wide_date_udf(input, ScalarUDF::from(DayName::new()), "dayname")),
        ),
        (
            "dayofmonth",
            F::custom(|input| session_date_part(input, "dayofmonth", "DAY")),
        ),
        (
            "dayofweek",
            F::custom(|input| session_date_part(input, "dayofweek", "DOW")),
        ),
        (
            "dayofyear",
            F::custom(|input| session_date_part(input, "dayofyear", "DOY")),
        ),
        ("extract", F::custom(date_part)),
        (
            "hour",
            F::custom(|input| session_date_part(input, "hour", "HOUR")),
        ),
        (
            "minute",
            F::custom(|input| session_date_part(input, "minute", "MINUTE")),
        ),
        (
            "month",
            F::custom(|input| session_date_part(input, "month", "MONTH")),
        ),
        (
            "monthname",
            F::custom(|input| wide_date_udf(input, ScalarUDF::from(MonthName::new()), "monthname")),
        ),
        (
            "quarter",
            F::custom(|input| session_date_part(input, "quarter", "QUARTER")),
        ),
        (
            "second",
            F::custom(|input| session_date_part(input, "second", "SECOND")),
        ),
        ("time_trunc", F::custom(time_trunc)),
        ("trunc", F::custom(trunc)),
        (
            "weekday",
            F::custom(|input| Ok((session_date_part(input, "weekday", "DOW")? + lit(5)) % lit(7))),
        ),
        (
            "weekofyear",
            F::custom(|input| {
                wide_date_udf(input, ScalarUDF::from(WeekOfYear::new()), "weekofyear")
            }),
        ),
        (
            "year",
            F::custom(|input| date_udf(input, ScalarUDF::from(Year::new()))),
        ),
        (
            "years",
            F::custom(|input| session_date_part(input, "years", "YEAR")),
        ),
    ]
}
