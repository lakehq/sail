// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use datafusion::arrow::datatypes::{DataType, TimeUnit};
use datafusion_common::{DFSchemaRef, ScalarValue};
use datafusion_expr::expr::Expr;
use datafusion_expr::{ExprSchemable, ScalarUDF, cast, lit, try_cast, when};
use sail_common_datafusion::data_type::unwrap_dictionary_and_ree;
use sail_common_datafusion::utils::items::ItemTaker;
use sail_function::scalar::datetime::date::Date;
use sail_function::scalar::datetime::date_format::DateFormat;
use sail_function::scalar::datetime::time::Time;
use sail_function::scalar::datetime::timestamp::Timestamp;
use sail_function::scalar::datetime::timestamp_cast::{
    TimestampUnitDownscale, cast_timestamp_ltz_to_ntz, cast_timestamp_ntz_to_ltz,
};
use sail_function::scalar::datetime::timestamp_now::TimestampNow;
use sail_function::scalar::datetime::unix_timestamp::UnixTimestamp;

use super::session_timestamp;
use crate::config::DefaultTimestampType;
use crate::error::{PlanError, PlanResult};
use crate::function::common::{
    FunctionContextInput, ScalarFunction, ScalarFunctionBuilder as F, ScalarFunctionInput,
};

fn coerce_datetime_format(
    function_name: &str,
    format: Expr,
    schema: &DFSchemaRef,
) -> PlanResult<Expr> {
    let data_type = format.get_type(schema)?;
    let raw = unwrap_dictionary_and_ree(&data_type);
    if raw.is_nested() {
        Err(PlanError::invalid(format!(
            "{function_name} format argument must be a string, got {data_type}"
        )))
    } else if raw.is_string() {
        Ok(format)
    } else {
        Ok(cast(format, DataType::Utf8))
    }
}

fn declare_nullable_result(expr: Expr, nullable: bool, schema: &DFSchemaRef) -> PlanResult<Expr> {
    if nullable && !expr.nullable(schema)? {
        let null = lit(ScalarValue::try_from(&expr.get_type(schema)?)?);
        Ok(when(lit(true), expr).otherwise(null)?)
    } else {
        Ok(expr)
    }
}

fn timestamp_micros(expr: Expr, schema: &DFSchemaRef) -> PlanResult<Expr> {
    let dt = expr.get_type(schema)?;
    let raw = unwrap_dictionary_and_ree(&dt);
    let unpacked = if &dt == raw {
        expr
    } else {
        cast(expr, raw.clone())
    };
    let micros_ts = match raw {
        DataType::Timestamp(TimeUnit::Microsecond, _) => unpacked,
        DataType::Timestamp(TimeUnit::Second | TimeUnit::Millisecond, tz) => cast(
            unpacked,
            DataType::Timestamp(TimeUnit::Microsecond, tz.as_ref().map(|_| Arc::from("UTC"))),
        ),
        DataType::Timestamp(TimeUnit::Nanosecond, tz) => ScalarUDF::from(
            TimestampUnitDownscale::new(TimeUnit::Microsecond, tz.is_some()),
        )
        .call(vec![unpacked]),
        _ => cast(unpacked, DataType::Timestamp(TimeUnit::Microsecond, None)),
    };
    Ok(cast(micros_ts, DataType::Int64))
}

pub(in crate::function::scalar) fn date_format(
    value: Expr,
    format: Expr,
    context: &FunctionContextInput,
) -> PlanResult<Expr> {
    let timezone = &context.plan_config.session_timezone;
    let dt = value.get_type(context.schema)?;
    let value = if matches!(
        unwrap_dictionary_and_ree(&dt),
        DataType::Date32 | DataType::Date64 | DataType::Timestamp(_, None)
    ) {
        session_timestamp(value, context)?
    } else {
        value
    };
    Ok(ScalarUDF::from(DateFormat::new(Arc::clone(timezone))).call(vec![value, format]))
}

fn to_date(input: ScalarFunctionInput) -> PlanResult<Expr> {
    let ansi_mode = input.function_context.plan_config.ansi_mode;
    let null_on_error = !ansi_mode;
    let session_tz = Arc::clone(&input.function_context.plan_config.session_timezone);
    if input.arguments.len() == 1 {
        let expr = input.arguments.one()?;
        let dt = expr.get_type(input.function_context.schema)?;
        let raw = unwrap_dictionary_and_ree(&dt);
        if raw.is_string() {
            Ok(ScalarUDF::from(
                Date::with_timezone(null_on_error, Some(session_tz)).with_ansi_mode(ansi_mode),
            )
            .call(vec![expr]))
        } else if matches!(raw, DataType::Timestamp(_, Some(_)) | DataType::Date64) {
            Ok(ScalarUDF::from(
                Date::with_timezone(false, Some(session_tz)).with_ansi_mode(ansi_mode),
            )
            .call(vec![expr]))
        } else {
            Ok(cast(expr, DataType::Date32))
        }
    } else if input.arguments.len() == 2 {
        let (expr, format) = input.arguments.two()?;
        let schema = input.function_context.schema;
        let format = coerce_datetime_format("to_date", format, schema)?;
        let expr_type = expr.get_type(schema);
        let raw_type = expr_type.as_ref().map(unwrap_dictionary_and_ree);
        if matches!(
            raw_type,
            Ok(DataType::Date32 | DataType::Date64 | DataType::Timestamp(_, _))
        ) {
            let nullable = !ansi_mode || expr.nullable(schema)? || format.nullable(schema)?;
            // Spark's GetTimestamp uses stored microseconds as a UTC instant for timestamp
            // inputs (including NTZ) and extracts the calendar date in the session time zone.
            let date_expr = match raw_type {
                Ok(DataType::Timestamp(_, None)) => {
                    let micros = timestamp_micros(expr, schema)?;
                    let as_utc = cast(
                        micros,
                        DataType::Timestamp(TimeUnit::Microsecond, Some(Arc::from("UTC"))),
                    );
                    ScalarUDF::from(Date::with_timezone(false, Some(session_tz))).call(vec![as_utc])
                }
                Ok(DataType::Timestamp(_, Some(_)) | DataType::Date64) => {
                    ScalarUDF::from(Date::with_timezone(false, Some(session_tz))).call(vec![expr])
                }
                _ => cast(expr, DataType::Date32),
            };
            return declare_nullable_result(date_expr, nullable, schema);
        }
        let expr = match raw_type {
            Ok(data_type) if data_type.is_string() || data_type.is_nested() => expr,
            _ => cast(expr, DataType::Utf8),
        };
        Ok(ScalarUDF::from(
            Date::with_timezone(null_on_error, Some(session_tz)).with_ansi_mode(ansi_mode),
        )
        .call(vec![expr, format]))
    } else {
        Err(PlanError::invalid("to_date requires 1 or 2 arguments"))
    }
}

fn validate_unix_timestamp_format(format: &Expr, schema: &DFSchemaRef) -> PlanResult<()> {
    let dt = format.get_type(schema)?;
    let raw = unwrap_dictionary_and_ree(&dt);
    if raw.is_string() || raw.is_null() {
        Ok(())
    } else {
        Err(PlanError::invalid(format!(
            "unix_timestamp format argument must be a string, got {dt}"
        )))
    }
}

fn unix_timestamp(input: ScalarFunctionInput) -> PlanResult<Expr> {
    let timezone = Arc::clone(&input.function_context.plan_config.session_timezone);
    let ansi_mode = input.function_context.plan_config.ansi_mode;
    if input.arguments.is_empty() {
        let expr = ScalarUDF::from(TimestampNow::new(timezone, TimeUnit::Second)).call(vec![]);
        Ok(cast(expr, DataType::Int64))
    } else if input.arguments.len() == 1 {
        Ok(ScalarUDF::from(UnixTimestamp::new(timezone, ansi_mode)).call(input.arguments))
    } else if input.arguments.len() == 2 {
        let (expr, format) = input.arguments.two()?;
        let dt = expr.get_type(input.function_context.schema)?;
        if matches!(
            unwrap_dictionary_and_ree(&dt),
            DataType::Date32 | DataType::Date64 | DataType::Timestamp(_, _) | DataType::Null
        ) {
            validate_unix_timestamp_format(&format, input.function_context.schema)?;
            let nullable = !ansi_mode
                || expr.nullable(input.function_context.schema)?
                || format.nullable(input.function_context.schema)?;
            let result = ScalarUDF::from(UnixTimestamp::new(timezone, ansi_mode)).call(vec![expr]);
            declare_nullable_result(result, nullable, input.function_context.schema)
        } else {
            Ok(ScalarUDF::from(UnixTimestamp::new(timezone, ansi_mode)).call(vec![expr, format]))
        }
    } else {
        Err(PlanError::invalid(
            "unix_timestamp requires 0, 1, or 2 arguments",
        ))
    }
}

fn to_unix_timestamp(input: ScalarFunctionInput) -> PlanResult<Expr> {
    if !(1..=2).contains(&input.arguments.len()) {
        Err(PlanError::invalid(
            "to_unix_timestamp requires 1 or 2 arguments",
        ))
    } else {
        unix_timestamp(input)
    }
}

fn timestamp_data_type(timestamp_ntz: bool) -> DataType {
    let timezone = (!timestamp_ntz).then(|| Arc::from("UTC"));
    DataType::Timestamp(TimeUnit::Microsecond, timezone)
}

fn timestamp_null(timestamp_ntz: bool) -> Expr {
    let timezone = (!timestamp_ntz).then(|| Arc::from("UTC"));
    lit(ScalarValue::TimestampMicrosecond(None, timezone))
}

fn is_null_literal(expr: &Expr) -> bool {
    matches!(expr, Expr::Literal(value, _) if value.is_null())
}

pub(in crate::function::scalar) fn to_timestamp(
    input: ScalarFunctionInput,
    timestamp_ntz: bool,
) -> PlanResult<Expr> {
    timestamp_with_try(input, timestamp_ntz, false)
}

fn try_to_timestamp(input: ScalarFunctionInput, timestamp_ntz: bool) -> PlanResult<Expr> {
    timestamp_with_try(input, timestamp_ntz, true)
}

fn timestamp_with_try(
    input: ScalarFunctionInput,
    timestamp_ntz: bool,
    is_try: bool,
) -> PlanResult<Expr> {
    let data_type = timestamp_data_type(timestamp_ntz);
    let ansi_mode = input.function_context.plan_config.ansi_mode;
    let session_timezone = Arc::clone(&input.function_context.plan_config.session_timezone);
    if input.arguments.len() == 1 {
        let expr = input.arguments.one()?;
        let expr_type = expr.get_type(input.function_context.schema)?;
        let expr_raw = unwrap_dictionary_and_ree(&expr_type);
        if expr_raw.is_string()
            || (!timestamp_ntz && expr_raw.is_numeric())
            || matches!(expr_raw, DataType::Date32 | DataType::Date64)
        {
            let udf = ScalarUDF::from(
                Timestamp::try_new(Some(session_timezone), ansi_mode, is_try)?
                    .with_is_ltz(!timestamp_ntz),
            );
            Ok(udf.call(vec![expr]))
        } else {
            match (expr_raw, &data_type) {
                (DataType::Timestamp(_, Some(_)), DataType::Timestamp(_, None)) => {
                    let unpacked = if &expr_type == expr_raw {
                        expr
                    } else {
                        cast(expr, expr_raw.clone())
                    };
                    return Ok(cast_timestamp_ltz_to_ntz(
                        unpacked,
                        &session_timezone,
                        is_try,
                    ));
                }
                (DataType::Timestamp(_, None), DataType::Timestamp(_, Some(_))) => {
                    let unpacked = if &expr_type == expr_raw {
                        expr
                    } else {
                        cast(expr, expr_raw.clone())
                    };
                    return Ok(cast_timestamp_ntz_to_ltz(
                        unpacked,
                        &session_timezone,
                        is_try,
                    ));
                }
                _ => {}
            }
            if is_try {
                Ok(try_cast(expr, data_type))
            } else {
                Ok(cast(expr, data_type))
            }
        }
    } else if input.arguments.len() == 2 {
        let (value, raw_format) = input.arguments.two()?;
        let schema = input.function_context.schema;
        let value_type = value.get_type(schema)?;
        let value_raw = unwrap_dictionary_and_ree(&value_type);
        if matches!(
            value_raw,
            DataType::Timestamp(_, _) | DataType::Date32 | DataType::Date64
        ) {
            let format = coerce_datetime_format("to_timestamp", raw_format, schema)?;
            let nullable =
                is_try || !ansi_mode || value.nullable(schema)? || format.nullable(schema)?;
            let value = match value_raw {
                DataType::Timestamp(_, _) => value,
                _ => ScalarUDF::from(
                    Timestamp::try_new(Some(Arc::clone(&session_timezone)), ansi_mode, is_try)?
                        .with_is_ltz(true),
                )
                .call(vec![value]),
            };
            let micros = timestamp_micros(value, schema)?;
            return declare_nullable_result(cast(micros, data_type), nullable, schema);
        }
        let null = timestamp_null(timestamp_ntz);
        if is_null_literal(&value) || is_null_literal(&raw_format) {
            return Ok(null);
        }
        let udf = ScalarUDF::from(
            Timestamp::try_new(Some(session_timezone), ansi_mode, is_try)?
                .with_is_ltz(!timestamp_ntz),
        );
        Ok(udf.call(vec![value, raw_format]))
    } else {
        let name = match (is_try, timestamp_ntz) {
            (false, false) => "to_timestamp",
            (true, false) => "try_to_timestamp",
            (false, true) => "to_timestamp_ntz",
            (true, true) => "try_to_timestamp_ntz",
        };
        Err(PlanError::invalid(format!(
            "{name} requires 1 or 2 arguments"
        )))
    }
}

fn to_time(input: ScalarFunctionInput) -> PlanResult<Expr> {
    time_with_try(input, false)
}

fn try_to_time(input: ScalarFunctionInput) -> PlanResult<Expr> {
    time_with_try(input, true)
}

fn time_with_try(input: ScalarFunctionInput, is_try: bool) -> PlanResult<Expr> {
    let session_tz = Arc::clone(&input.function_context.plan_config.session_timezone);
    let ansi_mode = input.function_context.plan_config.ansi_mode;
    let udf = ScalarUDF::from(Time::from_parts(
        is_try,
        Some(session_tz),
        ansi_mode,
        6,
        false,
    ));
    if input.arguments.len() == 1 {
        Ok(udf.call(input.arguments))
    } else if input.arguments.len() == 2 {
        let (expr, format) = input.arguments.two()?;
        Ok(udf.call(vec![expr, format]))
    } else {
        let name = if is_try { "try_to_time" } else { "to_time" };
        Err(PlanError::invalid(format!(
            "{name} requires 1 or 2 arguments"
        )))
    }
}

fn from_unixtime(input: ScalarFunctionInput) -> PlanResult<Expr> {
    let (expr, format) = if input.arguments.len() == 1 {
        let expr = input.arguments.one()?;
        (expr, lit("yyyy-MM-dd HH:mm:ss"))
    } else if input.arguments.len() == 2 {
        input.arguments.two()?
    } else {
        return Err(PlanError::invalid(
            "from_unixtime requires 1 or 2 arguments",
        ));
    };

    let timezone = Arc::clone(&input.function_context.plan_config.session_timezone);
    let expr = cast(
        expr,
        DataType::Timestamp(TimeUnit::Second, Some(Arc::from("UTC"))),
    );
    Ok(ScalarUDF::from(DateFormat::new_nullable(timezone)).call(vec![expr, format]))
}

pub(super) fn list_functions() -> Vec<(&'static str, ScalarFunction)> {
    vec![
        (
            "date_format",
            F::custom(|input| {
                let (value, format) = input.arguments.two()?;
                date_format(value, format, &input.function_context)
            }),
        ),
        ("from_unixtime", F::custom(from_unixtime)),
        ("to_date", F::custom(to_date)),
        ("to_time", F::custom(to_time)),
        (
            "to_timestamp",
            F::custom(|input| {
                let timestamp_ntz = matches!(
                    input.function_context.plan_config.default_timestamp_type,
                    DefaultTimestampType::TimestampNtz
                );
                to_timestamp(input, timestamp_ntz)
            }),
        ),
        (
            "to_timestamp_ltz",
            F::custom(|input| to_timestamp(input, false)),
        ),
        (
            "to_timestamp_ntz",
            F::custom(|input| to_timestamp(input, true)),
        ),
        ("to_unix_timestamp", F::custom(to_unix_timestamp)),
        ("try_to_date", F::unknown("try_to_date")),
        ("try_to_time", F::custom(try_to_time)),
        (
            "try_to_timestamp",
            F::custom(|input| {
                let timestamp_ntz = matches!(
                    input.function_context.plan_config.default_timestamp_type,
                    DefaultTimestampType::TimestampNtz
                );
                try_to_timestamp(input, timestamp_ntz)
            }),
        ),
        ("unix_timestamp", F::custom(unix_timestamp)),
    ]
}
