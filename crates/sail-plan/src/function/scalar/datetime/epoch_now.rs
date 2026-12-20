// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use datafusion::arrow::datatypes::{DataType, TimeUnit};
use datafusion_expr::expr::Expr;
use datafusion_expr::{ExprSchemable, ScalarUDF, cast, lit, try_cast};
use sail_common_datafusion::data_type::unwrap_dictionary_and_ree;
use sail_common_datafusion::literal::LiteralValue;
use sail_common_datafusion::utils::items::ItemTaker;
use sail_common_datafusion::variant::is_variant_storage_field;
use sail_function::scalar::conversion::cast_string_to_int32::CastStringToInt32;
use sail_function::scalar::datetime::date::Date;
use sail_function::scalar::datetime::epoch_time::{
    CurrentDate, CurrentTime, LocalTimestamp, TimeFromMicros, TimeFromMillis, TimeFromSeconds,
    TimeToMicros, TimeToMillis, TimeToSeconds, TimestampMicros, TimestampMillis, TimestampSeconds,
    UnixMicros, UnixMillis, UnixSeconds,
};
use sail_function::scalar::datetime::timestamp_now::TimestampNow;
use sail_function::scalar::variant::variant_get::VariantGet;

use crate::error::{PlanError, PlanResult};
use crate::function::common::{ScalarFunction, ScalarFunctionBuilder as F, ScalarFunctionInput};

fn is_integral(dt: &DataType) -> bool {
    matches!(
        dt,
        DataType::Int8
            | DataType::Int16
            | DataType::Int32
            | DataType::Int64
            | DataType::UInt8
            | DataType::UInt16
            | DataType::UInt32
            | DataType::UInt64
    )
}

fn is_numeric_or_decimal(dt: &DataType) -> bool {
    dt.is_numeric()
        || matches!(
            dt,
            DataType::Decimal32(..)
                | DataType::Decimal64(..)
                | DataType::Decimal128(..)
                | DataType::Decimal256(..)
        )
}

fn validate_timestamp_precision(input: &ScalarFunctionInput) -> PlanResult<()> {
    match input.arguments.as_slice() {
        [] => Ok(()),
        [precision] => {
            let invalid =
                || PlanError::invalid("timestamp precision must be a constant integer from 6 to 9");
            if precision.is_volatile() || !precision.column_refs().is_empty() {
                return Err(invalid());
            }
            let value = input
                .function_context
                .evaluate_constant(precision.clone())
                .map_err(|_| invalid())?;
            match LiteralValue(&value).try_to_i32().map_err(|_| invalid())? {
                6 => Ok(()),
                7..=9 => Err(PlanError::todo("nanosecond timestamp precision")),
                _ => Err(invalid()),
            }
        }
        _ => Err(PlanError::invalid(
            "expected zero arguments or a timestamp precision",
        )),
    }
}

fn validate_time_precision(fn_name: &str, input: &ScalarFunctionInput) -> PlanResult<u8> {
    match input.arguments.as_slice() {
        [] => Ok(6),
        [precision] => {
            if precision.is_volatile() || !precision.column_refs().is_empty() {
                return Err(PlanError::invalid(format!(
                    "[DATATYPE_MISMATCH.NON_FOLDABLE_INPUT] `{fn_name}` precision must be a foldable integer expression"
                )));
            }
            let dt = precision.get_type(input.function_context.schema)?;
            let raw = unwrap_dictionary_and_ree(&dt);
            let value = input
                .function_context
                .evaluate_constant(precision.clone())
                .map_err(|_| {
                    PlanError::invalid(format!(
                        "[DATATYPE_MISMATCH.NON_FOLDABLE_INPUT] `{fn_name}` precision must be a constant integer expression"
                    ))
                })?;
            if value.is_null() {
                return Err(PlanError::invalid(
                    "[DATATYPE_MISMATCH.UNEXPECTED_NULL] The `precision` must not be null.",
                ));
            }
            if !is_integral(raw) {
                return Err(PlanError::invalid(format!(
                    "[DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE] Cannot resolve `{fn_name}` due to data type mismatch: The first parameter requires the \"INT\" type, however got \"{dt}\"."
                )));
            }
            let p = LiteralValue(&value).try_to_i64().map_err(|_| {
                PlanError::invalid(format!(
                    "[DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE] `{fn_name}` precision must be an integer"
                ))
            })?;
            if !(0..=9).contains(&p) {
                return Err(PlanError::invalid(format!(
                    "[DATATYPE_MISMATCH.VALUE_OUT_OF_RANGE] The `precision` must be between [0, 9], but got {p}."
                )));
            }
            Ok(p as u8)
        }
        other => Err(PlanError::invalid(format!(
            "`{fn_name}` expects 0 or 1 arguments, got {}",
            other.len()
        ))),
    }
}

fn current_date(input: ScalarFunctionInput) -> PlanResult<Expr> {
    input.arguments.zero()?;
    let timezone = Arc::clone(&input.function_context.plan_config.session_timezone);
    Ok(ScalarUDF::from(CurrentDate::new(timezone)).call(vec![]))
}

fn current_time_with_name(input: ScalarFunctionInput, fn_name: &str) -> PlanResult<Expr> {
    let precision = validate_time_precision(fn_name, &input)?;
    let timezone = Arc::clone(&input.function_context.plan_config.session_timezone);
    Ok(ScalarUDF::from(CurrentTime::new(timezone, precision)).call(vec![]))
}

fn current_timestamp_microseconds(input: ScalarFunctionInput) -> PlanResult<Expr> {
    validate_timestamp_precision(&input)?;
    let timezone = Arc::clone(&input.function_context.plan_config.session_timezone);
    Ok(ScalarUDF::from(TimestampNow::new(timezone, TimeUnit::Microsecond)).call(vec![]))
}

fn current_localtimestamp_microseconds(input: ScalarFunctionInput) -> PlanResult<Expr> {
    validate_timestamp_precision(&input)?;
    let timezone = Arc::clone(&input.function_context.plan_config.session_timezone);
    Ok(ScalarUDF::from(LocalTimestamp::new(timezone, 6)).call(vec![]))
}

fn date_from_unix_date(input: ScalarFunctionInput) -> PlanResult<Expr> {
    let arg = input.arguments.one()?;
    let ansi_mode = input.function_context.plan_config.ansi_mode;
    let session_tz = &input.function_context.plan_config.session_timezone;
    let (_, field) = arg.to_field(input.function_context.schema)?;
    if is_variant_storage_field(field.as_ref()) {
        let as_i32 = ScalarUDF::from(VariantGet::new(!ansi_mode, Arc::clone(session_tz)))
            .call(vec![arg, lit("$"), lit("int")]);
        return Ok(cast(as_i32, DataType::Date32));
    }
    let dt = field.data_type();
    let raw = unwrap_dictionary_and_ree(dt);
    let as_i32 = if raw.is_null() {
        cast(arg, DataType::Int32)
    } else if raw.is_string() {
        let unpacked = if dt == raw {
            arg
        } else {
            cast(arg, DataType::Utf8)
        };
        if ansi_mode {
            cast(
                crate::resolver::expression::cast::spark_trim_control_and_whitespace(unpacked),
                DataType::Int32,
            )
        } else {
            ScalarUDF::from(CastStringToInt32::new()).call(vec![unpacked])
        }
    } else if is_numeric_or_decimal(raw) {
        let unpacked = if dt == raw {
            arg
        } else {
            cast(arg, raw.clone())
        };
        if raw == &DataType::Int32 {
            unpacked
        } else if ansi_mode {
            cast(unpacked, DataType::Int32)
        } else {
            try_cast(unpacked, DataType::Int32)
        }
    } else {
        return Err(PlanError::invalid(format!(
            "[DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE] Cannot resolve `date_from_unix_date` due to data type mismatch: The first parameter requires the \"INT\" type, however got \"{dt}\"."
        )));
    };
    Ok(cast(as_i32, DataType::Date32))
}

fn unix_date(input: ScalarFunctionInput) -> PlanResult<Expr> {
    let arg = input.arguments.one()?;
    let dt = arg.get_type(input.function_context.schema)?;
    let raw = unwrap_dictionary_and_ree(&dt);
    match raw {
        DataType::Date32 => {
            let unpacked = if &dt == raw {
                arg
            } else {
                cast(arg, DataType::Date32)
            };
            Ok(cast(unpacked, DataType::Int32))
        }
        DataType::Date64 => {
            let as_date32 =
                ScalarUDF::from(Date::from_parts(false, None, true, false, false)).call(vec![arg]);
            Ok(cast(as_date32, DataType::Int32))
        }
        DataType::Null => Ok(cast(arg, DataType::Int32)),
        _ => Err(PlanError::invalid(format!(
            "[DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE] Cannot resolve `unix_date` due to data type mismatch: The first parameter requires the \"DATE\" type, however got \"{dt}\"."
        ))),
    }
}

fn unix_time_unit(input: ScalarFunctionInput, fn_name: &str, udf: ScalarUDF) -> PlanResult<Expr> {
    let arg = input.arguments.one()?;
    let dt = arg.get_type(input.function_context.schema)?;
    let raw = unwrap_dictionary_and_ree(&dt);
    if matches!(raw, DataType::Timestamp(_, _) | DataType::Null) {
        Ok(udf.call(vec![arg]))
    } else {
        Err(PlanError::invalid(format!(
            "[DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE] Cannot resolve `{fn_name}` due to data type mismatch: The first parameter requires the \"TIMESTAMP\" or \"TIMESTAMP_NTZ\" type, however got \"{dt}\"."
        )))
    }
}

fn timestamp_seconds(input: ScalarFunctionInput) -> PlanResult<Expr> {
    let arg = input.arguments.one()?;
    let dt = arg.get_type(input.function_context.schema)?;
    let raw = unwrap_dictionary_and_ree(&dt);
    if is_numeric_or_decimal(raw) || raw.is_null() {
        let ansi_mode = input.function_context.plan_config.ansi_mode;
        Ok(ScalarUDF::from(TimestampSeconds::new(ansi_mode)).call(vec![arg]))
    } else {
        Err(PlanError::invalid(format!(
            "[DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE] Cannot resolve `timestamp_seconds` due to data type mismatch: The first parameter requires the \"NUMERIC\" type, however got \"{dt}\"."
        )))
    }
}

fn integral_epoch_udf(
    input: ScalarFunctionInput,
    fn_name: &str,
    udf: ScalarUDF,
) -> PlanResult<Expr> {
    let arg = input.arguments.one()?;
    let dt = arg.get_type(input.function_context.schema)?;
    let raw = unwrap_dictionary_and_ree(&dt);
    if is_integral(raw) || raw.is_null() {
        Ok(udf.call(vec![arg]))
    } else {
        Err(PlanError::invalid(format!(
            "[DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE] Cannot resolve `{fn_name}` due to data type mismatch: The first parameter requires the \"INTEGRAL\" type, however got \"{dt}\"."
        )))
    }
}

fn time_to_unit(input: ScalarFunctionInput, fn_name: &str, udf: ScalarUDF) -> PlanResult<Expr> {
    let arg = input.arguments.one()?;
    let dt = arg.get_type(input.function_context.schema)?;
    let raw = unwrap_dictionary_and_ree(&dt);
    if matches!(
        raw,
        DataType::Time32(_) | DataType::Time64(_) | DataType::Null
    ) {
        Ok(udf.call(vec![arg]))
    } else {
        Err(PlanError::invalid(format!(
            "[DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE] Cannot resolve `{fn_name}` due to data type mismatch: The first parameter requires the \"TIME\" type, however got \"{dt}\"."
        )))
    }
}

fn time_from_seconds(input: ScalarFunctionInput) -> PlanResult<Expr> {
    let arg = input.arguments.one()?;
    let dt = arg.get_type(input.function_context.schema)?;
    let raw = unwrap_dictionary_and_ree(&dt);
    if is_numeric_or_decimal(raw) || raw.is_null() {
        let ansi_mode = input.function_context.plan_config.ansi_mode;
        Ok(ScalarUDF::from(TimeFromSeconds::new(ansi_mode)).call(vec![arg]))
    } else {
        Err(PlanError::invalid(format!(
            "[DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE] Cannot resolve `time_from_seconds` due to data type mismatch: The first parameter requires the \"NUMERIC\" type, however got \"{dt}\"."
        )))
    }
}

pub(super) fn list_functions() -> Vec<(&'static str, ScalarFunction)> {
    vec![
        ("curdate", F::custom(current_date)),
        ("current_date", F::custom(current_date)),
        (
            "current_time",
            F::custom(|input| current_time_with_name(input, "current_time")),
        ),
        (
            "current_timestamp",
            F::custom(current_timestamp_microseconds),
        ),
        ("date_from_unix_date", F::custom(date_from_unix_date)),
        (
            "localtime",
            F::custom(|input| current_time_with_name(input, "localtime")),
        ),
        (
            "localtimestamp",
            F::custom(current_localtimestamp_microseconds),
        ),
        ("now", F::custom(current_timestamp_microseconds)),
        (
            "time_from_micros",
            F::custom(|input| {
                let ansi = input.function_context.plan_config.ansi_mode;
                integral_epoch_udf(
                    input,
                    "time_from_micros",
                    ScalarUDF::from(TimeFromMicros::new(ansi)),
                )
            }),
        ),
        (
            "time_from_millis",
            F::custom(|input| {
                let ansi = input.function_context.plan_config.ansi_mode;
                integral_epoch_udf(
                    input,
                    "time_from_millis",
                    ScalarUDF::from(TimeFromMillis::new(ansi)),
                )
            }),
        ),
        ("time_from_seconds", F::custom(time_from_seconds)),
        (
            "time_to_micros",
            F::custom(|input| {
                time_to_unit(
                    input,
                    "time_to_micros",
                    ScalarUDF::from(TimeToMicros::new()),
                )
            }),
        ),
        (
            "time_to_millis",
            F::custom(|input| {
                time_to_unit(
                    input,
                    "time_to_millis",
                    ScalarUDF::from(TimeToMillis::new()),
                )
            }),
        ),
        (
            "time_to_seconds",
            F::custom(|input| {
                time_to_unit(
                    input,
                    "time_to_seconds",
                    ScalarUDF::from(TimeToSeconds::new()),
                )
            }),
        ),
        (
            "timestamp_micros",
            F::custom(|input| {
                integral_epoch_udf(
                    input,
                    "timestamp_micros",
                    ScalarUDF::from(TimestampMicros::new()),
                )
            }),
        ),
        (
            "timestamp_millis",
            F::custom(|input| {
                let ansi = input.function_context.plan_config.ansi_mode;
                integral_epoch_udf(
                    input,
                    "timestamp_millis",
                    ScalarUDF::from(TimestampMillis::new(ansi)),
                )
            }),
        ),
        ("timestamp_nanos", F::unknown("timestamp_nanos")),
        ("timestamp_seconds", F::custom(timestamp_seconds)),
        ("unix_date", F::custom(unix_date)),
        (
            "unix_micros",
            F::custom(|input| {
                unix_time_unit(input, "unix_micros", ScalarUDF::from(UnixMicros::new()))
            }),
        ),
        (
            "unix_millis",
            F::custom(|input| {
                unix_time_unit(input, "unix_millis", ScalarUDF::from(UnixMillis::new()))
            }),
        ),
        ("unix_nanos", F::unknown("unix_nanos")),
        (
            "unix_seconds",
            F::custom(|input| {
                unix_time_unit(input, "unix_seconds", ScalarUDF::from(UnixSeconds::new()))
            }),
        ),
    ]
}
