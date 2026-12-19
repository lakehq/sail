// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use datafusion::arrow::datatypes::{DataType, TimeUnit};
use datafusion::functions::expr_fn;
use datafusion_expr::expr::Expr;
use datafusion_expr::{ExprSchemable, ScalarUDF, cast, lit};
use sail_common_datafusion::data_type::unwrap_dictionary_and_ree;
use sail_common_datafusion::literal::LiteralValue;
use sail_common_datafusion::utils::items::ItemTaker;
use sail_function::scalar::datetime::epoch_time::{CurrentDate, CurrentTime, LocalTimestamp};
use sail_function::scalar::datetime::timestamp_cast::TimestampUnitDownscale;
use sail_function::scalar::datetime::timestamp_now::TimestampNow;

use crate::error::{PlanError, PlanResult};
use crate::function::common::{ScalarFunction, ScalarFunctionBuilder as F, ScalarFunctionInput};

fn time_to_micros(expr: Expr) -> Expr {
    cast(expr, DataType::Int64)
}

fn time_to_seconds(expr: Expr) -> Expr {
    cast(
        cast(time_to_micros(expr), DataType::Float64) / lit(1_000_000.0_f64),
        DataType::Decimal128(14, 6),
    )
}

fn time_from_micros(micros: Expr) -> Expr {
    cast(micros, DataType::Time64(TimeUnit::Microsecond))
}

fn time_from_seconds(expr: Expr) -> Expr {
    time_from_micros(cast(
        expr_fn::round(vec![cast(expr, DataType::Float64) * lit(1_000_000.0_f64)]),
        DataType::Int64,
    ))
}

fn unix_time_unit(input: ScalarFunctionInput, time_unit: TimeUnit) -> PlanResult<Expr> {
    let arg = input.arguments.one()?;
    let dt = arg.get_type(input.function_context.schema)?;
    let raw = unwrap_dictionary_and_ree(&dt);
    let ts_expr = match raw {
        DataType::Timestamp(from_unit, Some(_)) => {
            let unpacked = if &dt == raw {
                arg
            } else {
                cast(arg, raw.clone())
            };
            if *from_unit == time_unit {
                unpacked
            } else if matches!(
                (*from_unit, time_unit),
                (TimeUnit::Nanosecond, _)
                    | (
                        TimeUnit::Microsecond,
                        TimeUnit::Millisecond | TimeUnit::Second
                    )
                    | (TimeUnit::Millisecond, TimeUnit::Second)
            ) {
                ScalarUDF::from(TimestampUnitDownscale::new(time_unit, true)).call(vec![unpacked])
            } else {
                cast(
                    unpacked,
                    DataType::Timestamp(time_unit, Some(Arc::from("UTC"))),
                )
            }
        }
        _ => {
            let as_micros = cast(
                arg,
                DataType::Timestamp(TimeUnit::Microsecond, Some(Arc::from("UTC"))),
            );
            if time_unit == TimeUnit::Microsecond {
                as_micros
            } else if matches!(time_unit, TimeUnit::Millisecond | TimeUnit::Second) {
                ScalarUDF::from(TimestampUnitDownscale::new(time_unit, true)).call(vec![as_micros])
            } else {
                cast(
                    as_micros,
                    DataType::Timestamp(time_unit, Some(Arc::from("UTC"))),
                )
            }
        }
    };
    Ok(cast(ts_expr, DataType::Int64))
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

fn current_date(input: ScalarFunctionInput) -> PlanResult<Expr> {
    input.arguments.zero()?;
    let timezone = Arc::clone(&input.function_context.plan_config.session_timezone);
    Ok(ScalarUDF::from(CurrentDate::new(timezone)).call(vec![]))
}

fn current_time(input: ScalarFunctionInput) -> PlanResult<Expr> {
    input.arguments.zero()?;
    let timezone = Arc::clone(&input.function_context.plan_config.session_timezone);
    Ok(ScalarUDF::from(CurrentTime::new(timezone, 6)).call(vec![]))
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

pub(super) fn list_functions() -> Vec<(&'static str, ScalarFunction)> {
    vec![
        ("curdate", F::custom(current_date)),
        ("current_date", F::custom(current_date)),
        ("current_time", F::custom(current_time)),
        (
            "current_timestamp",
            F::custom(current_timestamp_microseconds),
        ),
        ("date_from_unix_date", F::cast(DataType::Date32)),
        ("localtime", F::unknown("localtime")),
        (
            "localtimestamp",
            F::custom(current_localtimestamp_microseconds),
        ),
        ("now", F::custom(current_timestamp_microseconds)),
        (
            "time_from_micros",
            F::unary(|arg| time_from_micros(cast(arg, DataType::Int64))),
        ),
        (
            "time_from_millis",
            F::unary(|arg| time_from_micros(cast(arg, DataType::Int64) * lit(1_000_i64))),
        ),
        ("time_from_seconds", F::unary(time_from_seconds)),
        ("time_to_micros", F::unary(time_to_micros)),
        (
            "time_to_millis",
            F::unary(|arg| time_to_micros(arg) / lit(1_000_i64)),
        ),
        ("time_to_seconds", F::unary(time_to_seconds)),
        (
            "timestamp_micros",
            F::cast(DataType::Timestamp(
                TimeUnit::Microsecond,
                Some(Arc::from("UTC")),
            )),
        ),
        (
            "timestamp_millis",
            F::unary(|arg| {
                cast(
                    cast(arg, DataType::Int64) * lit(1_000_i64),
                    DataType::Timestamp(TimeUnit::Microsecond, Some(Arc::from("UTC"))),
                )
            }),
        ),
        ("timestamp_nanos", F::unknown("timestamp_nanos")),
        (
            "timestamp_seconds",
            F::unary(|arg| {
                cast(
                    cast(arg, DataType::Int64) * lit(1_000_000_i64),
                    DataType::Timestamp(TimeUnit::Microsecond, Some(Arc::from("UTC"))),
                )
            }),
        ),
        (
            "unix_date",
            F::unary(|arg| cast(cast(arg, DataType::Date32), DataType::Int32)),
        ),
        (
            "unix_micros",
            F::custom(|input| unix_time_unit(input, TimeUnit::Microsecond)),
        ),
        (
            "unix_millis",
            F::custom(|input| unix_time_unit(input, TimeUnit::Millisecond)),
        ),
        ("unix_nanos", F::unknown("unix_nanos")),
        (
            "unix_seconds",
            F::custom(|input| unix_time_unit(input, TimeUnit::Second)),
        ),
    ]
}
