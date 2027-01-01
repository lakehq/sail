// SPDX-License-Identifier: Apache-2.0

mod arithmetic;
mod extract;
mod format;
mod parse;
mod utils;
mod window;

use std::sync::Arc;

use datafusion::arrow::datatypes::{DataType, TimeUnit};
use datafusion_expr::{Operator, ScalarUDF};
use datafusion_spark::function::datetime::make_dt_interval::SparkMakeDtInterval;
use datafusion_spark::function::datetime::make_interval::SparkMakeInterval;
use sail_common_datafusion::utils::items::ItemTaker;
use sail_function::scalar::datetime::date::Date;
use sail_function::scalar::datetime::date_part::IntegerDatePart;
use sail_function::scalar::datetime::last_day::LastDay;
use sail_function::scalar::datetime::make_time::MakeTime;
use sail_function::scalar::datetime::make_ym_interval::MakeYmInterval;
use sail_function::scalar::datetime::time_diff::TimeDiff;
use sail_function::scalar::datetime::time_trunc::TimeTrunc;
use sail_function::scalar::datetime::timestamp::Timestamp;
use sail_function::scalar::datetime::year::Year;

use crate::builtin::common::{FunctionContextInput, ScalarFunction};
use crate::builtin::scalar::datetime::arithmetic::{
    dateadd, datediff, interval_arithmetic, months_between, timestampadd,
};
use crate::builtin::scalar::datetime::extract::{
    date_part, date_trunc, date_udf, next_day, session_date_part, trunc,
};
pub(super) use crate::builtin::scalar::datetime::format::date_format;
use crate::builtin::scalar::datetime::format::{
    convert_timezone, current_date_in_session_timezone, current_localtimestamp_microseconds,
    current_time_operation, current_timestamp_microseconds, current_timezone, date_to_char,
    from_unixtime, from_utc_timestamp, to_utc_timestamp,
};
pub(super) use crate::builtin::scalar::datetime::parse::to_timestamp;
use crate::builtin::scalar::datetime::parse::{
    make_date, make_timestamp, make_timestamp_ltz, make_timestamp_ntz, time_from_micros,
    time_from_seconds, time_to_micros, time_to_seconds, to_date, to_time, to_unix_timestamp,
    try_to_time, try_to_timestamp, unix_time_unit, unix_timestamp,
};
pub(crate) use crate::builtin::scalar::datetime::utils::{
    cast_timestamp_ntz_to_ltz, cast_to_session_timestamp, coerce_timestamp_ntz_array_element,
    coerce_timestamp_ntz_arrays, coerce_timestamp_ntz_values, is_interval, is_timestamp_ntz_mix,
    session_timestamp_interval_arithmetic, session_timestamp_subtraction,
    with_timestamp_ntz_coercion,
};
pub(crate) use crate::builtin::scalar::datetime::window::window;
use crate::builtin::scalar::datetime::window::window_time;
use crate::context::DefaultTimestampType;
use crate::error::PlanFunctionResult;
use crate::kernel::{BoundExpr, call_udf, cast, lit, private_cast};

pub(crate) fn list_built_in_datetime_functions() -> Vec<(&'static str, ScalarFunction)> {
    use crate::builtin::common::ScalarFunctionBuilder as F;

    vec![
        (
            "add_years",
            F::custom(|input| interval_arithmetic(input, "years", Operator::Plus)),
        ),
        (
            "add_months",
            F::custom(|input| interval_arithmetic(input, "months", Operator::Plus)),
        ),
        (
            "add_days",
            F::custom(|input| interval_arithmetic(input, "days", Operator::Plus)),
        ),
        ("convert_timezone", F::custom(convert_timezone)),
        ("curdate", F::custom(current_date_in_session_timezone)),
        ("current_date", F::custom(current_date_in_session_timezone)),
        ("current_time", F::custom(current_time_operation)),
        (
            "current_timestamp",
            F::custom(current_timestamp_microseconds),
        ),
        ("current_timezone", F::custom(current_timezone)),
        ("date_add", F::custom(|input| dateadd(input, "date_add"))),
        ("date_diff", F::custom(datediff)),
        (
            "date_format",
            F::custom(|input| {
                let (value, format) = input.arguments.two()?;
                date_format(value, format, &input.function_context)
            }),
        ),
        ("date_from_unix_date", F::cast(DataType::Date32)),
        ("date_part", F::custom(date_part)),
        (
            "date_sub",
            F::custom(|input| interval_arithmetic(input, "days", Operator::Minus)),
        ),
        ("date_trunc", F::custom(date_trunc)),
        ("dateadd", F::custom(|input| dateadd(input, "dateadd"))),
        ("datediff", F::custom(datediff)),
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
        ("from_unixtime", F::custom(from_unixtime)),
        ("from_utc_timestamp", F::custom(from_utc_timestamp)),
        ("hour", F::custom(|input| session_date_part(input, "HOUR"))),
        (
            "last_day",
            F::custom(|input| date_udf(input, ScalarUDF::from(LastDay::new()))),
        ),
        ("localtime", F::unknown("localtime")),
        (
            "localtimestamp",
            F::custom(current_localtimestamp_microseconds),
        ),
        ("make_date", F::custom(make_date)),
        ("make_dt_interval", F::udf(SparkMakeDtInterval::new())),
        ("make_interval", F::udf(SparkMakeInterval::new())),
        ("make_time", F::udf(MakeTime::new())),
        (
            "make_timestamp",
            F::custom(|input| make_timestamp(input, false)),
        ),
        (
            "make_timestamp_ltz",
            F::custom(|input| {
                make_timestamp_ltz(
                    input.arguments,
                    &input.function_context.plan_config.session_timezone,
                    false,
                )
            }),
        ),
        (
            "make_timestamp_ntz",
            F::custom(|input| make_timestamp_ntz(input.arguments, false)),
        ),
        ("make_ym_interval", F::udf(MakeYmInterval::new())),
        (
            "minute",
            F::custom(|input| session_date_part(input, "MINUTE")),
        ),
        (
            "month",
            F::custom(|input| session_date_part(input, "MONTH")),
        ),
        ("monthname", F::custom(|input| date_to_char(input, "%b"))),
        ("months_between", F::custom(months_between)),
        ("next_day", F::custom(next_day)),
        ("now", F::custom(current_timestamp_microseconds)),
        (
            "quarter",
            F::custom(|input| session_date_part(input, "QUARTER")),
        ),
        (
            "second",
            F::custom(|input| session_date_part(input, "SECOND")),
        ),
        ("session_window", F::unknown("session_window")),
        ("time_bucket", F::unknown("time_bucket")),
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
                Some("UTC".into()),
            )),
        ),
        (
            "timestamp_millis",
            F::unary(|arg| {
                cast(
                    cast(arg, DataType::Int64) * lit(1_000_i64),
                    DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
                )
            }),
        ),
        ("timestamp_nanos", F::unknown("timestamp_nanos")),
        (
            "timestamp_seconds",
            F::unary(|arg| {
                cast(
                    cast(arg, DataType::Int64) * lit(1_000_000_i64),
                    DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
                )
            }),
        ),
        ("timestampadd", F::custom(timestampadd)),
        ("timestamp_add", F::custom(timestampadd)),
        ("timestampdiff", F::custom(datediff)),
        ("timestamp_diff", F::custom(datediff)),
        ("to_date", F::custom(to_date)),
        ("to_time", F::custom(to_time)),
        ("try_to_date", F::unknown("try_to_date")),
        ("try_to_time", F::custom(try_to_time)),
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
        ("to_utc_timestamp", F::custom(to_utc_timestamp)),
        ("trunc", F::custom(trunc)),
        ("try_make_interval", F::udf(SparkMakeInterval::new())),
        (
            "try_make_timestamp",
            F::custom(|input| make_timestamp(input, true)),
        ),
        (
            "try_make_timestamp_ltz",
            F::custom(|input| {
                make_timestamp_ltz(
                    input.arguments,
                    &input.function_context.plan_config.session_timezone,
                    true,
                )
            }),
        ),
        (
            "try_make_timestamp_ntz",
            F::custom(|input| make_timestamp_ntz(input.arguments, true)),
        ),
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
        ("time_diff", F::udf(TimeDiff::new())),
        ("time_trunc", F::udf(TimeTrunc::new())),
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
        ("unix_timestamp", F::custom(unix_timestamp)),
        (
            "weekday",
            F::custom(|input| Ok((session_date_part(input, "DOW")? + lit(6)) % lit(7))),
        ),
        (
            "weekofyear",
            F::custom(|input| Ok(cast(date_to_char(input, "%V")?, DataType::Int32))),
        ),
        ("window", F::custom(window)),
        ("window_time", F::custom(window_time)),
        (
            "year",
            F::custom(|input| date_udf(input, ScalarUDF::from(Year::new()))),
        ),
        ("years", F::custom(|input| session_date_part(input, "YEAR"))),
    ]
}

pub(super) fn integer_part(expr: BoundExpr, part: &str) -> BoundExpr {
    cast(
        call_udf(
            ScalarUDF::from(IntegerDatePart::new()),
            vec![lit(part.to_uppercase()), expr],
        ),
        DataType::Int32,
    )
}

pub(super) fn session_timestamp(
    value: BoundExpr,
    context: &FunctionContextInput,
) -> PlanFunctionResult<BoundExpr> {
    let zone = &context.plan_config.session_timezone;
    match value.data_type()? {
        DataType::Timestamp(_, Some(_)) => Ok(value),
        DataType::Date32 | DataType::Date64 | DataType::Timestamp(_, None) => {
            Ok(cast_timestamp_ntz_to_ltz(value, zone, false))
        }
        ty if ty.is_string() => Ok(call_udf(
            ScalarUDF::from(Timestamp::try_new(
                Some(Arc::clone(zone)),
                context.plan_config.ansi_mode,
                false,
            )?),
            vec![value],
        )),
        _ => Ok(cast(
            value,
            DataType::Timestamp(
                TimeUnit::Microsecond,
                Some(context.plan_config.session_timezone_label()),
            ),
        )),
    }
}

pub(super) fn calendar_date_argument(
    value: BoundExpr,
    context: &FunctionContextInput,
) -> PlanFunctionResult<BoundExpr> {
    if value.data_type()?.is_string() {
        Ok(call_udf(
            ScalarUDF::from(Date::new(!context.plan_config.ansi_mode)),
            vec![value],
        ))
    } else {
        Ok(value)
    }
}

pub(super) fn timestamp_micros(expr: BoundExpr) -> BoundExpr {
    private_cast(
        private_cast(expr, DataType::Timestamp(TimeUnit::Microsecond, None)),
        DataType::Int64,
    )
}

pub(super) fn timestamp_time_micros(expr: BoundExpr) -> BoundExpr {
    let day = lit(86_400_000_000_i64);
    ((timestamp_micros(expr) % day.clone()) + day.clone()) % day
}
