// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use datafusion::arrow::datatypes::{
    DataType, IntervalDayTimeType, IntervalUnit, IntervalYearMonthType, TimeUnit,
};
use datafusion::functions::expr_fn;
use datafusion_common::{DFSchemaRef, ScalarValue};
use datafusion_expr::expr::Expr;
use datafusion_expr::{BinaryExpr, ExprSchemable, Operator, ScalarUDF, cast, lit, when};
use datafusion_functions::core::expr_ext::FieldAccessor;
use sail_common::datetime::timezone::SparkTimeZone;
use sail_common::utils::datetime::MICROS_PER_DAY;
use sail_common_datafusion::data_type::unwrap_dictionary_and_ree;
use sail_common_datafusion::utils::items::ItemTaker;
use sail_function::scalar::datetime::last_day::LastDay;
use sail_function::scalar::datetime::make_dt_interval::SparkMakeDtInterval;
use sail_function::scalar::datetime::make_interval::SparkMakeInterval;
use sail_function::scalar::datetime::next_day::NextDay;
use sail_function::scalar::datetime::time_diff::TimeDiff;
use sail_function::scalar::datetime::timestamp_cast::{
    TimestampUnitDownscale, cast_timestamp_ltz_to_ntz, cast_timestamp_ntz_to_ltz,
};
use sail_function::scalar::datetime::window_buckets::WindowBuckets;
use sail_function::scalar::explode::{Explode, ExplodeKind};
use sail_sql_analyzer::literal::interval::IntervalValue;
use sail_sql_analyzer::parser::parse_interval;

use super::trunc_extract::{date_udf, integer_part};
use super::{calendar_date_argument, session_timestamp};
use crate::error::{PlanError, PlanResult};
use crate::function::common::{
    FunctionContextInput, ScalarFunction, ScalarFunctionBuilder as F, ScalarFunctionInput,
};
use crate::function::datetime_utils::add_interval_in_session_timezone;

fn timestamp_micros(expr: Expr, schema: &DFSchemaRef) -> PlanResult<Expr> {
    let Ok(dt) = expr.get_type(schema) else {
        return Ok(cast(
            cast(expr, DataType::Timestamp(TimeUnit::Microsecond, None)),
            DataType::Int64,
        ));
    };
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

fn interval_arithmetic(input: ScalarFunctionInput, unit: &str, op: Operator) -> PlanResult<Expr> {
    let (date, interval) = input.arguments.two()?;
    let date = calendar_date_argument(date, &input.function_context)?;

    let interval = match unit.to_lowercase().as_str() {
        "years" | "year" => match interval {
            Expr::Literal(ScalarValue::Int32(Some(years)), metadata) => Expr::Literal(
                ScalarValue::IntervalYearMonth(Some(IntervalYearMonthType::make_value(years, 0))),
                metadata,
            ),
            _ => cast(
                format_interval(interval, "years"),
                DataType::Interval(IntervalUnit::YearMonth),
            ),
        },
        "months" | "month" => match interval {
            Expr::Literal(ScalarValue::Int32(Some(months)), metadata) => Expr::Literal(
                ScalarValue::IntervalYearMonth(Some(IntervalYearMonthType::make_value(0, months))),
                metadata,
            ),
            _ => cast(
                format_interval(interval, "months"),
                DataType::Interval(IntervalUnit::YearMonth),
            ),
        },
        "days" | "day" => match interval {
            Expr::Literal(ScalarValue::Int32(Some(days)), metadata) => Expr::Literal(
                ScalarValue::IntervalDayTime(Some(IntervalDayTimeType::make_value(days, 0))),
                metadata,
            ),
            _ => cast(
                format_interval(interval, "days"),
                DataType::Interval(IntervalUnit::DayTime),
            ),
        },
        _ => {
            return Err(PlanError::invalid(format!(
                "add_interval does not support interval unit type '{unit}'"
            )));
        }
    };
    Ok(Expr::BinaryExpr(BinaryExpr {
        left: Box::new(cast(date, DataType::Date32)),
        op,
        right: Box::new(interval),
    }))
}

fn format_interval(interval: Expr, unit: &str) -> Expr {
    Expr::BinaryExpr(BinaryExpr {
        left: Box::new(interval),
        op: Operator::StringConcat,
        right: Box::new(lit(format!(" {unit}"))),
    })
}

fn timestampadd_interval(
    function_name: &str,
    unit: &str,
    quantity: Expr,
    ansi_mode: bool,
) -> PlanResult<Expr> {
    let zero_i32 = || lit(0_i32);
    let zero_f64 = || lit(0_f64);
    let quantity_i32 = || cast(quantity.clone(), DataType::Int32);
    let quantity_f64 = || cast(quantity.clone(), DataType::Float64);
    let make_interval = |args: Vec<Expr>| {
        ScalarUDF::from(SparkMakeInterval::from_parts(ansi_mode, false)).call(args)
    };
    let make_dt_interval = |args: Vec<Expr>| {
        ScalarUDF::from(SparkMakeDtInterval::new().with_ansi_mode(ansi_mode)).call(args)
    };

    let normalized = unit.trim().to_uppercase();
    match normalized.as_str() {
        "YEAR" => Ok(make_interval(vec![quantity_i32()])),
        "QUARTER" => Ok(make_interval(vec![
            zero_i32(),
            cast(quantity * lit(3_i32), DataType::Int32),
        ])),
        "MONTH" => Ok(make_interval(vec![zero_i32(), quantity_i32()])),
        "WEEK" => Ok(make_dt_interval(vec![
            cast(quantity * lit(7_i32), DataType::Int32),
            zero_i32(),
            zero_i32(),
            zero_f64(),
        ])),
        "DAY" | "DAYOFYEAR" => Ok(make_dt_interval(vec![
            quantity_i32(),
            zero_i32(),
            zero_i32(),
            zero_f64(),
        ])),
        "HOUR" => Ok(make_dt_interval(vec![
            zero_i32(),
            quantity_i32(),
            zero_i32(),
            zero_f64(),
        ])),
        "MINUTE" => Ok(make_dt_interval(vec![
            zero_i32(),
            zero_i32(),
            quantity_i32(),
            zero_f64(),
        ])),
        "SECOND" => Ok(make_dt_interval(vec![
            zero_i32(),
            zero_i32(),
            zero_i32(),
            quantity_f64(),
        ])),
        "MILLISECOND" => Ok(make_dt_interval(vec![
            zero_i32(),
            zero_i32(),
            zero_i32(),
            quantity_f64() / lit(1_000_f64),
        ])),
        "MICROSECOND" => Ok(make_dt_interval(vec![
            zero_i32(),
            zero_i32(),
            zero_i32(),
            quantity_f64() / lit(1_000_000_f64),
        ])),
        _ => Err(PlanError::invalid(format!(
            "{function_name} does not support interval unit type '{unit}'"
        ))),
    }
}

fn timestampadd_with_name(input: ScalarFunctionInput, function_name: &str) -> PlanResult<Expr> {
    let (unit, quantity, timestamp) = input.arguments.three()?;
    let unit = match &unit {
        Expr::Literal(ScalarValue::Utf8(Some(s)), _)
        | Expr::Literal(ScalarValue::LargeUtf8(Some(s)), _)
        | Expr::Literal(ScalarValue::Utf8View(Some(s)), _) => s.clone(),
        Expr::Column(col) => col.name().to_string(),
        _ => {
            return Err(PlanError::invalid(format!(
                "{function_name} unit must be a string literal or keyword"
            )));
        }
    };
    let config = input.function_context.plan_config;
    let interval = timestampadd_interval(function_name, &unit, quantity, config.ansi_mode)?;
    let dt = timestamp.get_type(input.function_context.schema)?;
    if matches!(unwrap_dictionary_and_ree(&dt), DataType::Timestamp(_, None)) {
        return Ok(timestamp + interval);
    }
    let timestamp = session_timestamp(timestamp, &input.function_context)?;
    let calendar_unit = matches!(
        unit.trim().to_uppercase().as_str(),
        "DAY" | "DAYOFYEAR" | "WEEK" | "MONTH" | "QUARTER" | "YEAR"
    );
    if calendar_unit && !config.spark_timezone.is_fixed_zero_offset() {
        return Ok(add_interval_in_session_timezone(
            timestamp,
            interval,
            false,
            &config.session_timezone,
        ));
    }
    Ok(timestamp + interval)
}

fn timestampadd(input: ScalarFunctionInput) -> PlanResult<Expr> {
    timestampadd_with_name(input, "timestampadd")
}

fn dateadd(input: ScalarFunctionInput, function_name: &str) -> PlanResult<Expr> {
    match input.arguments.len() {
        2 => interval_arithmetic(input, "days", Operator::Plus),
        3 => timestampadd_with_name(input, function_name),
        _ => Err(PlanError::invalid(format!(
            "{function_name} requires 2 or 3 arguments"
        ))),
    }
}

fn date_days_arithmetic(dt1: Expr, dt2: Expr, op: Operator) -> Expr {
    let (dt1, dt2) = match (&dt1, &dt2) {
        (Expr::Literal(ScalarValue::Date32(_), _), Expr::Literal(ScalarValue::Date32(_), _)) => {
            (dt1, dt2)
        }
        _ => (cast(dt1, DataType::Date32), cast(dt2, DataType::Date32)),
    };
    let dt1 = cast(dt1, DataType::Int64);
    let dt2 = cast(dt2, DataType::Int64);
    Expr::BinaryExpr(BinaryExpr {
        left: Box::new(dt1),
        op,
        right: Box::new(dt2),
    })
}

fn timestamp_time_micros(expr: Expr, schema: &DFSchemaRef) -> PlanResult<Expr> {
    let day = lit(86_400_000_000_i64);
    let micros = timestamp_micros(expr, schema)?;
    Ok(((micros % day.clone()) + day.clone()) % day)
}

fn timestamp_day_diff(start: Expr, end: Expr, schema: &DFSchemaRef) -> PlanResult<Expr> {
    let day = lit(86_400_000_000_i64);
    let day_number = |value: Expr| -> PlanResult<Expr> {
        let micros = timestamp_micros(value, schema)?;
        let adj = when((micros.clone() % day.clone()).lt(lit(0_i64)), lit(1_i64))
            .otherwise(lit(0_i64))?;
        Ok(micros / day.clone() - adj)
    };
    let start = cast(start, DataType::Timestamp(TimeUnit::Microsecond, None));
    let end = cast(end, DataType::Timestamp(TimeUnit::Microsecond, None));
    let days = day_number(end.clone())? - day_number(start.clone())?;
    let (start_time, end_time) = (
        timestamp_time_micros(start, schema)?,
        timestamp_time_micros(end, schema)?,
    );
    let correction = when(
        days.clone()
            .gt(lit(0_i64))
            .and(end_time.clone().lt(start_time.clone())),
        lit(1_i64),
    )
    .when(
        days.clone().lt(lit(0_i64)).and(end_time.gt(start_time)),
        lit(-1_i64),
    )
    .otherwise(lit(0_i64))?;
    Ok(days - correction)
}

fn timestamp_months(expr: Expr) -> Expr {
    integer_part(expr.clone(), "YEAR", None) * lit(12) + integer_part(expr, "MONTH", None)
}

fn timestamp_month_diff(start: Expr, end: Expr, schema: &DFSchemaRef) -> PlanResult<Expr> {
    let start = cast(start, DataType::Timestamp(TimeUnit::Microsecond, None));
    let end = cast(end, DataType::Timestamp(TimeUnit::Microsecond, None));
    let start_date = cast(start.clone(), DataType::Date32);
    let end_date = cast(end.clone(), DataType::Date32);
    let start_time = timestamp_time_micros(start, schema)?;
    let end_time = timestamp_time_micros(end, schema)?;
    let end_day = cast(end_date.clone(), DataType::Int32);
    let end_date = cast(
        when(
            end_date
                .clone()
                .gt(start_date.clone())
                .and(end_time.clone().lt(start_time.clone())),
            end_day.clone() - lit(1_i32),
        )
        .when(
            end_date.lt(start_date.clone()).and(end_time.gt(start_time)),
            end_day.clone() + lit(1_i32),
        )
        .otherwise(end_day)?,
        DataType::Date32,
    );
    let packed = |date: Expr| {
        cast(timestamp_months(date.clone()), DataType::Int64) * lit(32_i64)
            + cast(integer_part(date, "DAY", None), DataType::Int64)
    };
    Ok((packed(end_date) - packed(start_date)) / lit(32_i64))
}

fn timestampdiff_calendar_unit(
    unit: &str,
    start: Expr,
    end: Expr,
    schema: &DFSchemaRef,
) -> PlanResult<Expr> {
    let months = timestamp_month_diff(start, end, schema)?;
    match unit {
        "MONTH" => Ok(months),
        "QUARTER" => Ok(months / lit(3_i64)),
        "YEAR" => Ok(months / lit(12_i64)),
        _ => Err(PlanError::internal(format!(
            "invalid timestampdiff calendar unit: {unit}"
        ))),
    }
}

fn timestampdiff_fixed_unit(
    unit: &str,
    start: Expr,
    end: Expr,
    schema: &DFSchemaRef,
) -> PlanResult<Expr> {
    let start_ts = timestamp_micros(start, schema)?;
    let end_ts = timestamp_micros(end, schema)?;
    let diff_micros = cast(
        Expr::BinaryExpr(BinaryExpr {
            left: Box::new(end_ts),
            op: Operator::Minus,
            right: Box::new(start_ts),
        }),
        DataType::Int64,
    );
    let divisor = match unit {
        "SECOND" => 1_000_000_i64,
        "MINUTE" => 60_000_000_i64,
        "HOUR" => 3_600_000_000_i64,
        "WEEK" => 7 * 24 * 3_600_000_000_i64,
        _ => 1_i64,
    };
    Ok(diff_micros / lit(divisor))
}

fn datediff(input: ScalarFunctionInput) -> PlanResult<Expr> {
    let ScalarFunctionInput {
        arguments: args,
        function_context,
    } = input;
    match args.len() {
        2 => {
            let [start, end] = <[Expr; 2]>::try_from(args)
                .map_err(|_| PlanError::invalid("datediff requires 2 or 3 arguments"))?;
            Ok(date_days_arithmetic(
                calendar_date_argument(start, &function_context)?,
                calendar_date_argument(end, &function_context)?,
                Operator::Minus,
            ))
        }
        3 => {
            let [unit, start, end] = <[Expr; 3]>::try_from(args)
                .map_err(|_| PlanError::invalid("datediff requires 2 or 3 arguments"))?;
            let unit_str = match &unit {
                Expr::Literal(ScalarValue::Utf8(Some(s)), _)
                | Expr::Literal(ScalarValue::LargeUtf8(Some(s)), _)
                | Expr::Literal(ScalarValue::Utf8View(Some(s)), _) => s.to_uppercase(),
                Expr::Column(col) => col.name().to_uppercase(),
                _ => {
                    return Err(PlanError::invalid(
                        "datediff unit must be a string literal or keyword",
                    ));
                }
            };
            match unit_str.as_str() {
                "DAY" | "MONTH" | "YEAR" | "QUARTER" | "HOUR" | "MINUTE" | "SECOND" | "WEEK" => {
                    let config = function_context.plan_config;
                    let session_timezone = &config.session_timezone;
                    let is_fixed_offset =
                        matches!(config.spark_timezone, SparkTimeZone::FixedOffset(_));
                    let is_zero_offset = config.spark_timezone.is_fixed_zero_offset();
                    let schema = function_context.schema;
                    let is_ltz = |value: &Expr| {
                        value.get_type(schema).is_ok_and(|dt| {
                            matches!(
                                unwrap_dictionary_and_ree(&dt),
                                DataType::Timestamp(_, Some(_))
                            )
                        })
                    };
                    let is_str = |value: &Expr| {
                        value
                            .get_type(schema)
                            .is_ok_and(|dt| unwrap_dictionary_and_ree(&dt).is_string())
                    };
                    let has_ltz = is_ltz(&start) || is_ltz(&end) || is_str(&start) || is_str(&end);
                    let local = |value: Expr| -> PlanResult<Expr> {
                        let dt = value.get_type(schema)?;
                        let raw = unwrap_dictionary_and_ree(&dt);
                        Ok(match raw {
                            DataType::Timestamp(_, Some(_)) => {
                                let unpacked = if &dt == raw {
                                    value
                                } else {
                                    cast(value, raw.clone())
                                };
                                cast_timestamp_ltz_to_ntz(unpacked, session_timezone, false)
                            }
                            ty if ty.is_string() => {
                                let ts = session_timestamp(value, &function_context)?;
                                cast_timestamp_ltz_to_ntz(ts, session_timezone, false)
                            }
                            DataType::Timestamp(_, None) if has_ltz && !is_zero_offset => {
                                let unpacked = if &dt == raw {
                                    value
                                } else {
                                    cast(value, raw.clone())
                                };
                                cast_timestamp_ltz_to_ntz(
                                    cast_timestamp_ntz_to_ltz(unpacked, session_timezone, false),
                                    session_timezone,
                                    false,
                                )
                            }
                            DataType::Date32 | DataType::Date64 if has_ltz && !is_zero_offset => {
                                let ts = session_timestamp(value, &function_context)?;
                                cast_timestamp_ltz_to_ntz(ts, session_timezone, false)
                            }
                            _ => value,
                        })
                    };
                    let same_offset = is_fixed_offset && is_ltz(&start) && is_ltz(&end);
                    match unit_str.as_str() {
                        "DAY" => timestamp_day_diff(local(start)?, local(end)?, schema),
                        "HOUR" | "MINUTE" | "SECOND" | "WEEK" if same_offset => {
                            timestampdiff_fixed_unit(&unit_str, start, end, schema)
                        }
                        "HOUR" | "MINUTE" | "SECOND" | "WEEK" => {
                            timestampdiff_fixed_unit(&unit_str, local(start)?, local(end)?, schema)
                        }
                        _ => timestampdiff_calendar_unit(
                            &unit_str,
                            local(start)?,
                            local(end)?,
                            schema,
                        ),
                    }
                }
                other => Err(PlanError::unsupported(format!("datediff unit: {other}"))),
            }
        }
        n => Err(PlanError::invalid(format!(
            "datediff requires 2 or 3 arguments, got {n}"
        ))),
    }
}

fn next_day(input: ScalarFunctionInput) -> PlanResult<Expr> {
    let ansi_mode = input.function_context.plan_config.ansi_mode;
    let udf = ScalarUDF::from(NextDay::new(ansi_mode));
    date_udf(input, udf)
}

fn months_between(input: ScalarFunctionInput) -> PlanResult<Expr> {
    let ScalarFunctionInput {
        mut arguments,
        function_context,
    } = input;
    let round_off = (arguments.len() == 3)
        .then(|| arguments.pop())
        .flatten()
        .unwrap_or(lit(true));
    let (date1, date2) = arguments.two()?;

    let seconds_per_day: i64 = 24 * 60 * 60;
    let seconds_in_month = cast(lit(31 * seconds_per_day), DataType::Float64);

    let session_timezone = &function_context.plan_config.session_timezone;
    let schema = function_context.schema;
    let local_date_and_seconds = |dt: Expr| -> PlanResult<(Expr, Expr)> {
        let instant = session_timestamp(dt, &function_context)?;
        let local = cast_timestamp_ltz_to_ntz(instant.clone(), session_timezone, false);
        let local_micros = timestamp_micros(local.clone(), schema)?;
        let local_time = timestamp_time_micros(local.clone(), schema)?;
        let day_start = cast_timestamp_ntz_to_ltz(
            cast(
                local_micros - local_time,
                DataType::Timestamp(TimeUnit::Microsecond, None),
            ),
            session_timezone,
            false,
        );
        let seconds = (timestamp_micros(instant, schema)? - timestamp_micros(day_start, schema)?)
            / lit(1_000_000_i64);
        Ok((local, seconds))
    };

    let date_to_months = |dt: Expr| {
        integer_part(dt.clone(), "YEAR", None) * lit(12) + integer_part(dt, "MONTH", None)
    };

    let is_last_day = |dt: Expr| {
        ScalarUDF::from(LastDay::new())
            .call(vec![cast(dt.clone(), DataType::Date32)])
            .eq(cast(dt, DataType::Date32))
    };

    let (date1, seconds1) = local_date_and_seconds(date1)?;
    let (date2, seconds2) = local_date_and_seconds(date2)?;

    let days1 = integer_part(date1.clone(), "DAY", None);
    let days2 = integer_part(date2.clone(), "DAY", None);

    let month_diff = cast(
        date_to_months(date1.clone()) - date_to_months(date2.clone()),
        DataType::Float64,
    );

    let seconds_diff = (days1.clone() - days2.clone()) * lit(seconds_per_day) + seconds1 - seconds2;

    let months_between = when(
        days1
            .eq(days2)
            .or(is_last_day(date1).and(is_last_day(date2))),
        month_diff.clone(),
    )
    .when(lit(true), month_diff + seconds_diff / seconds_in_month)
    .end()?;

    Ok(when(
        round_off,
        expr_fn::round(vec![months_between.clone(), lit(8)]),
    )
    .when(lit(true), months_between)
    .end()?)
}

fn window_interval_micros(expr: &Expr, context: &FunctionContextInput) -> PlanResult<i64> {
    let scalar = match expr {
        Expr::Literal(value, _) => value.clone(),
        other if !other.is_volatile() && other.column_refs().is_empty() => {
            context.evaluate_constant(other.clone()).map_err(|_| {
                PlanError::invalid(
                    "window durations and start time must be literal strings, intervals, or integers",
                )
            })?
        }
        _ => {
            return Err(PlanError::invalid(
                "window durations and start time must be literal strings, intervals, or integers",
            ));
        }
    };
    if let Some(s) = scalar.try_as_str().flatten() {
        return match parse_interval(s)
            .map_err(|e| PlanError::invalid(format!("invalid window interval {s:?}: {e}")))?
        {
            IntervalValue::Microsecond { microseconds, .. } => Ok(microseconds),
            _ => Err(PlanError::invalid(format!(
                "window interval must not contain months or years: {s:?}"
            ))),
        };
    }
    match &scalar {
        ScalarValue::Int32(Some(v)) => Ok(i64::from(*v)),
        ScalarValue::Int64(Some(v)) => Ok(*v),
        ScalarValue::DurationMicrosecond(Some(v)) => Ok(*v),
        ScalarValue::DurationMillisecond(Some(v)) => v
            .checked_mul(1_000)
            .ok_or_else(|| PlanError::invalid("window interval overflow")),
        ScalarValue::DurationSecond(Some(v)) => v
            .checked_mul(1_000_000)
            .ok_or_else(|| PlanError::invalid("window interval overflow")),
        ScalarValue::DurationNanosecond(Some(v)) => Ok(v.div_euclid(1_000)),
        ScalarValue::IntervalDayTime(Some(v)) => Ok(i64::from(v.days)
            .saturating_mul(MICROS_PER_DAY)
            .saturating_add(i64::from(v.milliseconds).saturating_mul(1_000))),
        ScalarValue::IntervalMonthDayNano(Some(v)) if v.months == 0 => Ok(i64::from(v.days)
            .saturating_mul(MICROS_PER_DAY)
            .saturating_add(v.nanoseconds.div_euclid(1_000))),
        _ => Err(PlanError::invalid(
            "window durations and start time must be literal strings, day-time intervals, or integers",
        )),
    }
}

#[derive(Debug, Clone, Copy)]
struct WindowSpec {
    window_duration: i64,
    slide_duration: i64,
    start_time: i64,
}

const MAX_OVERLAPPING_WINDOWS: i64 = 1_000_000;

fn parse_window_spec(args: &[Expr], context: &FunctionContextInput) -> PlanResult<WindowSpec> {
    if !(2..=4).contains(&args.len()) {
        return Err(PlanError::invalid(format!(
            "window requires 2 to 4 arguments, got {}",
            args.len()
        )));
    }
    let Some(dur_arg) = args.get(1) else {
        return Err(PlanError::internal("window missing duration argument"));
    };
    let window_duration = window_interval_micros(dur_arg, context)?;
    let slide_duration = match args.get(2) {
        Some(arg) => window_interval_micros(arg, context)?,
        None => window_duration,
    };
    let start_time = match args.get(3) {
        Some(arg) => window_interval_micros(arg, context)?,
        None => 0,
    };
    if window_duration <= 0 {
        return Err(PlanError::invalid(
            "window: the window duration must be greater than 0",
        ));
    }
    if slide_duration <= 0 {
        return Err(PlanError::invalid(
            "window: the slide duration must be greater than 0",
        ));
    }
    if slide_duration > window_duration {
        return Err(PlanError::invalid(
            "window: the slide duration must be less than or equal to the window duration",
        ));
    }
    if start_time >= slide_duration || start_time <= -slide_duration {
        return Err(PlanError::invalid(format!(
            "The `abs(start_time)`({start_time}L) must be < the `slide_duration`({slide_duration}L)."
        )));
    }
    let overlapping = window_duration
        .saturating_add(slide_duration - 1)
        .checked_div(slide_duration)
        .unwrap_or(i64::MAX);
    if overlapping > MAX_OVERLAPPING_WINDOWS {
        return Err(PlanError::invalid(format!(
            "window: ceil(windowDuration / slideDuration) = {overlapping} exceeds the limit of {MAX_OVERLAPPING_WINDOWS}"
        )));
    }
    Ok(WindowSpec {
        window_duration,
        slide_duration,
        start_time,
    })
}

fn window_time_argument(time: Expr, context: &FunctionContextInput) -> PlanResult<Expr> {
    let dt = time.get_type(context.schema)?;
    let raw = unwrap_dictionary_and_ree(&dt);
    match raw {
        DataType::Timestamp(TimeUnit::Microsecond, None) if &dt == raw => Ok(time),
        DataType::Timestamp(unit, None) => {
            let unpacked = if &dt == raw {
                time
            } else {
                cast(time, raw.clone())
            };
            match unit {
                TimeUnit::Nanosecond => Ok(ScalarUDF::from(TimestampUnitDownscale::new(
                    TimeUnit::Microsecond,
                    false,
                ))
                .call(vec![unpacked])),
                _ => Ok(cast(
                    unpacked,
                    DataType::Timestamp(TimeUnit::Microsecond, None),
                )),
            }
        }
        DataType::Timestamp(_, Some(_)) | DataType::Date32 | DataType::Date64 => {
            session_timestamp(time, context)
        }
        ty if ty.is_string() => session_timestamp(time, context),
        other => Err(PlanError::invalid(format!(
            "window requires a timestamp time column, got {other:?}"
        ))),
    }
}

fn window(input: ScalarFunctionInput) -> PlanResult<Expr> {
    let args = input.arguments;
    let spec = parse_window_spec(&args, &input.function_context)?;
    let time = args
        .into_iter()
        .next()
        .ok_or_else(|| PlanError::internal("window missing time column"))?;
    let time_ts = window_time_argument(time, &input.function_context)?;
    let buckets = ScalarUDF::from(WindowBuckets::new(
        spec.window_duration,
        spec.slide_duration,
        spec.start_time,
    ))
    .call(vec![time_ts]);
    Ok(ScalarUDF::from(Explode::new(ExplodeKind::Explode)).call(vec![buckets]))
}

fn window_time(input: ScalarFunctionInput) -> PlanResult<Expr> {
    let schema = input.function_context.schema;
    let arg = input.arguments.one()?;
    let dt = arg.get_type(schema)?;
    let end_type = match unwrap_dictionary_and_ree(&dt) {
        DataType::Struct(fields)
            if fields.len() == 2
                && fields.first().is_some_and(|f| {
                    f.name() == "start"
                        && matches!(f.data_type(), DataType::Timestamp(TimeUnit::Microsecond, _))
                })
                && fields.get(1).is_some_and(|f| {
                    f.name() == "end"
                        && matches!(f.data_type(), DataType::Timestamp(TimeUnit::Microsecond, _))
                }) =>
        {
            fields
                .get(1)
                .map(|f| f.data_type().clone())
                .ok_or_else(|| PlanError::internal("missing window end field"))?
        }
        other => {
            return Err(PlanError::invalid(format!(
                "window_time requires a window column (struct with start and end timestamps), got {other:?}"
            )));
        }
    };
    Ok(cast(
        cast(arg.field("end"), DataType::Int64) - lit(1_i64),
        end_type,
    ))
}

pub(super) fn list_functions() -> Vec<(&'static str, ScalarFunction)> {
    vec![
        (
            "add_days",
            F::custom(|input| interval_arithmetic(input, "days", Operator::Plus)),
        ),
        (
            "add_months",
            F::custom(|input| interval_arithmetic(input, "months", Operator::Plus)),
        ),
        (
            "add_years",
            F::custom(|input| interval_arithmetic(input, "years", Operator::Plus)),
        ),
        ("date_add", F::custom(|input| dateadd(input, "date_add"))),
        ("date_diff", F::custom(datediff)),
        (
            "date_sub",
            F::custom(|input| interval_arithmetic(input, "days", Operator::Minus)),
        ),
        ("dateadd", F::custom(|input| dateadd(input, "dateadd"))),
        ("datediff", F::custom(datediff)),
        (
            "last_day",
            F::custom(|input| date_udf(input, ScalarUDF::from(LastDay::new()))),
        ),
        ("months_between", F::custom(months_between)),
        ("next_day", F::custom(next_day)),
        ("session_window", F::unknown("session_window")),
        ("time_bucket", F::unknown("time_bucket")),
        ("time_diff", F::udf(TimeDiff::new())),
        ("timestamp_add", F::custom(timestampadd)),
        ("timestamp_diff", F::custom(datediff)),
        ("timestampadd", F::custom(timestampadd)),
        ("timestampdiff", F::custom(datediff)),
        ("window", F::custom(window)),
        ("window_time", F::custom(window_time)),
    ]
}
