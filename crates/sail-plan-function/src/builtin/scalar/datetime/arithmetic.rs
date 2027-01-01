// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use datafusion::arrow::datatypes::{
    DataType, IntervalDayTimeType, IntervalUnit, IntervalYearMonthType, TimeUnit,
};
use datafusion_common::ScalarValue;
use datafusion_expr::{Operator, ScalarUDF};
use datafusion_spark::function::datetime::make_dt_interval::SparkMakeDtInterval;
use datafusion_spark::function::datetime::make_interval::SparkMakeInterval;
use sail_common::utils::datetime::is_fixed_zero_offset_timezone;
use sail_common_datafusion::utils::items::ItemTaker;
use sail_function::scalar::datetime::last_day::LastDay;

use crate::builtin::common::{FunctionContextInput, ScalarFunctionInput};
use crate::builtin::scalar::datetime::utils::{
    add_interval_in_session_timezone, cast_timestamp_ltz_to_ntz, cast_timestamp_ntz_to_ltz,
    has_constant_offset,
};
use crate::builtin::scalar::datetime::{
    calendar_date_argument, integer_part, session_timestamp, timestamp_micros,
    timestamp_time_micros,
};
use crate::error::{PlanFunctionError, PlanFunctionResult};
use crate::kernel::{BoundExpr, binary, builtin, call_udf, cast, lit, private_cast, when};

pub(super) fn interval_arithmetic(
    input: ScalarFunctionInput,
    unit: &str,
    op: Operator,
) -> PlanFunctionResult<BoundExpr> {
    let (date, interval) = input.arguments.two()?;
    let date = calendar_date_argument(date, &input.function_context)?;

    let interval = match unit.to_lowercase().as_str() {
        "years" | "year" => match interval.as_literal() {
            Some(ScalarValue::Int32(Some(years))) => lit(ScalarValue::IntervalYearMonth(Some(
                IntervalYearMonthType::make_value(*years, 0),
            ))),
            _ => cast(
                format_interval(interval, "years"),
                DataType::Interval(IntervalUnit::YearMonth),
            ),
        },
        "months" | "month" => match interval.as_literal() {
            Some(ScalarValue::Int32(Some(months))) => lit(ScalarValue::IntervalYearMonth(Some(
                IntervalYearMonthType::make_value(0, *months),
            ))),
            _ => cast(
                format_interval(interval, "months"),
                DataType::Interval(IntervalUnit::YearMonth),
            ),
        },
        "days" | "day" => match interval.as_literal() {
            Some(ScalarValue::Int32(Some(days))) => lit(ScalarValue::IntervalDayTime(Some(
                IntervalDayTimeType::make_value(*days, 0),
            ))),
            _ => cast(
                format_interval(interval, "days"),
                DataType::Interval(IntervalUnit::DayTime),
            ),
        },
        _ => {
            return Err(PlanFunctionError::invalid(format!(
                "add_interval does not support interval unit type '{unit}'"
            )));
        }
    };
    Ok(binary(cast(date, DataType::Date32), op, interval))
}

pub(super) fn timestampadd(input: ScalarFunctionInput) -> PlanFunctionResult<BoundExpr> {
    timestampadd_with_name(input, "timestampadd")
}

pub(super) fn dateadd(
    input: ScalarFunctionInput,
    function_name: &str,
) -> PlanFunctionResult<BoundExpr> {
    match input.arguments.len() {
        2 => interval_arithmetic(input, "days", Operator::Plus),
        3 => timestampadd_with_name(input, function_name),
        _ => Err(PlanFunctionError::invalid(format!(
            "{function_name} requires 2 or 3 arguments"
        ))),
    }
}

pub(super) fn datediff(input: ScalarFunctionInput) -> PlanFunctionResult<BoundExpr> {
    let ScalarFunctionInput {
        arguments: args,
        function_context,
    } = input;
    match args.len() {
        2 => {
            let (start, end) = args
                .two()
                .map_err(|_| PlanFunctionError::invalid("datediff requires 2 or 3 arguments"))?;
            Ok(date_days_arithmetic(
                calendar_date_argument(start, &function_context)?,
                calendar_date_argument(end, &function_context)?,
                Operator::Minus,
            ))
        }
        3 => {
            let (unit, start, end) = args
                .three()
                .map_err(|_| PlanFunctionError::invalid("datediff requires 2 or 3 arguments"))?;
            let unit_str =
                extract_unit_keyword(&unit, &function_context, "datediff")?.to_uppercase();
            match unit_str.as_str() {
                "DAY" | "MONTH" | "YEAR" | "QUARTER" | "HOUR" | "MINUTE" | "SECOND" | "WEEK" => {
                    let session_timezone = &function_context.plan_config.session_timezone;
                    let timezone = session_timezone.as_ref();
                    let is_fixed_offset =
                        timezone.starts_with(['+', '-']) || is_fixed_zero_offset_timezone(timezone);
                    let is_ltz = |value: &BoundExpr| {
                        matches!(value.data_type(), Ok(DataType::Timestamp(_, Some(_))))
                    };
                    let has_ltz = is_ltz(&start) || is_ltz(&end);
                    let local = |value: BoundExpr| -> PlanFunctionResult<BoundExpr> {
                        Ok(match value.data_type()? {
                            DataType::Timestamp(_, Some(_)) => {
                                cast_timestamp_ltz_to_ntz(value, session_timezone, false)
                            }
                            DataType::Timestamp(_, None)
                                if has_ltz && !is_fixed_zero_offset_timezone(timezone) =>
                            {
                                cast_timestamp_ltz_to_ntz(
                                    cast_timestamp_ntz_to_ltz(value, session_timezone, false),
                                    session_timezone,
                                    false,
                                )
                            }
                            _ => value,
                        })
                    };
                    let same_offset = is_fixed_offset && is_ltz(&start) && is_ltz(&end);
                    match unit_str.as_str() {
                        "DAY" => Ok(timestamp_day_diff(local(start)?, local(end)?)),
                        "HOUR" | "MINUTE" | "SECOND" | "WEEK" if same_offset => {
                            Ok(timestampdiff_fixed_unit(&unit_str, start, end))
                        }
                        "HOUR" | "MINUTE" | "SECOND" | "WEEK" => Ok(timestampdiff_fixed_unit(
                            &unit_str,
                            local(start)?,
                            local(end)?,
                        )),
                        _ => timestampdiff_calendar_unit(&unit_str, local(start)?, local(end)?),
                    }
                }
                other => Err(PlanFunctionError::unsupported(format!(
                    "datediff unit: {other}"
                ))),
            }
        }
        n => Err(PlanFunctionError::invalid(format!(
            "datediff requires 2 or 3 arguments, got {n}"
        ))),
    }
}

pub(super) fn months_between(input: ScalarFunctionInput) -> PlanFunctionResult<BoundExpr> {
    let ScalarFunctionInput {
        mut arguments,
        function_context,
    } = input;
    let round_off = (arguments.len() == 3)
        .then(|| arguments.pop())
        .flatten()
        .unwrap_or_else(|| lit(true));
    let (first_date, second_date) = arguments.two()?;

    let seconds_per_day: i64 = 24 * 60 * 60;
    let seconds_in_month = cast(lit(31 * seconds_per_day), DataType::Float64);

    let session_timezone = &function_context.plan_config.session_timezone;
    let local_date_and_seconds = |dt: BoundExpr| -> PlanFunctionResult<(BoundExpr, BoundExpr)> {
        let instant = session_timestamp(dt, &function_context)?;
        let local = cast_timestamp_ltz_to_ntz(instant.clone(), session_timezone, false);
        let day_start = cast_timestamp_ntz_to_ltz(
            cast(
                timestamp_micros(local.clone()) - timestamp_time_micros(local.clone()),
                DataType::Timestamp(TimeUnit::Microsecond, None),
            ),
            session_timezone,
            false,
        );
        let seconds =
            (timestamp_micros(instant) - timestamp_micros(day_start)) / lit(1_000_000_i64);
        Ok((local, seconds))
    };

    let date_to_months =
        |dt: BoundExpr| integer_part(dt.clone(), "YEAR") * lit(12) + integer_part(dt, "MONTH");

    let is_last_day = |dt: BoundExpr| {
        call_udf(
            ScalarUDF::from(LastDay::new()),
            vec![cast(dt.clone(), DataType::Date32)],
        )
        .eq(cast(dt, DataType::Date32))
    };

    let (first_date, first_seconds) = local_date_and_seconds(first_date)?;
    let (second_date, second_seconds) = local_date_and_seconds(second_date)?;

    let first_days = integer_part(first_date.clone(), "DAY");
    let second_days = integer_part(second_date.clone(), "DAY");

    let month_diff = cast(
        date_to_months(first_date.clone()) - date_to_months(second_date.clone()),
        DataType::Float64,
    );

    let seconds_diff = (first_days.clone() - second_days.clone()) * lit(seconds_per_day)
        + first_seconds
        - second_seconds;

    let months_between = when(
        first_days
            .eq(second_days)
            .or(is_last_day(first_date).and(is_last_day(second_date))),
        month_diff.clone(),
    )
    .when(lit(true), month_diff + seconds_diff / seconds_in_month)
    .end()?;

    when(
        round_off,
        builtin::round(vec![months_between.clone(), lit(8)]),
    )
    .when(lit(true), months_between)
    .end()
}

fn format_interval(interval: BoundExpr, unit: &str) -> BoundExpr {
    binary(interval, Operator::StringConcat, lit(format!(" {unit}")))
}

fn timestampadd_interval(
    function_name: &str,
    unit: &str,
    quantity: BoundExpr,
) -> PlanFunctionResult<BoundExpr> {
    let zero_i32 = || lit(0_i32);
    let zero_f64 = || lit(0_f64);
    let quantity_i32 = || cast(quantity.clone(), DataType::Int32);
    let quantity_f64 = || cast(quantity.clone(), DataType::Float64);
    let make_interval =
        |args: Vec<BoundExpr>| call_udf(ScalarUDF::from(SparkMakeInterval::new()), args);
    let make_dt_interval =
        |args: Vec<BoundExpr>| call_udf(ScalarUDF::from(SparkMakeDtInterval::new()), args);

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
        _ => Err(PlanFunctionError::invalid(format!(
            "{function_name} does not support interval unit type '{unit}'"
        ))),
    }
}

fn extract_unit_keyword(
    unit: &BoundExpr,
    context: &FunctionContextInput<'_>,
    function_name: &str,
) -> PlanFunctionResult<String> {
    if let Some(s) = unit.as_str_literal() {
        return Ok(s.to_string());
    }
    if let Some(idx) = unit.argument_index()
        && let Some(name) = context.argument_display_names.get(idx)
        && !name.is_empty()
    {
        return Ok(name.clone());
    }
    Err(PlanFunctionError::invalid(format!(
        "{function_name} unit must be a string literal or keyword"
    )))
}

fn timestampadd_with_name(
    input: ScalarFunctionInput,
    function_name: &str,
) -> PlanFunctionResult<BoundExpr> {
    let (unit, quantity, timestamp) = input.arguments.three()?;
    let unit = extract_unit_keyword(&unit, &input.function_context, function_name)?;
    let interval = timestampadd_interval(function_name, &unit, quantity)?;
    if let DataType::Timestamp(_, None) = timestamp.data_type()? {
        return Ok(timestamp + interval);
    }
    let timezone = input.function_context.plan_config.session_timezone_label();
    let timestamp = cast(
        timestamp,
        DataType::Timestamp(TimeUnit::Microsecond, Some(Arc::clone(&timezone))),
    );
    let calendar_unit = matches!(
        unit.trim().to_uppercase().as_str(),
        "DAY" | "DAYOFYEAR" | "WEEK" | "MONTH" | "QUARTER" | "YEAR"
    );
    if calendar_unit && !has_constant_offset(&timezone) {
        return Ok(add_interval_in_session_timezone(
            timestamp, interval, false, &timezone,
        ));
    }
    Ok(timestamp + interval)
}

fn date_days_arithmetic(left: BoundExpr, right: BoundExpr, op: Operator) -> BoundExpr {
    let (left, right) = match (left.as_literal(), right.as_literal()) {
        (Some(ScalarValue::Date32(_)), Some(ScalarValue::Date32(_))) => (left, right),
        _ => (cast(left, DataType::Date32), cast(right, DataType::Date32)),
    };
    let left = private_cast(left, DataType::Int64);
    let right = private_cast(right, DataType::Int64);
    binary(left, op, right)
}

fn timestamp_day_diff(start: BoundExpr, end: BoundExpr) -> BoundExpr {
    let day = lit(86_400_000_000_i64);
    let day_number = |value: BoundExpr| {
        let micros = timestamp_micros(value);
        micros.clone() / day.clone()
            - when((micros % day.clone()).lt(lit(0_i64)), lit(1_i64))
                .otherwise(lit(0_i64))
                .unwrap_or_else(|_| lit(0_i64))
    };
    let start = private_cast(start, DataType::Timestamp(TimeUnit::Microsecond, None));
    let end = private_cast(end, DataType::Timestamp(TimeUnit::Microsecond, None));
    let days = day_number(end.clone()) - day_number(start.clone());
    let (start_time, end_time) = (timestamp_time_micros(start), timestamp_time_micros(end));
    days.clone()
        - when(
            days.clone()
                .gt(lit(0_i64))
                .and(end_time.clone().lt(start_time.clone())),
            lit(1_i64),
        )
        .when(
            days.lt(lit(0_i64)).and(end_time.gt(start_time)),
            lit(-1_i64),
        )
        .otherwise(lit(0_i64))
        .unwrap_or_else(|_| lit(0_i64))
}

fn timestamp_months(expr: BoundExpr) -> BoundExpr {
    integer_part(expr.clone(), "YEAR") * lit(12) + integer_part(expr, "MONTH")
}

fn timestamp_month_diff(start: BoundExpr, end: BoundExpr) -> PlanFunctionResult<BoundExpr> {
    let start = private_cast(start, DataType::Timestamp(TimeUnit::Microsecond, None));
    let end = private_cast(end, DataType::Timestamp(TimeUnit::Microsecond, None));
    let start_date = private_cast(start.clone(), DataType::Date32);
    let end_date = private_cast(end.clone(), DataType::Date32);
    let start_time = timestamp_time_micros(start);
    let end_time = timestamp_time_micros(end);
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
    let packed = |date: BoundExpr| {
        cast(timestamp_months(date.clone()), DataType::Int64) * lit(32_i64)
            + cast(integer_part(date, "DAY"), DataType::Int64)
    };
    Ok((packed(end_date) - packed(start_date)) / lit(32_i64))
}

fn timestampdiff_calendar_unit(
    unit: &str,
    start: BoundExpr,
    end: BoundExpr,
) -> PlanFunctionResult<BoundExpr> {
    let months = timestamp_month_diff(start, end)?;
    match unit {
        "MONTH" => Ok(months),
        "QUARTER" => Ok(months / lit(3_i64)),
        "YEAR" => Ok(months / lit(12_i64)),
        _ => Err(PlanFunctionError::internal(format!(
            "invalid timestampdiff calendar unit: {unit}"
        ))),
    }
}

fn timestampdiff_fixed_unit(unit: &str, start: BoundExpr, end: BoundExpr) -> BoundExpr {
    let start_ts = timestamp_micros(start);
    let end_ts = timestamp_micros(end);
    let diff_micros = cast(end_ts - start_ts, DataType::Int64);
    let divisor = match unit {
        "SECOND" => 1_000_000i64,
        "MINUTE" => 60_000_000i64,
        "HOUR" => 3_600_000_000i64,
        "WEEK" => 7 * 24 * 3_600_000_000i64,
        _ => 1i64,
    };
    diff_micros / lit(divisor)
}
