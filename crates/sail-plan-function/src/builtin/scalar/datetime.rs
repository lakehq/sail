// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use datafusion::arrow::compute::can_cast_types;
use datafusion::arrow::compute::kernels::cast_utils::IntervalUnit as DatePartUnit;
use datafusion::arrow::datatypes::{
    DataType, IntervalDayTimeType, IntervalUnit, IntervalYearMonthType, TimeUnit,
};
use datafusion_common::ScalarValue;
use datafusion_expr::{HigherOrderUDF, Operator, ScalarUDF};
use datafusion_spark::function::datetime::make_dt_interval::SparkMakeDtInterval;
use datafusion_spark::function::datetime::make_interval::SparkMakeInterval;
use sail_common::utils::datetime::{MICROS_PER_DAY, is_fixed_zero_offset_timezone};
use sail_common_datafusion::literal::LiteralValue;
use sail_common_datafusion::utils::items::ItemTaker;
use sail_common_datafusion::variant::is_variant_storage_field;
use sail_function::scalar::datetime::convert_tz::{ConvertTz, ConvertTzLazy};
use sail_function::scalar::datetime::date::Date;
use sail_function::scalar::datetime::date_format::DateFormat;
use sail_function::scalar::datetime::date_part::{DatePart, IntegerDatePart};
use sail_function::scalar::datetime::date_trunc::DateTrunc;
use sail_function::scalar::datetime::last_day::LastDay;
use sail_function::scalar::datetime::make_time::MakeTime;
use sail_function::scalar::datetime::make_timestamp_ntz::MakeTimestampNtz;
use sail_function::scalar::datetime::make_ym_interval::MakeYmInterval;
use sail_function::scalar::datetime::next_day::NextDay;
use sail_function::scalar::datetime::time::Time;
use sail_function::scalar::datetime::time_diff::TimeDiff;
use sail_function::scalar::datetime::time_trunc::TimeTrunc;
use sail_function::scalar::datetime::timestamp::Timestamp;
use sail_function::scalar::datetime::unix_timestamp::UnixTimestamp;
use sail_function::scalar::datetime::window_buckets::WindowBuckets;
use sail_function::scalar::datetime::year::Year;
use sail_function::scalar::explode::{Explode, ExplodeKind};
use sail_sql_analyzer::literal::interval::IntervalValue;
use sail_sql_analyzer::parser::parse_interval;

use super::lambda::lambda_with_fresh_parameter;
use crate::builtin::common::{FunctionContextInput, ScalarFunction, ScalarFunctionInput};
use crate::builtin::datetime_utils::{
    add_interval_in_session_timezone, cast_timestamp_ltz_to_ntz, cast_timestamp_ntz_to_ltz,
    has_constant_offset, with_session_timezone_label,
};
use crate::context::DefaultTimestampType;
use crate::error::{PlanError, PlanResult};
use crate::kernel::{
    BoundExpr, binary, call_higher_order, call_udf, case_expr, cast, lit, private_cast, try_cast,
    udf_fn, when,
};

fn integer_part(expr: BoundExpr, part: &str) -> BoundExpr {
    cast(
        call_udf(
            ScalarUDF::from(IntegerDatePart::new()),
            vec![lit(part.to_uppercase()), expr],
        ),
        DataType::Int32,
    )
}

fn session_timestamp(value: BoundExpr, context: &FunctionContextInput) -> PlanResult<BoundExpr> {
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

fn calendar_date_argument(
    value: BoundExpr,
    context: &FunctionContextInput,
) -> PlanResult<BoundExpr> {
    if value.data_type()?.is_string() {
        Ok(call_udf(
            ScalarUDF::from(Date::new(!context.plan_config.ansi_mode)),
            vec![value],
        ))
    } else {
        Ok(value)
    }
}

fn date_udf(mut input: ScalarFunctionInput, udf: ScalarUDF) -> PlanResult<BoundExpr> {
    if let Some(value) = input.arguments.first_mut() {
        *value = calendar_date_argument(value.clone(), &input.function_context)?;
    }
    Ok(call_udf(udf, input.arguments))
}

fn date_part_argument(
    value: BoundExpr,
    part: Option<&str>,
    context: &FunctionContextInput,
) -> PlanResult<BoundExpr> {
    if part.is_some_and(|p| p.trim_matches(['\'', '"']).eq_ignore_ascii_case("epoch")) {
        return Ok(value);
    }
    let value = if value.data_type()?.is_string()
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
    let timezone = &context.plan_config.session_timezone;
    let label = context.plan_config.session_timezone_label();
    if needs_wall_clock(context) && matches!(value.data_type()?, DataType::Timestamp(_, Some(_))) {
        return Ok(cast_timestamp_ltz_to_ntz(value, timezone, false));
    }
    with_session_timezone_label(value, &label)
}

fn session_date_part(input: ScalarFunctionInput, part: &str) -> PlanResult<BoundExpr> {
    let value = input.arguments.one()?;
    let context = &input.function_context;
    let value = date_part_argument(value, Some(part), context)?;
    Ok(integer_part(value, part))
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

fn trunc(input: ScalarFunctionInput) -> PlanResult<BoundExpr> {
    let (date, part) = input.arguments.two()?;
    let date = date_part_argument(date, Some("day"), &input.function_context)?;
    Ok(cast(
        udf_fn::date_trunc(trunc_part_conversion(part), date),
        DataType::Date32,
    ))
}

fn date_trunc(input: ScalarFunctionInput) -> PlanResult<BoundExpr> {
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
            return Err(PlanError::InternalError(format!(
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

fn interval_arithmetic(
    input: ScalarFunctionInput,
    unit: &str,
    op: Operator,
) -> PlanResult<BoundExpr> {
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
            return Err(PlanError::invalid(format!(
                "add_interval does not support interval unit type '{unit}'"
            )));
        }
    };
    Ok(binary(cast(date, DataType::Date32), op, interval))
}

fn format_interval(interval: BoundExpr, unit: &str) -> BoundExpr {
    binary(interval, Operator::StringConcat, lit(format!(" {unit}")))
}

fn timestampadd_interval(
    function_name: &str,
    unit: &str,
    quantity: BoundExpr,
) -> PlanResult<BoundExpr> {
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
        _ => Err(PlanError::invalid(format!(
            "{function_name} does not support interval unit type '{unit}'"
        ))),
    }
}

fn extract_unit_keyword(
    unit: &BoundExpr,
    context: &FunctionContextInput<'_>,
    function_name: &str,
) -> PlanResult<String> {
    if let Some(s) = unit.as_str_literal() {
        return Ok(s.to_string());
    }
    if let Some(idx) = unit.arg_index()
        && let Some(name) = context.argument_display_names.get(idx)
        && !name.is_empty()
    {
        return Ok(name.clone());
    }
    Err(PlanError::invalid(format!(
        "{function_name} unit must be a string literal or keyword"
    )))
}

fn timestampadd_with_name(
    input: ScalarFunctionInput,
    function_name: &str,
) -> PlanResult<BoundExpr> {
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

fn timestampadd(input: ScalarFunctionInput) -> PlanResult<BoundExpr> {
    timestampadd_with_name(input, "timestampadd")
}

fn dateadd(input: ScalarFunctionInput, function_name: &str) -> PlanResult<BoundExpr> {
    match input.arguments.len() {
        2 => interval_arithmetic(input, "days", Operator::Plus),
        3 => timestampadd_with_name(input, function_name),
        _ => Err(PlanError::invalid(format!(
            "{function_name} requires 2 or 3 arguments"
        ))),
    }
}

fn make_date(input: ScalarFunctionInput) -> PlanResult<BoundExpr> {
    let (year, month, day) = input.arguments.three()?;
    if year.is_null_literal() || month.is_null_literal() || day.is_null_literal() {
        Ok(lit(ScalarValue::Null))
    } else {
        Ok(udf_fn::make_date(year, month, day))
    }
}

fn date_days_arithmetic(dt1: BoundExpr, dt2: BoundExpr, op: Operator) -> BoundExpr {
    let (dt1, dt2) = match (dt1.as_literal(), dt2.as_literal()) {
        (Some(ScalarValue::Date32(_)), Some(ScalarValue::Date32(_))) => (dt1, dt2),
        _ => (cast(dt1, DataType::Date32), cast(dt2, DataType::Date32)),
    };
    let dt1 = private_cast(dt1, DataType::Int64);
    let dt2 = private_cast(dt2, DataType::Int64);
    binary(dt1, op, dt2)
}

fn timestamp_micros(expr: BoundExpr) -> BoundExpr {
    private_cast(
        private_cast(expr, DataType::Timestamp(TimeUnit::Microsecond, None)),
        DataType::Int64,
    )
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

fn timestamp_time_micros(expr: BoundExpr) -> BoundExpr {
    let day = lit(86_400_000_000_i64);
    ((timestamp_micros(expr) % day.clone()) + day.clone()) % day
}

fn timestamp_months(expr: BoundExpr) -> BoundExpr {
    integer_part(expr.clone(), "YEAR") * lit(12) + integer_part(expr, "MONTH")
}

fn timestamp_month_diff(start: BoundExpr, end: BoundExpr) -> PlanResult<BoundExpr> {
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
) -> PlanResult<BoundExpr> {
    let months = timestamp_month_diff(start, end)?;
    match unit {
        "MONTH" => Ok(months),
        "QUARTER" => Ok(months / lit(3_i64)),
        "YEAR" => Ok(months / lit(12_i64)),
        _ => Err(PlanError::internal(format!(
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

fn datediff(input: ScalarFunctionInput) -> PlanResult<BoundExpr> {
    let ScalarFunctionInput {
        arguments: args,
        function_context,
    } = input;
    match args.len() {
        2 => {
            let (start, end) = args
                .two()
                .map_err(|_| PlanError::invalid("datediff requires 2 or 3 arguments"))?;
            Ok(date_days_arithmetic(
                calendar_date_argument(start, &function_context)?,
                calendar_date_argument(end, &function_context)?,
                Operator::Minus,
            ))
        }
        3 => {
            let (unit, start, end) = args
                .three()
                .map_err(|_| PlanError::invalid("datediff requires 2 or 3 arguments"))?;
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
                    let local = |value: BoundExpr| -> PlanResult<BoundExpr> {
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
                other => Err(PlanError::unsupported(format!("datediff unit: {other}"))),
            }
        }
        n => Err(PlanError::invalid(format!(
            "datediff requires 2 or 3 arguments, got {n}"
        ))),
    }
}

fn session_timezone(input: &ScalarFunctionInput) -> BoundExpr {
    lit(input
        .function_context
        .plan_config
        .session_timezone_id
        .to_string())
}

fn date_to_char(input: ScalarFunctionInput, format: &str) -> PlanResult<BoundExpr> {
    let value = calendar_date_argument(input.arguments.one()?, &input.function_context)?;
    let value = match value.data_type()? {
        DataType::Timestamp(_, Some(_)) => cast(value, DataType::Date32),
        _ => value,
    };
    Ok(udf_fn::to_char(value, lit(format)))
}

fn current_timezone(input: ScalarFunctionInput) -> PlanResult<BoundExpr> {
    let session_tz = session_timezone(&input);
    input.arguments.zero()?;
    Ok(session_tz)
}

fn coerce_datetime_format(function_name: &str, format: BoundExpr) -> PlanResult<BoundExpr> {
    let data_type = format.data_type()?;
    if data_type.is_nested() {
        Err(PlanError::invalid(format!(
            "{function_name} format argument must be a string, got {data_type}"
        )))
    } else if data_type.is_string() {
        Ok(format)
    } else {
        Ok(cast(format, DataType::Utf8))
    }
}

fn declare_nullable_result(expr: BoundExpr, nullable: bool) -> PlanResult<BoundExpr> {
    if nullable && !expr.nullable()? {
        let null = lit(ScalarValue::try_from(&expr.data_type()?)?);
        when(lit(true), expr).otherwise(null)
    } else {
        Ok(expr)
    }
}

fn to_date(input: ScalarFunctionInput) -> PlanResult<BoundExpr> {
    let null_on_error = !input.function_context.plan_config.ansi_mode;
    if input.arguments.len() == 1 {
        let expr = input.arguments[0].clone();
        let data_type = expr.data_type()?;
        if data_type.is_string() {
            Ok(call_udf(
                ScalarUDF::from(Date::new(null_on_error)),
                vec![expr],
            ))
        } else if let DataType::Timestamp(unit, Some(_)) = data_type {
            let tz_label = input.function_context.plan_config.session_timezone_label();
            Ok(private_cast(
                private_cast(expr, DataType::Timestamp(unit, Some(tz_label))),
                DataType::Date32,
            ))
        } else {
            Ok(cast(expr, DataType::Date32))
        }
    } else if input.arguments.len() == 2 {
        let expr = input.arguments[0].clone();
        let format = coerce_datetime_format("to_date", input.arguments[1].clone())?;
        let expr_type = expr.data_type();
        if matches!(
            expr_type,
            Ok(DataType::Date32 | DataType::Date64 | DataType::Timestamp(_, _))
        ) {
            let nullable = !input.function_context.plan_config.ansi_mode
                || expr.nullable()?
                || format.nullable()?;
            let expr = if matches!(expr_type, Ok(DataType::Timestamp(_, None))) {
                cast(
                    timestamp_micros(expr),
                    DataType::Timestamp(
                        TimeUnit::Microsecond,
                        Some(input.function_context.plan_config.session_timezone_label()),
                    ),
                )
            } else {
                expr
            };
            return declare_nullable_result(cast(expr, DataType::Date32), nullable);
        }
        let expr = match expr_type {
            Ok(data_type) if data_type.is_string() || data_type.is_nested() => expr,
            _ => cast(expr, DataType::Utf8),
        };
        Ok(call_udf(
            ScalarUDF::from(Date::new(null_on_error)),
            vec![expr, format],
        ))
    } else {
        Err(PlanError::invalid("to_date requires 1 or 2 arguments"))
    }
}

fn validate_unix_timestamp_format(format: &BoundExpr) -> PlanResult<()> {
    match format.data_type()? {
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View | DataType::Null => Ok(()),
        data_type => Err(PlanError::invalid(format!(
            "unix_timestamp format argument must be a string, got {data_type}"
        ))),
    }
}

fn unix_timestamp(input: ScalarFunctionInput) -> PlanResult<BoundExpr> {
    let timezone = input.function_context.plan_config.session_timezone.clone();
    let ansi_mode = input.function_context.plan_config.ansi_mode;
    if input.arguments.is_empty() {
        let micros = input
            .function_context
            .plan_config
            .operation_timestamp_microseconds;
        let expr = lit(ScalarValue::TimestampSecond(
            Some(micros.div_euclid(1_000_000)),
            Some(timezone),
        ));
        Ok(cast(expr, DataType::Int64))
    } else if input.arguments.len() == 1 {
        Ok(call_udf(
            ScalarUDF::from(UnixTimestamp::new(timezone, ansi_mode)),
            input.arguments,
        ))
    } else if input.arguments.len() == 2 {
        let (expr, format) = input.arguments.two()?;
        if matches!(
            expr.data_type()?,
            DataType::Date32 | DataType::Date64 | DataType::Timestamp(_, _) | DataType::Null
        ) {
            validate_unix_timestamp_format(&format)?;
            let nullable = !ansi_mode || expr.nullable()? || format.nullable()?;
            let result = call_udf(
                ScalarUDF::from(UnixTimestamp::new(timezone, ansi_mode)),
                vec![expr],
            );
            declare_nullable_result(result, nullable)
        } else {
            Ok(call_udf(
                ScalarUDF::from(UnixTimestamp::new(timezone, ansi_mode)),
                vec![expr, format],
            ))
        }
    } else {
        Err(PlanError::invalid(
            "unix_timestamp requires 0, 1, or 2 arguments",
        ))
    }
}

fn to_unix_timestamp(input: ScalarFunctionInput) -> PlanResult<BoundExpr> {
    if !(1..=2).contains(&input.arguments.len()) {
        Err(PlanError::invalid(
            "to_unix_timestamp requires 1 or 2 arguments",
        ))
    } else {
        unix_timestamp(input)
    }
}

fn next_day(input: ScalarFunctionInput) -> PlanResult<BoundExpr> {
    let ansi_mode = input.function_context.plan_config.ansi_mode;
    let udf = ScalarUDF::from(NextDay::new(ansi_mode));
    date_udf(input, udf)
}

pub(super) fn date_format(
    value: BoundExpr,
    format: BoundExpr,
    context: &FunctionContextInput,
) -> PlanResult<BoundExpr> {
    let timezone = &context.plan_config.session_timezone;
    let value = if matches!(
        value.data_type()?,
        DataType::Date32 | DataType::Date64 | DataType::Timestamp(_, None)
    ) {
        session_timestamp(value, context)?
    } else {
        value
    };
    Ok(call_udf(
        ScalarUDF::from(DateFormat::new(Arc::clone(timezone))),
        vec![value, format],
    ))
}

fn timestamp_data_type(input: &ScalarFunctionInput, timestamp_ntz: bool) -> DataType {
    let timezone = if timestamp_ntz {
        None
    } else {
        Some(input.function_context.plan_config.session_timezone_label())
    };
    DataType::Timestamp(TimeUnit::Microsecond, timezone)
}

fn timestamp_null(input: &ScalarFunctionInput, timestamp_ntz: bool) -> BoundExpr {
    let timezone = if timestamp_ntz {
        None
    } else {
        Some(input.function_context.plan_config.session_timezone_label())
    };
    lit(ScalarValue::TimestampMicrosecond(None, timezone))
}

pub(super) fn to_timestamp(
    input: ScalarFunctionInput,
    timestamp_ntz: bool,
) -> PlanResult<BoundExpr> {
    timestamp_with_try(input, timestamp_ntz, false)
}

fn to_time(input: ScalarFunctionInput) -> PlanResult<BoundExpr> {
    time_with_try(input, false)
}

fn try_to_time(input: ScalarFunctionInput) -> PlanResult<BoundExpr> {
    time_with_try(input, true)
}

fn time_with_try(input: ScalarFunctionInput, is_try: bool) -> PlanResult<BoundExpr> {
    let udf = ScalarUDF::from(Time::new(is_try));
    if input.arguments.len() == 1 {
        Ok(call_udf(udf, input.arguments))
    } else if input.arguments.len() == 2 {
        let (expr, format) = input.arguments.two()?;
        Ok(call_udf(udf, vec![expr, format]))
    } else {
        let name = if is_try { "try_to_time" } else { "to_time" };
        Err(PlanError::invalid(format!(
            "{name} requires 1 or 2 arguments"
        )))
    }
}

fn time_to_micros(expr: BoundExpr) -> BoundExpr {
    cast(
        cast(expr, DataType::Time64(TimeUnit::Microsecond)),
        DataType::Int64,
    )
}

fn time_to_seconds(expr: BoundExpr) -> BoundExpr {
    cast(
        cast(time_to_micros(expr), DataType::Float64) / lit(1_000_000.0_f64),
        DataType::Decimal128(14, 6),
    )
}

fn time_from_micros(micros: BoundExpr) -> BoundExpr {
    cast(micros, DataType::Time64(TimeUnit::Microsecond))
}

fn time_from_seconds(expr: BoundExpr) -> BoundExpr {
    time_from_micros(cast(
        udf_fn::round(vec![cast(expr, DataType::Float64) * lit(1_000_000.0_f64)]),
        DataType::Int64,
    ))
}

fn try_to_timestamp(input: ScalarFunctionInput, timestamp_ntz: bool) -> PlanResult<BoundExpr> {
    timestamp_with_try(input, timestamp_ntz, true)
}

fn timestamp_with_try(
    input: ScalarFunctionInput,
    timestamp_ntz: bool,
    is_try: bool,
) -> PlanResult<BoundExpr> {
    let data_type = timestamp_data_type(&input, timestamp_ntz);
    let ansi_mode = input.function_context.plan_config.ansi_mode;
    let timezone = if timestamp_ntz {
        None
    } else {
        Some(input.function_context.plan_config.session_timezone.clone())
    };
    if input.arguments.len() == 1 {
        let expr = input.arguments.one()?;
        let expr_type = expr.data_type()?;
        if expr_type.is_string() || (!timestamp_ntz && expr_type.is_numeric()) {
            let udf = ScalarUDF::from(Timestamp::try_new(timezone, ansi_mode, is_try)?);
            Ok(call_udf(udf, vec![expr]))
        } else {
            match (&expr_type, &data_type) {
                (DataType::Timestamp(_, Some(_)), DataType::Timestamp(_, None)) => {
                    return Ok(cast_timestamp_ltz_to_ntz(
                        expr,
                        &input.function_context.plan_config.session_timezone,
                        is_try,
                    ));
                }
                (
                    DataType::Timestamp(_, None) | DataType::Date32 | DataType::Date64,
                    DataType::Timestamp(_, Some(_)),
                ) => {
                    return Ok(cast_timestamp_ntz_to_ltz(
                        expr,
                        &input.function_context.plan_config.session_timezone,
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
        let value = &input.arguments[0];
        let value_type = value.data_type()?;
        if matches!(
            value_type,
            DataType::Timestamp(_, _) | DataType::Date32 | DataType::Date64
        ) {
            let format = coerce_datetime_format("to_timestamp", input.arguments[1].clone())?;
            let nullable = is_try || !ansi_mode || value.nullable()? || format.nullable()?;
            let value = match value_type {
                DataType::Timestamp(_, _) => value.clone(),
                _ => cast_timestamp_ntz_to_ltz(
                    value.clone(),
                    &input.function_context.plan_config.session_timezone,
                    is_try,
                ),
            };
            let micros = timestamp_micros(value);
            return declare_nullable_result(cast(micros, data_type), nullable);
        }
        let null = timestamp_null(&input, timestamp_ntz);
        if input.arguments.iter().any(|a| a.is_null_literal()) {
            return Ok(null);
        }
        let arguments = input.arguments;
        Ok(cast(
            call_udf(
                ScalarUDF::from(Timestamp::try_new(timezone, ansi_mode, is_try)?),
                arguments,
            ),
            data_type,
        ))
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

fn from_unixtime(input: ScalarFunctionInput) -> PlanResult<BoundExpr> {
    let (expr, format) = if input.arguments.len() == 1 {
        let expr = input.arguments.one()?;
        Ok((expr, lit("yyyy-MM-dd HH:mm:ss")))
    } else if input.arguments.len() == 2 {
        input.arguments.two()
    } else {
        return Err(PlanError::invalid(
            "from_unixtime requires 1 or 2 arguments",
        ));
    }?;

    let timezone = input.function_context.plan_config.session_timezone.clone();
    let expr = cast(
        expr,
        DataType::Timestamp(TimeUnit::Second, Some(timezone.clone())),
    );
    Ok(call_udf(
        ScalarUDF::from(DateFormat::new_nullable(timezone)),
        vec![expr, format],
    ))
}

fn unix_time_unit(input: ScalarFunctionInput, time_unit: TimeUnit) -> PlanResult<BoundExpr> {
    let arg = input.arguments.one()?;
    Ok(cast(
        cast(
            arg,
            DataType::Timestamp(
                time_unit,
                Some(input.function_context.plan_config.session_timezone.clone()),
            ),
        ),
        DataType::Int64,
    ))
}

fn current_date_in_session_timezone(input: ScalarFunctionInput) -> PlanResult<BoundExpr> {
    if !input.arguments.is_empty() {
        return Err(PlanError::invalid(format!(
            "current_date expects 0 arguments, got {}",
            input.arguments.len()
        )));
    }
    let timezone = input.function_context.plan_config.session_timezone.clone();
    let micros = input
        .function_context
        .plan_config
        .operation_timestamp_microseconds;
    let now = lit(ScalarValue::TimestampMicrosecond(
        Some(micros),
        Some(timezone),
    ));
    Ok(cast(now, DataType::Date32))
}

fn current_timestamp_microseconds(input: ScalarFunctionInput) -> PlanResult<BoundExpr> {
    match input.arguments.as_slice() {
        [] => {}
        [precision] => {
            let invalid =
                || PlanError::invalid("timestamp precision must be a constant integer from 6 to 9");
            if precision.is_volatile() || precision.has_non_constant_arg() {
                return Err(invalid());
            }
            let value = precision.as_literal().ok_or_else(invalid)?;
            match LiteralValue(value).try_to_i32().map_err(|_| invalid())? {
                6 => {}
                7..=9 => return Err(PlanError::todo("nanosecond timestamp precision")),
                _ => return Err(invalid()),
            }
        }
        _ => {
            return Err(PlanError::invalid(
                "expected zero arguments or a timestamp precision",
            ));
        }
    }
    let timezone = input.function_context.plan_config.session_timezone.clone();
    let micros = input
        .function_context
        .plan_config
        .operation_timestamp_microseconds;
    Ok(lit(ScalarValue::TimestampMicrosecond(
        Some(micros),
        Some(timezone),
    )))
}

fn current_localtimestamp_microseconds(input: ScalarFunctionInput) -> PlanResult<BoundExpr> {
    let expr = current_timestamp_microseconds(input)?;
    Ok(udf_fn::to_local_time(vec![expr]))
}

fn current_time_operation(input: ScalarFunctionInput) -> PlanResult<BoundExpr> {
    let target_type = match input.arguments.as_slice() {
        [] => DataType::Time64(TimeUnit::Microsecond),
        [precision] => {
            let invalid =
                || PlanError::invalid("time precision must be a constant integer from 0 to 6");
            if precision.is_volatile() || precision.has_non_constant_arg() {
                return Err(invalid());
            }
            let value = precision.as_literal().ok_or_else(invalid)?;
            match LiteralValue(value).try_to_i32().map_err(|_| invalid())? {
                0 => DataType::Time32(TimeUnit::Second),
                3 => DataType::Time32(TimeUnit::Millisecond),
                6 => DataType::Time64(TimeUnit::Microsecond),
                1 | 2 | 4 | 5 => DataType::Time64(TimeUnit::Microsecond),
                _ => return Err(invalid()),
            }
        }
        _ => {
            return Err(PlanError::invalid(
                "expected zero arguments or a time precision",
            ));
        }
    };
    let timezone = input.function_context.plan_config.session_timezone.clone();
    let micros = input
        .function_context
        .plan_config
        .operation_timestamp_microseconds;
    let now = lit(ScalarValue::TimestampMicrosecond(
        Some(micros),
        Some(timezone),
    ));
    let local_ts = udf_fn::to_local_time(vec![now]);
    let local_micros = private_cast(local_ts, DataType::Int64);
    let day_micros = lit(MICROS_PER_DAY);
    let rem = local_micros % day_micros.clone();
    let time_of_day_micros =
        when(rem.clone().lt(lit(0_i64)), rem.clone() + day_micros).otherwise(rem)?;
    let time64 = private_cast(time_of_day_micros, DataType::Time64(TimeUnit::Microsecond));
    if target_type == DataType::Time64(TimeUnit::Microsecond) {
        Ok(time64)
    } else {
        Ok(private_cast(time64, target_type))
    }
}

fn convert_tz(
    from_tz: BoundExpr,
    to_tz: BoundExpr,
    ts: BoundExpr,
    classic: bool,
    with_null_short_circuit: bool,
) -> PlanResult<BoundExpr> {
    let func = ConvertTz::new(classic);
    if with_null_short_circuit {
        let arguments = [from_tz, to_tz, ts]
            .into_iter()
            .map(|argument| lambda_with_fresh_parameter(argument, "_convert_tz"))
            .collect::<Vec<_>>();
        Ok(call_higher_order(
            HigherOrderUDF::new_from_impl(ConvertTzLazy::new(func.with_null_short_circuit())),
            arguments,
        ))
    } else {
        Ok(call_udf(ScalarUDF::from(func), vec![from_tz, to_tz, ts]))
    }
}

fn validate_convert_timezone_zone(expr: &BoundExpr) -> PlanResult<()> {
    let field = expr.field_ref()?;
    if !can_cast_types(field.data_type(), &DataType::Utf8)
        && !is_variant_storage_field(field.as_ref())
    {
        return Err(PlanError::invalid(format!(
            "convert_timezone time zone arguments must be castable to string, got {}",
            field.data_type()
        )));
    }
    Ok(())
}

fn ntz_timestamp_and_unit(
    ts: BoundExpr,
    timezone: &str,
    ansi_mode: bool,
) -> PlanResult<(BoundExpr, TimeUnit)> {
    match ts.data_type()? {
        DataType::Timestamp(_, Some(_)) => Ok((
            cast_timestamp_ltz_to_ntz(ts, timezone, false),
            TimeUnit::Microsecond,
        )),
        DataType::Timestamp(unit, None) => Ok((ts, unit)),
        DataType::Null | DataType::Date32 | DataType::Date64 => {
            let unit = TimeUnit::Microsecond;
            Ok((cast(ts, DataType::Timestamp(unit, None)), unit))
        }
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View => {
            let unit = TimeUnit::Microsecond;
            let ts = call_udf(
                ScalarUDF::from(Timestamp::try_new(None, ansi_mode, false)?),
                vec![ts],
            );
            Ok((ts, unit))
        }
        x => Err(PlanError::invalid(format!(
            "invalid NTZ timestamp type: {x:?}"
        ))),
    }
}

fn convert_timezone(input: ScalarFunctionInput) -> PlanResult<BoundExpr> {
    let session_tz = input.function_context.plan_config.session_timezone.clone();
    let args = input.arguments;
    let (from_tz, to_tz, ts) = match args.len() {
        3 => Ok(args.three()?),
        2 => {
            let (to_tz, ts) = args.two()?;
            Ok((lit(session_tz.to_string()), to_tz, ts))
        }
        _ => Err(PlanError::invalid(format!(
            "convert_timezone takes 2 or 3 arguments, got {args:?}"
        ))),
    }?;
    validate_convert_timezone_zone(&from_tz)?;
    validate_convert_timezone_zone(&to_tz)?;
    let (ts, _unit) = ntz_timestamp_and_unit(
        ts,
        &session_tz,
        input.function_context.plan_config.ansi_mode,
    )?;
    let requires_scalar_evaluation = [&from_tz, &to_tz, &ts].into_iter().any(|argument| {
        argument.contains_python_udf() || argument.contains_udf_named("spark_cast_to_variant")
    });

    if requires_scalar_evaluation {
        Ok(call_udf(
            ScalarUDF::from(ConvertTz::new(true).with_null_short_circuit()),
            vec![from_tz, to_tz, ts],
        ))
    } else {
        convert_tz(from_tz, to_tz, ts, true, true)
    }
}

fn utc_ntz_timestamp_and_unit(
    ts: BoundExpr,
    session_tz: &Arc<str>,
    ansi_mode: bool,
) -> PlanResult<(BoundExpr, TimeUnit)> {
    let (ts, unit) = match ts.data_type()? {
        DataType::Timestamp(unit, Some(_)) => (ts, unit),
        DataType::Timestamp(unit, None) => {
            let ts = private_cast(ts, DataType::Timestamp(unit, Some(session_tz.clone())));
            (ts, unit)
        }
        DataType::Date32 | DataType::Date64 => {
            let unit = TimeUnit::Microsecond;
            let ts = private_cast(ts, DataType::Timestamp(unit, Some(session_tz.clone())));
            (ts, unit)
        }
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View => {
            let unit = TimeUnit::Microsecond;
            let ts = call_udf(
                ScalarUDF::from(Timestamp::try_new(
                    Some(session_tz.clone()),
                    ansi_mode,
                    false,
                )?),
                vec![ts],
            );
            (ts, unit)
        }
        x => {
            return Err(PlanError::invalid(format!(
                "invalid UTC NTZ timestamp type: {x:?}"
            )));
        }
    };
    let ts = private_cast(ts, DataType::Timestamp(unit, None));
    Ok((ts, unit))
}

fn from_utc_timestamp(input: ScalarFunctionInput) -> PlanResult<BoundExpr> {
    let session_tz = input.function_context.plan_config.session_timezone.clone();
    let (ts, to_tz) = input.arguments.two()?;
    let (ts, unit) = utc_ntz_timestamp_and_unit(
        ts,
        &session_tz,
        input.function_context.plan_config.ansi_mode,
    )?;
    let ts = convert_tz(lit("UTC"), to_tz, ts, false, false)?;
    let ts = cast(
        cast(ts, DataType::Int64),
        DataType::Timestamp(unit, Some(Arc::from("UTC"))),
    );
    Ok(cast(ts, DataType::Timestamp(unit, Some(session_tz))))
}

fn to_utc_timestamp(input: ScalarFunctionInput) -> PlanResult<BoundExpr> {
    let session_tz = input.function_context.plan_config.session_timezone.clone();
    let (ts, from_tz) = input.arguments.two()?;
    let (ts, unit) = utc_ntz_timestamp_and_unit(
        ts,
        &session_tz,
        input.function_context.plan_config.ansi_mode,
    )?;
    let ts = convert_tz(from_tz, lit("UTC"), ts, false, false)?;
    let ts = cast(
        cast(ts, DataType::Int64),
        DataType::Timestamp(unit, Some(Arc::from("UTC"))),
    );
    Ok(cast(ts, DataType::Timestamp(unit, Some(session_tz))))
}

fn make_timestamp_ltz(
    args: Vec<BoundExpr>,
    session_tz: &Arc<str>,
    is_try: bool,
) -> PlanResult<BoundExpr> {
    let ntz_ts = if args.len() == 2 || args.len() == 6 {
        call_udf(ScalarUDF::from(MakeTimestampNtz::new(is_try)), args)
    } else if args.len() == 3 || args.len() == 7 {
        let mut args = args;
        let Some(from_tz) = args.pop() else {
            unreachable!()
        };
        let ntz_ts = call_udf(ScalarUDF::from(MakeTimestampNtz::new(is_try)), args);
        convert_tz(from_tz, lit(session_tz.to_string()), ntz_ts, true, false)?
    } else {
        return Err(PlanError::invalid(format!(
            "{}make_timestamp_ltz requires 2, 3, 6 or 7 arguments, got {:?}",
            if is_try { "try_" } else { "" },
            args
        )));
    };
    Ok(cast(
        ntz_ts,
        DataType::Timestamp(TimeUnit::Microsecond, Some(session_tz.clone())),
    ))
}

fn make_timestamp_ntz(args: Vec<BoundExpr>, is_try: bool) -> PlanResult<BoundExpr> {
    if args.len() == 2 || args.len() == 6 {
        Ok(call_udf(
            ScalarUDF::from(MakeTimestampNtz::new(is_try)),
            args,
        ))
    } else {
        Err(PlanError::invalid(format!(
            "{}make_timestamp_ntz requires 2 or 6 arguments, got {:?}",
            if is_try { "try_" } else { "" },
            args
        )))
    }
}

fn make_timestamp(input: ScalarFunctionInput, is_try: bool) -> PlanResult<BoundExpr> {
    let session_tz = &input.function_context.plan_config.session_timezone;
    let mut args = input.arguments;
    if args.len() == 1 {
        args.push(lit(ScalarValue::Time64Microsecond(Some(0))));
    }
    match input.function_context.plan_config.default_timestamp_type {
        DefaultTimestampType::TimestampLtz => make_timestamp_ltz(args, session_tz, is_try),
        DefaultTimestampType::TimestampNtz => {
            if args.len() == 3 || args.len() == 7 {
                args.pop();
            }
            make_timestamp_ntz(args, is_try)
        }
    }
}

fn date_part(input: ScalarFunctionInput) -> PlanResult<BoundExpr> {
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

fn months_between(input: ScalarFunctionInput) -> PlanResult<BoundExpr> {
    let ScalarFunctionInput {
        mut arguments,
        function_context,
    } = input;
    let round_off = (arguments.len() == 3)
        .then(|| arguments.pop())
        .flatten()
        .unwrap_or_else(|| lit(true));
    let (date1, date2) = arguments.two()?;

    let seconds_per_day: i64 = 24 * 60 * 60;
    let seconds_in_month = cast(lit(31 * seconds_per_day), DataType::Float64);

    let session_timezone = &function_context.plan_config.session_timezone;
    let local_date_and_seconds = |dt: BoundExpr| -> PlanResult<(BoundExpr, BoundExpr)> {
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

    let (date1, seconds1) = local_date_and_seconds(date1)?;
    let (date2, seconds2) = local_date_and_seconds(date2)?;

    let days1 = integer_part(date1.clone(), "DAY");
    let days2 = integer_part(date2.clone(), "DAY");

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

    when(
        round_off,
        udf_fn::round(vec![months_between.clone(), lit(8)]),
    )
    .when(lit(true), months_between)
    .end()
}

fn window_interval_micros(expr: &BoundExpr) -> PlanResult<i64> {
    let Some(value) = expr.as_literal() else {
        return Err(PlanError::invalid(
            "window durations and start time must be literal strings, intervals, or integers",
        ));
    };
    if let Some(s) = value.try_as_str().flatten() {
        return match parse_interval(s)
            .map_err(|e| PlanError::invalid(format!("invalid window interval {s:?}: {e}")))?
        {
            IntervalValue::Microsecond { microseconds, .. } => Ok(microseconds),
            _ => Err(PlanError::invalid(format!(
                "window interval must not contain months or years: {s:?}"
            ))),
        };
    }
    match value {
        ScalarValue::Int32(Some(v)) => Ok(*v as i64),
        ScalarValue::Int64(Some(v)) => Ok(*v),
        ScalarValue::DurationMicrosecond(Some(v)) => Ok(*v),
        ScalarValue::DurationMillisecond(Some(v)) => Ok(*v * 1_000),
        ScalarValue::DurationSecond(Some(v)) => Ok(*v * 1_000_000),
        ScalarValue::DurationNanosecond(Some(v)) => Ok(*v / 1_000),
        ScalarValue::IntervalDayTime(Some(v)) => {
            Ok(v.days as i64 * MICROS_PER_DAY + v.milliseconds as i64 * 1_000)
        }
        ScalarValue::IntervalMonthDayNano(Some(v)) if v.months == 0 => {
            Ok(v.days as i64 * MICROS_PER_DAY + v.nanoseconds / 1_000)
        }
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

fn parse_window_spec(args: &[BoundExpr]) -> PlanResult<WindowSpec> {
    if !(2..=4).contains(&args.len()) {
        return Err(PlanError::invalid(format!(
            "window requires 2 to 4 arguments, got {}",
            args.len()
        )));
    }
    let window_duration = window_interval_micros(&args[1])?;
    let slide_duration = match args.get(2) {
        Some(arg) => window_interval_micros(arg)?,
        None => window_duration,
    };
    let start_time = match args.get(3) {
        Some(arg) => window_interval_micros(arg)?,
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
    let overlapping = (window_duration + slide_duration - 1) / slide_duration;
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

fn window_field_type(
    time_type: &DataType,
    session_tz: &std::sync::Arc<str>,
) -> PlanResult<DataType> {
    Ok(match time_type {
        DataType::Timestamp(_, tz) => DataType::Timestamp(TimeUnit::Microsecond, tz.clone()),
        DataType::Date32
        | DataType::Date64
        | DataType::Utf8
        | DataType::LargeUtf8
        | DataType::Utf8View => {
            DataType::Timestamp(TimeUnit::Microsecond, Some(session_tz.clone()))
        }
        other => {
            return Err(PlanError::invalid(format!(
                "window requires a timestamp time column, got {other:?}"
            )));
        }
    })
}

pub(crate) fn window(input: ScalarFunctionInput) -> PlanResult<BoundExpr> {
    let args = input.arguments;
    let spec = parse_window_spec(&args)?;
    let session_tz = input.function_context.plan_config.session_timezone.clone();
    let time = args
        .into_iter()
        .next()
        .ok_or_else(|| PlanError::internal("window missing time column"))?;
    let field_type = window_field_type(&time.data_type()?, &session_tz)?;
    let time_ts = cast(time, field_type);
    let buckets = call_udf(
        ScalarUDF::from(WindowBuckets::new(
            spec.window_duration,
            spec.slide_duration,
            spec.start_time,
        )),
        vec![time_ts],
    );
    Ok(call_udf(
        ScalarUDF::from(Explode::new(ExplodeKind::Explode)),
        vec![buckets],
    ))
}

fn window_time(input: ScalarFunctionInput) -> PlanResult<BoundExpr> {
    let arg = input.arguments.one()?;
    let end_type = match arg.data_type()? {
        DataType::Struct(fields)
            if fields.len() == 2
                && fields[0].name() == "start"
                && fields[1].name() == "end"
                && matches!(
                    fields[0].data_type(),
                    DataType::Timestamp(TimeUnit::Microsecond, _)
                )
                && matches!(
                    fields[1].data_type(),
                    DataType::Timestamp(TimeUnit::Microsecond, _)
                ) =>
        {
            fields[1].data_type().clone()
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

pub(super) fn list_built_in_datetime_functions() -> Vec<(&'static str, ScalarFunction)> {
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
