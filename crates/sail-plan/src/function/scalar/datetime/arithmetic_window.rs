// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use datafusion::arrow::datatypes::{DataType, Field, TimeUnit};
use datafusion_common::ScalarValue;
use datafusion_expr::expr::{Cast, Expr};
use datafusion_expr::{BinaryExpr, ExprSchemable, Operator, ScalarUDF, cast, lit, try_cast};
use datafusion_functions::core::expr_ext::FieldAccessor;
use sail_common::utils::datetime::MICROS_PER_DAY;
use sail_common_datafusion::data_type::{unpacked_values_nullable, unwrap_dictionary_and_ree};
use sail_common_datafusion::utils::items::ItemTaker;
use sail_function::scalar::conversion::cast_string_to_int32::CastStringToInt32;
use sail_function::scalar::datetime::date_arithmetic::{
    DateArithmetic, MonthsBetween, TimestampDiff,
};
use sail_function::scalar::datetime::last_day::LastDay;
use sail_function::scalar::datetime::next_day::NextDay;
use sail_function::scalar::datetime::time_diff::TimeDiff;
use sail_function::scalar::datetime::timestamp_add_interval::TimestampAddInterval;
use sail_function::scalar::datetime::timestamp_cast::{
    TimestampUnitDownscale, cast_timestamp_ntz_to_ltz,
};
use sail_function::scalar::datetime::window_buckets::WindowBuckets;
use sail_function::scalar::explode::{Explode, ExplodeKind};
use sail_python_udf::udf::expr_contains_python_udf;
use sail_sql_analyzer::literal::interval::IntervalValue;
use sail_sql_analyzer::parser::parse_interval;

use super::constructors::coerce_ansi_store_assign_int32;
use super::session_timestamp;
use super::trunc_extract::{coerce_time_argument, coerce_to_session_date, date_udf};
use crate::config::DefaultTimestampType;
use crate::error::{PlanError, PlanResult};
use crate::function::common::{
    FunctionContextInput, ScalarFunction, ScalarFunctionBuilder as F, ScalarFunctionInput,
};

fn coerce_date_parameter(
    value: Expr,
    context: &FunctionContextInput,
    func_name: &str,
    param_idx: usize,
) -> PlanResult<Expr> {
    let dt = value.get_type(context.schema)?;
    let raw = unwrap_dictionary_and_ree(&dt);
    match raw {
        DataType::Date32 | DataType::Date64 => Ok(value),
        DataType::Null => Ok(cast(value, DataType::Date32)),
        DataType::Timestamp(_, _) => coerce_to_session_date(value, context, true),
        ty if ty.is_string() => coerce_to_session_date(value, context, true),
        _ => Err(PlanError::AnalysisError(format!(
            "[DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE] Cannot resolve `{func_name}` due to data type mismatch: parameter {param_idx} requires the \"DATE\" type, however got \"{dt}\"."
        ))),
    }
}

/// Coerces an argument for Spark `ExpectsInputTypes(..., TypeCollection(IntegerType, ShortType, ByteType))`
/// (`date_add`, `date_sub`, `add_days`, `add_years`): accepts `Int8/16/32`, `UInt8/16`, `String`,
/// and `Null`, while rejecting `Int64`, `UInt32`, `UInt64`, `Float*`, and `Decimal*` at analysis.
fn coerce_expects_int32(
    expr: Expr,
    context: &FunctionContextInput,
    func_name: &str,
    param_idx: usize,
) -> PlanResult<Expr> {
    let (_, field) = expr.to_field(context.schema)?;
    let dt = field.data_type();
    let leaf = unwrap_dictionary_and_ree(dt);
    let input_nullable = field.is_nullable() || dt.is_null() || unpacked_values_nullable(dt);
    let ansi_mode = context.plan_config.ansi_mode;

    match leaf {
        DataType::Null => Ok(cast(expr, DataType::Int32)),
        DataType::Int32 => {
            if dt == &DataType::Int32 {
                Ok(expr)
            } else {
                Ok(Expr::Cast(Cast::new_from_field(
                    Box::new(expr),
                    Arc::new(Field::new(field.name(), DataType::Int32, input_nullable)),
                )))
            }
        }
        DataType::Int8 | DataType::Int16 | DataType::UInt8 | DataType::UInt16 => {
            Ok(Expr::Cast(Cast::new_from_field(
                Box::new(expr),
                Arc::new(Field::new(field.name(), DataType::Int32, input_nullable)),
            )))
        }
        leaf if leaf.is_string() => {
            if ansi_mode {
                Ok(expr)
            } else {
                let unwrapped = if dt != leaf {
                    cast(expr, leaf.clone())
                } else {
                    expr
                };
                Ok(ScalarUDF::from(CastStringToInt32::new()).call(vec![unwrapped]))
            }
        }
        _ => Err(PlanError::AnalysisError(format!(
            "[DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE] Cannot resolve `{func_name}` due to data type mismatch: parameter {param_idx} requires the (\"INT\" or \"SMALLINT\" or \"TINYINT\") type, however got \"{dt}\"."
        ))),
    }
}

/// Performs Spark's `ImplicitCastInputTypes` (`Cast.canANSIStoreAssign(inType, LongType)`)
/// coercion for `timestampadd` `quantity` (`Int64`).
fn coerce_ansi_store_assign_int64(
    expr: Expr,
    context: &FunctionContextInput,
    func_name: &str,
    param_idx: usize,
) -> PlanResult<Expr> {
    let (_, field) = expr.to_field(context.schema)?;
    let dt = field.data_type();
    let leaf = unwrap_dictionary_and_ree(dt);
    let input_nullable = field.is_nullable() || dt.is_null() || unpacked_values_nullable(dt);
    let ansi_mode = context.plan_config.ansi_mode;

    match leaf {
        DataType::Null => Ok(cast(expr, DataType::Int64)),
        DataType::Int64 => {
            if dt == &DataType::Int64 {
                Ok(expr)
            } else {
                Ok(Expr::Cast(Cast::new_from_field(
                    Box::new(expr),
                    Arc::new(Field::new(field.name(), DataType::Int64, input_nullable)),
                )))
            }
        }
        DataType::Int8
        | DataType::Int16
        | DataType::Int32
        | DataType::UInt8
        | DataType::UInt16
        | DataType::UInt32 => Ok(Expr::Cast(Cast::new_from_field(
            Box::new(expr),
            Arc::new(Field::new(field.name(), DataType::Int64, input_nullable)),
        ))),
        leaf if leaf.is_string() => Ok(expr),
        DataType::UInt64
        | DataType::Float16
        | DataType::Float32
        | DataType::Float64
        | DataType::Decimal32(_, _)
        | DataType::Decimal64(_, _)
        | DataType::Decimal128(_, _)
        | DataType::Decimal256(_, _) => {
            if ansi_mode {
                Ok(expr)
            } else {
                Ok(try_cast(expr, DataType::Int64))
            }
        }
        _ => Err(PlanError::AnalysisError(format!(
            "[DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE] Cannot resolve `{func_name}` due to data type mismatch: parameter {param_idx} requires the \"BIGINT\" type, however got \"{dt}\"."
        ))),
    }
}

fn coerce_ltz_timestamp_preserve_unit(
    value: Expr,
    context: &FunctionContextInput,
    func_name: &str,
    param_idx: usize,
) -> PlanResult<Expr> {
    let dt = value.get_type(context.schema)?;
    let raw = unwrap_dictionary_and_ree(&dt);
    let session_tz = &context.plan_config.session_timezone;
    match raw {
        DataType::Timestamp(_, Some(_)) => Ok(value),
        DataType::Timestamp(_, None) => {
            let unpacked = if &dt == raw {
                value
            } else {
                cast(value, raw.clone())
            };
            Ok(cast_timestamp_ntz_to_ltz(unpacked, session_tz, false))
        }
        DataType::Date32 | DataType::Date64 => session_timestamp(value, context),
        ty if ty.is_string() => session_timestamp(value, context),
        DataType::Null => Ok(cast(
            value,
            DataType::Timestamp(TimeUnit::Microsecond, Some(Arc::from("UTC"))),
        )),
        _ => Err(PlanError::AnalysisError(format!(
            "[DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE] Cannot resolve `{func_name}` due to data type mismatch: parameter {param_idx} requires the \"TIMESTAMP\" type, however got \"{dt}\"."
        ))),
    }
}

fn is_valid_timestamp_unit_keyword(raw: &str, allow_dayofyear: bool) -> bool {
    let trimmed = raw.trim();
    let upper = trimmed.to_ascii_uppercase();
    let normalized = upper.strip_prefix("SQL_TSI_").unwrap_or(upper.as_str());
    match normalized {
        "MICROSECOND" | "FRAC_SECOND" | "MILLISECOND" | "SECOND" | "MINUTE" | "HOUR" | "DAY"
        | "WEEK" | "MONTH" | "QUARTER" | "YEAR" => true,
        "DAYOFYEAR" => allow_dayofyear,
        _ => false,
    }
}

fn resolve_datetime_unit_expr(
    unit: Expr,
    context: &FunctionContextInput,
    func_name: &str,
    allow_dayofyear: bool,
) -> PlanResult<Expr> {
    let upper_fn = func_name.to_ascii_uppercase();
    if let Expr::Column(col) = &unit
        && col.relation.is_none()
    {
        if is_valid_timestamp_unit_keyword(col.name(), allow_dayofyear) {
            return Ok(lit(col.name().to_string()));
        }
        if unit.get_type(context.schema).is_err() {
            return Err(PlanError::AnalysisError(format!(
                "[INVALID_PARAMETER_VALUE.DATETIME_UNIT] The value of parameter(s) `unit` in `{upper_fn}` is invalid: got \"{}\".",
                col.name()
            )));
        }
    }

    let dt = unit.get_type(context.schema)?;
    let raw = unwrap_dictionary_and_ree(&dt);
    if !raw.is_null() && !raw.is_string() {
        return Err(PlanError::AnalysisError(format!(
            "[DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE] Cannot resolve `{func_name}` due to data type mismatch: parameter 1 requires the \"STRING\" type, however got \"{dt}\"."
        )));
    }

    if let Expr::Literal(sv, _) = &unit
        && let Some(s) = sv.try_as_str().flatten()
        && !is_valid_timestamp_unit_keyword(s, allow_dayofyear)
    {
        return Err(PlanError::AnalysisError(format!(
            "[INVALID_PARAMETER_VALUE.DATETIME_UNIT] The value of parameter(s) `unit` in `{upper_fn}` is invalid: got \"{s}\"."
        )));
    }

    Ok(unit)
}

fn add_months(input: ScalarFunctionInput) -> PlanResult<Expr> {
    let (date, months) = input.arguments.two()?;
    let context = &input.function_context;
    let date = coerce_date_parameter(date, context, "add_months", 1)?;
    let months = coerce_ansi_store_assign_int32(months, context, "add_months", 2)?;
    Ok(
        ScalarUDF::from(DateArithmetic::add_months(context.plan_config.ansi_mode))
            .call(vec![date, months]),
    )
}

fn date_add_days_fn(input: ScalarFunctionInput, func_name: &str) -> PlanResult<Expr> {
    let (date, days) = input.arguments.two()?;
    let context = &input.function_context;
    let date = coerce_date_parameter(date, context, func_name, 1)?;
    let days = coerce_expects_int32(days, context, func_name, 2)?;
    Ok(
        ScalarUDF::from(DateArithmetic::date_add_days(context.plan_config.ansi_mode))
            .call(vec![date, days]),
    )
}

fn date_sub_days_fn(input: ScalarFunctionInput) -> PlanResult<Expr> {
    let (date, days) = input.arguments.two()?;
    let context = &input.function_context;
    let date = coerce_date_parameter(date, context, "date_sub", 1)?;
    let days = coerce_expects_int32(days, context, "date_sub", 2)?;
    Ok(
        ScalarUDF::from(DateArithmetic::date_add_days(context.plan_config.ansi_mode)).call(vec![
            date,
            days,
            lit(true),
        ]),
    )
}

fn add_years_fn(input: ScalarFunctionInput) -> PlanResult<Expr> {
    let (date, years) = input.arguments.two()?;
    let context = &input.function_context;
    let date = coerce_date_parameter(date, context, "add_years", 1)?;
    let years = coerce_expects_int32(years, context, "add_years", 2)?;
    Ok(
        ScalarUDF::from(DateArithmetic::add_years(context.plan_config.ansi_mode))
            .call(vec![date, years]),
    )
}

fn timestampadd_with_name(input: ScalarFunctionInput, function_name: &str) -> PlanResult<Expr> {
    let (unit, quantity, timestamp) = input.arguments.three()?;
    let context = &input.function_context;
    let unit_expr = resolve_datetime_unit_expr(unit, context, function_name, true)?;
    let qty_expr = coerce_ansi_store_assign_int64(quantity, context, function_name, 2)?;

    let dt = timestamp.get_type(context.schema)?;
    let raw = unwrap_dictionary_and_ree(&dt);
    let ts_expr = match raw {
        // Preserve `TIMESTAMP_NTZ` (`None`) on `NTZ` inputs and `TIMESTAMP_LTZ` (`Some(_)`) on `LTZ` inputs.
        DataType::Timestamp(_, None) | DataType::Timestamp(_, Some(_)) => timestamp,
        // `DATE` and `STRING` always coerce to `TIMESTAMP_LTZ` even when `spark.sql.timestampType = TIMESTAMP_NTZ`.
        DataType::Date32 | DataType::Date64 => session_timestamp(timestamp, context)?,
        ty if ty.is_string() => session_timestamp(timestamp, context)?,
        DataType::Null => {
            let tz = match context.plan_config.default_timestamp_type {
                DefaultTimestampType::TimestampLtz => Some(Arc::from("UTC")),
                DefaultTimestampType::TimestampNtz => None,
            };
            cast(timestamp, DataType::Timestamp(TimeUnit::Microsecond, tz))
        }
        _ => {
            return Err(PlanError::AnalysisError(format!(
                "[DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE] Cannot resolve `{function_name}` due to data type mismatch: parameter 3 requires the (\"TIMESTAMP\" or \"TIMESTAMP_NTZ\") type, however got \"{dt}\"."
            )));
        }
    };

    Ok(ScalarUDF::from(
        TimestampAddInterval::new()
            .with_ansi_mode(context.plan_config.ansi_mode)
            .with_timezone(Some(Arc::clone(&context.plan_config.session_timezone))),
    )
    .call(vec![
        ts_expr,
        unit_expr,
        qty_expr,
        lit(context.plan_config.session_timezone.as_ref()),
        lit(false),
    ]))
}

fn timestampadd(input: ScalarFunctionInput) -> PlanResult<Expr> {
    timestampadd_with_name(input, "timestampadd")
}

fn dateadd(input: ScalarFunctionInput, function_name: &str) -> PlanResult<Expr> {
    match input.arguments.len() {
        2 => date_add_days_fn(input, function_name),
        3 => timestampadd_with_name(input, function_name),
        n => Err(PlanError::AnalysisError(format!(
            "[WRONG_NUM_ARGS.WITHOUT_SUGGESTION] The `{function_name}` requires [2, 3] parameters but the actual number is {n}."
        ))),
    }
}

fn timestampdiff_with_name(input: ScalarFunctionInput, function_name: &str) -> PlanResult<Expr> {
    let (unit, start, end) = input.arguments.three()?;
    let context = &input.function_context;
    let unit_expr = resolve_datetime_unit_expr(unit, context, function_name, false)?;
    let start_ts = coerce_ltz_timestamp_preserve_unit(start, context, function_name, 2)?;
    let end_ts = coerce_ltz_timestamp_preserve_unit(end, context, function_name, 3)?;
    Ok(ScalarUDF::from(TimestampDiff::new(Arc::clone(
        &context.plan_config.session_timezone,
    )))
    .call(vec![unit_expr, start_ts, end_ts]))
}

fn datediff(input: ScalarFunctionInput, function_name: &str) -> PlanResult<Expr> {
    match input.arguments.len() {
        2 => {
            let (end_date, start_date) = input.arguments.two()?;
            let context = &input.function_context;
            let end_date = coerce_date_parameter(end_date, context, function_name, 1)?;
            let start_date = coerce_date_parameter(start_date, context, function_name, 2)?;
            Ok(
                ScalarUDF::from(DateArithmetic::date_diff(context.plan_config.ansi_mode))
                    .call(vec![end_date, start_date]),
            )
        }
        3 => timestampdiff_with_name(input, function_name),
        n => Err(PlanError::AnalysisError(format!(
            "[WRONG_NUM_ARGS.WITHOUT_SUGGESTION] The `{function_name}` requires [2, 3] parameters but the actual number is {n}."
        ))),
    }
}

fn next_day(input: ScalarFunctionInput) -> PlanResult<Expr> {
    let ansi_mode = input.function_context.plan_config.ansi_mode;
    let udf = ScalarUDF::from(NextDay::new(ansi_mode));
    date_udf(input, udf)
}

fn time_diff(input: ScalarFunctionInput) -> PlanResult<Expr> {
    let (unit, start, end) = input.arguments.three()?;
    let context = &input.function_context;
    let unit_dt = unit.get_type(context.schema)?;
    let unit_raw = unwrap_dictionary_and_ree(&unit_dt);
    if !unit_raw.is_null() && !unit_raw.is_string() {
        return Err(PlanError::AnalysisError(format!(
            "[DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE] `time_diff` unit must be STRING, got {unit_dt}"
        )));
    }
    let start = coerce_time_argument(start, "time_diff", context)?;
    let end = coerce_time_argument(end, "time_diff", context)?;
    Ok(ScalarUDF::from(TimeDiff::new()).call(vec![unit, start, end]))
}

fn months_between(input: ScalarFunctionInput) -> PlanResult<Expr> {
    let ScalarFunctionInput {
        arguments,
        function_context,
    } = input;
    let (date1, date2, round_off_opt) = match <[Expr; 3]>::try_from(arguments) {
        Ok([d1, d2, r]) => (d1, d2, Some(r)),
        Err(args) => {
            let [d1, d2] = <[Expr; 2]>::try_from(args).map_err(|bad| {
                PlanError::AnalysisError(format!(
                    "[WRONG_NUM_ARGS.WITHOUT_SUGGESTION] The `months_between` requires [2, 3] parameters but the actual number is {}.",
                    bad.len()
                ))
            })?;
            (d1, d2, None)
        }
    };
    let ts1 = coerce_ltz_timestamp_preserve_unit(date1, &function_context, "months_between", 1)?;
    let ts2 = coerce_ltz_timestamp_preserve_unit(date2, &function_context, "months_between", 2)?;
    let udf = ScalarUDF::from(MonthsBetween::new(Arc::clone(
        &function_context.plan_config.session_timezone,
    )));
    if let Some(round_off) = round_off_opt {
        let r_dt = round_off.get_type(function_context.schema)?;
        let r_raw = unwrap_dictionary_and_ree(&r_dt);
        if !r_raw.is_null() && !r_raw.is_string() && !matches!(r_raw, DataType::Boolean) {
            return Err(PlanError::AnalysisError(format!(
                "[DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE] Cannot resolve `months_between` due to data type mismatch: parameter 3 requires the \"BOOLEAN\" type, however got \"{r_dt}\"."
            )));
        }
        Ok(udf.call(vec![ts1, ts2, round_off]))
    } else {
        Ok(udf.call(vec![ts1, ts2]))
    }
}

fn invalid_window_duration_err() -> PlanError {
    PlanError::AnalysisError(
        "[DATATYPE_MISMATCH.INVALID_WINDOW_DURATION] The duration and time inputs to window must be an integer, long or string literal.".to_string(),
    )
}

fn window_month_interval_err(detail: &str) -> PlanError {
    PlanError::AnalysisError(format!(
        "Intervals greater than a month is not supported ({detail})."
    ))
}

fn window_interval_overflow_err() -> PlanError {
    PlanError::AnalysisError("[DATETIME_OVERFLOW] window interval overflow".to_string())
}

fn window_interval_micros(expr: &Expr, context: &FunctionContextInput) -> PlanResult<i64> {
    let scalar = match expr {
        Expr::Literal(value, _) => value.clone(),
        other
            if !other.is_volatile()
                && other.column_refs().is_empty()
                && !expr_contains_python_udf(other)? =>
        {
            context
                .evaluate_constant(other.clone())
                .map_err(|_| invalid_window_duration_err())?
        }
        _ => return Err(invalid_window_duration_err()),
    };
    if let Some(s) = scalar.try_as_str().flatten() {
        return match parse_interval(s)
            .map_err(|e| PlanError::invalid(format!("invalid window interval {s:?}: {e}")))?
        {
            IntervalValue::Microsecond { microseconds, .. } => Ok(microseconds),
            IntervalValue::YearMonth { .. } => Err(window_month_interval_err(s)),
            IntervalValue::MonthDayNanosecond {
                months,
                days,
                nanoseconds,
            } => {
                if months != 0 {
                    return Err(window_month_interval_err(s));
                }
                i128::from(days)
                    .checked_mul(i128::from(MICROS_PER_DAY))
                    .and_then(|d| d.checked_add(i128::from(nanoseconds.div_euclid(1_000))))
                    .and_then(|total| i64::try_from(total).ok())
                    .ok_or_else(window_interval_overflow_err)
            }
        };
    }
    match &scalar {
        ScalarValue::Int8(Some(v)) => Ok(i64::from(*v)),
        ScalarValue::Int16(Some(v)) => Ok(i64::from(*v)),
        ScalarValue::Int32(Some(v)) => Ok(i64::from(*v)),
        ScalarValue::Int64(Some(v)) => Ok(*v),
        ScalarValue::UInt8(Some(v)) => Ok(i64::from(*v)),
        ScalarValue::UInt16(Some(v)) => Ok(i64::from(*v)),
        ScalarValue::UInt32(Some(v)) => Ok(i64::from(*v)),
        ScalarValue::UInt64(Some(v)) => {
            i64::try_from(*v).map_err(|_| window_interval_overflow_err())
        }
        ScalarValue::DurationMicrosecond(Some(v)) => Ok(*v),
        ScalarValue::DurationMillisecond(Some(v)) => v
            .checked_mul(1_000)
            .ok_or_else(window_interval_overflow_err),
        ScalarValue::DurationSecond(Some(v)) => v
            .checked_mul(1_000_000)
            .ok_or_else(window_interval_overflow_err),
        ScalarValue::DurationNanosecond(Some(v)) => Ok(v.div_euclid(1_000)),
        ScalarValue::IntervalYearMonth(Some(v)) => {
            Err(window_month_interval_err(&format!("{v} months")))
        }
        ScalarValue::IntervalDayTime(Some(v)) => i128::from(v.days)
            .checked_mul(i128::from(MICROS_PER_DAY))
            .and_then(|d| {
                i128::from(v.milliseconds)
                    .checked_mul(1_000)
                    .and_then(|ms| d.checked_add(ms))
            })
            .and_then(|total| i64::try_from(total).ok())
            .ok_or_else(window_interval_overflow_err),
        ScalarValue::IntervalMonthDayNano(Some(v)) => {
            if v.months != 0 {
                return Err(window_month_interval_err(&format!("{} months", v.months)));
            }
            i128::from(v.days)
                .checked_mul(i128::from(MICROS_PER_DAY))
                .and_then(|d| d.checked_add(i128::from(v.nanoseconds.div_euclid(1_000))))
                .and_then(|total| i64::try_from(total).ok())
                .ok_or_else(window_interval_overflow_err)
        }
        _ => Err(invalid_window_duration_err()),
    }
}

#[derive(Debug, Clone, Copy)]
struct WindowSpec {
    window_duration: i64,
    slide_duration: i64,
    start_time: i64,
}

const MAX_OVERLAPPING_WINDOWS: i64 = 1_000_000;

fn parse_raw_window_spec(args: &[Expr], context: &FunctionContextInput) -> PlanResult<WindowSpec> {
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
    Ok(WindowSpec {
        window_duration,
        slide_duration,
        start_time,
    })
}

fn validate_window_spec(spec: WindowSpec) -> PlanResult<WindowSpec> {
    let WindowSpec {
        window_duration,
        slide_duration,
        start_time,
    } = spec;
    if window_duration <= 0 {
        return Err(PlanError::AnalysisError(format!(
            "[DATATYPE_MISMATCH.VALUE_OUT_OF_RANGE] Cannot resolve `window` due to data type mismatch: The `window_duration` must be between (0, 9223372036854775807], however got {window_duration}L."
        )));
    }
    if slide_duration <= 0 {
        return Err(PlanError::AnalysisError(format!(
            "[DATATYPE_MISMATCH.VALUE_OUT_OF_RANGE] Cannot resolve `window` due to data type mismatch: The `slide_duration` must be between (0, 9223372036854775807], however got {slide_duration}L."
        )));
    }
    if slide_duration > window_duration {
        return Err(PlanError::AnalysisError(format!(
            "[DATATYPE_MISMATCH.PARAMETER_CONSTRAINT_VIOLATION] Cannot resolve `window` due to data type mismatch: The `slide_duration` ({slide_duration}L) must be <= the `window_duration` ({window_duration}L)."
        )));
    }
    let start_abs = i128::from(start_time).abs();
    if start_abs >= i128::from(slide_duration) {
        return Err(PlanError::AnalysisError(format!(
            "[DATATYPE_MISMATCH.PARAMETER_CONSTRAINT_VIOLATION] Cannot resolve `window` due to data type mismatch: The `abs(start_time)`({start_abs}L) must be < the `slide_duration`({slide_duration}L)."
        )));
    }
    let overlapping =
        (i128::from(window_duration) + i128::from(slide_duration) - 1) / i128::from(slide_duration);
    if overlapping > i128::from(MAX_OVERLAPPING_WINDOWS) || usize::try_from(overlapping).is_err() {
        return Err(PlanError::AnalysisError(format!(
            "window: ceil(windowDuration / slideDuration) = {overlapping} exceeds the limit of {MAX_OVERLAPPING_WINDOWS}"
        )));
    }
    Ok(spec)
}

fn extract_window_struct_end_minus_one_micro(arg: Expr, dt: &DataType) -> Option<Expr> {
    let raw = unwrap_dictionary_and_ree(dt);
    let DataType::Struct(fields) = raw else {
        return None;
    };
    if fields.len() != 2 {
        return None;
    }
    let (Some(start_field), Some(end_field)) = (fields.first(), fields.get(1)) else {
        return None;
    };
    if start_field.name() != "start" || end_field.name() != "end" {
        return None;
    }
    let (DataType::Timestamp(_, start_tz), DataType::Timestamp(end_unit, end_tz)) =
        (start_field.data_type(), end_field.data_type())
    else {
        return None;
    };
    if start_tz.is_some() != end_tz.is_some() {
        return None;
    }

    let unpacked = if dt == raw {
        arg
    } else {
        cast(arg, raw.clone())
    };
    let end_expr = unpacked.field("end");
    let end_is_ltz = end_tz.is_some();
    let end_micros = match end_unit {
        TimeUnit::Microsecond => end_expr,
        TimeUnit::Second | TimeUnit::Millisecond => cast(
            end_expr,
            DataType::Timestamp(TimeUnit::Microsecond, end_is_ltz.then(|| Arc::from("UTC"))),
        ),
        TimeUnit::Nanosecond => ScalarUDF::from(TimestampUnitDownscale::new(
            TimeUnit::Microsecond,
            end_is_ltz,
        ))
        .call(vec![end_expr]),
    };

    Some(Expr::BinaryExpr(BinaryExpr {
        left: Box::new(end_micros),
        op: Operator::Minus,
        right: Box::new(Expr::Literal(
            ScalarValue::DurationMicrosecond(Some(1)),
            None,
        )),
    }))
}

fn window_time_argument(time: Expr, context: &FunctionContextInput) -> PlanResult<Expr> {
    let dt = time.get_type(context.schema)?;
    if let Some(wt_expr) = extract_window_struct_end_minus_one_micro(time.clone(), &dt) {
        return window_time_argument(wt_expr, context);
    }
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
        DataType::Null => Ok(cast(
            time,
            DataType::Timestamp(
                TimeUnit::Microsecond,
                match context.plan_config.default_timestamp_type {
                    DefaultTimestampType::TimestampLtz => Some(Arc::from("UTC")),
                    DefaultTimestampType::TimestampNtz => None,
                },
            ),
        )),
        _ => Err(PlanError::AnalysisError(format!(
            "[DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE] Cannot resolve `window` due to data type mismatch: The first parameter requires the (\"TIMESTAMP\" or \"TIMESTAMP_NTZ\" or \"STRUCT<start: TIMESTAMP, end: TIMESTAMP>\" or \"STRUCT<start: TIMESTAMP_NTZ, end: TIMESTAMP_NTZ>\") type, however got \"{dt}\"."
        ))),
    }
}

fn window(input: ScalarFunctionInput) -> PlanResult<Expr> {
    let args = input.arguments;
    if !(2..=4).contains(&args.len()) {
        return Err(PlanError::AnalysisError(format!(
            "[WRONG_NUM_ARGS.WITHOUT_SUGGESTION] The `window` requires [2, 3, 4] parameters but the actual number is {}.",
            args.len()
        )));
    }
    let raw_spec = parse_raw_window_spec(&args, &input.function_context)?;
    let time = args
        .into_iter()
        .next()
        .ok_or_else(|| PlanError::internal("window missing time column"))?;
    let time_ts = window_time_argument(time, &input.function_context)?;
    let spec = validate_window_spec(raw_spec)?;
    let buckets = ScalarUDF::from(WindowBuckets::new(
        spec.window_duration,
        spec.slide_duration,
        spec.start_time,
    ))
    .call(vec![time_ts]);
    Ok(ScalarUDF::from(Explode::new(ExplodeKind::Explode)).call(vec![buckets]))
}

fn window_time(input: ScalarFunctionInput) -> PlanResult<Expr> {
    if input.arguments.len() != 1 {
        return Err(PlanError::AnalysisError(format!(
            "[WRONG_NUM_ARGS.WITHOUT_SUGGESTION] The `window_time` requires 1 parameters but the actual number is {}.",
            input.arguments.len()
        )));
    }
    let schema = input.function_context.schema;
    let arg = input.arguments.one()?;
    let dt = arg.get_type(schema)?;
    if let Some(expr) = extract_window_struct_end_minus_one_micro(arg, &dt) {
        return Ok(expr);
    }
    if matches!(unwrap_dictionary_and_ree(&dt), DataType::Struct(_)) {
        Err(PlanError::AnalysisError(format!(
            "[DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE] Cannot resolve `window_time` due to data type mismatch: The first parameter requires the \"STRUCT<start: TIMESTAMP, end: TIMESTAMP>\" type, however got \"{dt}\"."
        )))
    } else {
        Err(PlanError::AnalysisError(format!(
            "[DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE] Cannot resolve `window_time` due to data type mismatch: The first parameter requires the \"STRUCT\" type, however got \"{dt}\"."
        )))
    }
}

pub(super) fn list_functions() -> Vec<(&'static str, ScalarFunction)> {
    vec![
        (
            "add_days",
            F::custom(|input| date_add_days_fn(input, "add_days")),
        ),
        ("add_months", F::custom(add_months)),
        ("add_years", F::custom(add_years_fn)),
        ("date_add", F::custom(|input| dateadd(input, "date_add"))),
        ("date_diff", F::custom(|input| datediff(input, "date_diff"))),
        ("date_sub", F::custom(date_sub_days_fn)),
        ("dateadd", F::custom(|input| dateadd(input, "dateadd"))),
        ("datediff", F::custom(|input| datediff(input, "datediff"))),
        (
            "last_day",
            F::custom(|input| date_udf(input, ScalarUDF::from(LastDay::new()))),
        ),
        ("months_between", F::custom(months_between)),
        ("next_day", F::custom(next_day)),
        ("session_window", F::unknown("session_window")),
        ("time_bucket", F::unknown("time_bucket")),
        ("time_diff", F::custom(time_diff)),
        (
            "timestamp_add",
            F::custom(|input| timestampadd_with_name(input, "timestamp_add")),
        ),
        (
            "timestamp_diff",
            F::custom(|input| timestampdiff_with_name(input, "timestamp_diff")),
        ),
        ("timestampadd", F::custom(timestampadd)),
        (
            "timestampdiff",
            F::custom(|input| timestampdiff_with_name(input, "timestampdiff")),
        ),
        ("window", F::custom(window)),
        ("window_time", F::custom(window_time)),
    ]
}
