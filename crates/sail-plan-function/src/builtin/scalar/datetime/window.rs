// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use datafusion::arrow::datatypes::{DataType, TimeUnit};
use datafusion_common::ScalarValue;
use datafusion_expr::ScalarUDF;
use sail_common::utils::datetime::MICROS_PER_DAY;
use sail_common_datafusion::utils::items::ItemTaker;
use sail_function::scalar::datetime::window_buckets::WindowBuckets;
use sail_function::scalar::explode::{Explode, ExplodeKind};
use sail_sql_analyzer::literal::interval::IntervalValue;
use sail_sql_analyzer::parser::parse_interval;

use crate::builtin::common::ScalarFunctionInput;
use crate::error::{PlanFunctionError, PlanFunctionResult};
use crate::kernel::{BoundExpr, call_udf, cast, lit};

const MAX_OVERLAPPING_WINDOWS: i64 = 1_000_000;

pub(crate) fn window(input: ScalarFunctionInput) -> PlanFunctionResult<BoundExpr> {
    let args = input.arguments;
    let spec = parse_window_spec(&args)?;
    let session_tz = input.function_context.plan_config.session_timezone.clone();
    let time = args
        .into_iter()
        .next()
        .ok_or_else(|| PlanFunctionError::internal("window missing time column"))?;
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

pub(super) fn window_time(input: ScalarFunctionInput) -> PlanFunctionResult<BoundExpr> {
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
            return Err(PlanFunctionError::invalid(format!(
                "window_time requires a window column (struct with start and end timestamps), got {other:?}"
            )));
        }
    };
    Ok(cast(
        cast(arg.field("end"), DataType::Int64) - lit(1_i64),
        end_type,
    ))
}

#[derive(Debug, Clone, Copy)]
struct WindowSpec {
    window_duration: i64,
    slide_duration: i64,
    start_time: i64,
}

fn parse_window_spec(args: &[BoundExpr]) -> PlanFunctionResult<WindowSpec> {
    if !(2..=4).contains(&args.len()) {
        return Err(PlanFunctionError::invalid(format!(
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
        return Err(PlanFunctionError::invalid(
            "window: the window duration must be greater than 0",
        ));
    }
    if slide_duration <= 0 {
        return Err(PlanFunctionError::invalid(
            "window: the slide duration must be greater than 0",
        ));
    }
    if slide_duration > window_duration {
        return Err(PlanFunctionError::invalid(
            "window: the slide duration must be less than or equal to the window duration",
        ));
    }
    if start_time >= slide_duration || start_time <= -slide_duration {
        return Err(PlanFunctionError::invalid(format!(
            "The `abs(start_time)`({start_time}L) must be < the `slide_duration`({slide_duration}L)."
        )));
    }
    let overlapping = (window_duration + slide_duration - 1) / slide_duration;
    if overlapping > MAX_OVERLAPPING_WINDOWS {
        return Err(PlanFunctionError::invalid(format!(
            "window: ceil(windowDuration / slideDuration) = {overlapping} exceeds the limit of {MAX_OVERLAPPING_WINDOWS}"
        )));
    }
    Ok(WindowSpec {
        window_duration,
        slide_duration,
        start_time,
    })
}

fn window_interval_micros(expr: &BoundExpr) -> PlanFunctionResult<i64> {
    let Some(value) = expr.as_literal() else {
        return Err(PlanFunctionError::invalid(
            "window durations and start time must be literal strings, intervals, or integers",
        ));
    };
    if let Some(s) = value.try_as_str().flatten() {
        return match parse_interval(s).map_err(|e| {
            PlanFunctionError::invalid(format!("invalid window interval {s:?}: {e}"))
        })? {
            IntervalValue::Microsecond { microseconds, .. } => Ok(microseconds),
            _ => Err(PlanFunctionError::invalid(format!(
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
        _ => Err(PlanFunctionError::invalid(
            "window durations and start time must be literal strings, day-time intervals, or integers",
        )),
    }
}

fn window_field_type(time_type: &DataType, session_tz: &Arc<str>) -> PlanFunctionResult<DataType> {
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
            return Err(PlanFunctionError::invalid(format!(
                "window requires a timestamp time column, got {other:?}"
            )));
        }
    })
}
