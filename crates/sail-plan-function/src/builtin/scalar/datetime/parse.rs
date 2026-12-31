// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use datafusion::arrow::datatypes::{DataType, TimeUnit};
use datafusion_common::ScalarValue;
use datafusion_expr::ScalarUDF;
use sail_common_datafusion::utils::items::ItemTaker;
use sail_function::scalar::datetime::date::Date;
use sail_function::scalar::datetime::make_timestamp_ntz::MakeTimestampNtz;
use sail_function::scalar::datetime::time::Time;
use sail_function::scalar::datetime::timestamp::Timestamp;
use sail_function::scalar::datetime::unix_timestamp::UnixTimestamp;

use crate::builtin::common::ScalarFunctionInput;
use crate::builtin::scalar::datetime::format::convert_tz;
use crate::builtin::scalar::datetime::timestamp_micros;
use crate::builtin::scalar::datetime::utils::{
    cast_timestamp_ltz_to_ntz, cast_timestamp_ntz_to_ltz,
};
use crate::context::DefaultTimestampType;
use crate::error::{PlanFunctionError, PlanFunctionResult};
use crate::kernel::{BoundExpr, builtin, call_udf, cast, lit, private_cast, try_cast, when};

pub(super) fn make_date(input: ScalarFunctionInput) -> PlanFunctionResult<BoundExpr> {
    let (year, month, day) = input.arguments.three()?;
    if year.is_null_literal() || month.is_null_literal() || day.is_null_literal() {
        Ok(lit(ScalarValue::Null))
    } else {
        Ok(builtin::make_date(year, month, day))
    }
}

pub(super) fn make_timestamp(
    input: ScalarFunctionInput,
    is_try: bool,
) -> PlanFunctionResult<BoundExpr> {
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

pub(super) fn make_timestamp_ltz(
    args: Vec<BoundExpr>,
    session_tz: &Arc<str>,
    is_try: bool,
) -> PlanFunctionResult<BoundExpr> {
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
        return Err(PlanFunctionError::invalid(format!(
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

pub(super) fn make_timestamp_ntz(
    args: Vec<BoundExpr>,
    is_try: bool,
) -> PlanFunctionResult<BoundExpr> {
    if args.len() == 2 || args.len() == 6 {
        Ok(call_udf(
            ScalarUDF::from(MakeTimestampNtz::new(is_try)),
            args,
        ))
    } else {
        Err(PlanFunctionError::invalid(format!(
            "{}make_timestamp_ntz requires 2 or 6 arguments, got {:?}",
            if is_try { "try_" } else { "" },
            args
        )))
    }
}

pub(super) fn to_date(input: ScalarFunctionInput) -> PlanFunctionResult<BoundExpr> {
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
            let session_tz = &input.function_context.plan_config.session_timezone;
            let tz_label = input.function_context.plan_config.session_timezone_label();
            if tz_label.as_ref() == "UTC"
                && !sail_common::utils::datetime::is_fixed_zero_offset_timezone(session_tz)
                && let Ok(sail_common_datafusion::utils::datetime::SparkZone::Fixed(offset)) =
                    sail_common_datafusion::utils::datetime::SparkZone::parse(session_tz)
            {
                return Ok(call_udf(
                    ScalarUDF::from(Date::new(false)),
                    vec![expr, lit(offset.local_minus_utc())],
                ));
            }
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
        Err(PlanFunctionError::invalid(
            "to_date requires 1 or 2 arguments",
        ))
    }
}

pub(crate) fn to_timestamp(
    input: ScalarFunctionInput,
    timestamp_ntz: bool,
) -> PlanFunctionResult<BoundExpr> {
    timestamp_with_try(input, timestamp_ntz, false)
}

pub(super) fn try_to_timestamp(
    input: ScalarFunctionInput,
    timestamp_ntz: bool,
) -> PlanFunctionResult<BoundExpr> {
    timestamp_with_try(input, timestamp_ntz, true)
}

pub(super) fn to_time(input: ScalarFunctionInput) -> PlanFunctionResult<BoundExpr> {
    time_with_try(input, false)
}

pub(super) fn try_to_time(input: ScalarFunctionInput) -> PlanFunctionResult<BoundExpr> {
    time_with_try(input, true)
}

pub(super) fn time_to_micros(expr: BoundExpr) -> BoundExpr {
    cast(
        cast(expr, DataType::Time64(TimeUnit::Microsecond)),
        DataType::Int64,
    )
}

pub(super) fn time_to_seconds(expr: BoundExpr) -> BoundExpr {
    cast(
        cast(time_to_micros(expr), DataType::Float64) / lit(1_000_000.0_f64),
        DataType::Decimal128(14, 6),
    )
}

pub(super) fn time_from_micros(micros: BoundExpr) -> BoundExpr {
    cast(micros, DataType::Time64(TimeUnit::Microsecond))
}

pub(super) fn time_from_seconds(expr: BoundExpr) -> BoundExpr {
    time_from_micros(cast(
        builtin::round(vec![cast(expr, DataType::Float64) * lit(1_000_000.0_f64)]),
        DataType::Int64,
    ))
}

pub(super) fn unix_timestamp(input: ScalarFunctionInput) -> PlanFunctionResult<BoundExpr> {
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
        Err(PlanFunctionError::invalid(
            "unix_timestamp requires 0, 1, or 2 arguments",
        ))
    }
}

pub(super) fn to_unix_timestamp(input: ScalarFunctionInput) -> PlanFunctionResult<BoundExpr> {
    if !(1..=2).contains(&input.arguments.len()) {
        Err(PlanFunctionError::invalid(
            "to_unix_timestamp requires 1 or 2 arguments",
        ))
    } else {
        unix_timestamp(input)
    }
}

pub(super) fn unix_time_unit(
    input: ScalarFunctionInput,
    time_unit: TimeUnit,
) -> PlanFunctionResult<BoundExpr> {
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

fn coerce_datetime_format(function_name: &str, format: BoundExpr) -> PlanFunctionResult<BoundExpr> {
    let data_type = format.data_type()?;
    if data_type.is_nested() {
        Err(PlanFunctionError::invalid(format!(
            "{function_name} format argument must be a string, got {data_type}"
        )))
    } else if data_type.is_string() {
        Ok(format)
    } else {
        Ok(cast(format, DataType::Utf8))
    }
}

fn declare_nullable_result(expr: BoundExpr, nullable: bool) -> PlanFunctionResult<BoundExpr> {
    if nullable && !expr.nullable()? {
        let null = lit(ScalarValue::try_from(&expr.data_type()?)?);
        when(lit(true), expr).otherwise(null)
    } else {
        Ok(expr)
    }
}

fn validate_unix_timestamp_format(format: &BoundExpr) -> PlanFunctionResult<()> {
    match format.data_type()? {
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View | DataType::Null => Ok(()),
        data_type => Err(PlanFunctionError::invalid(format!(
            "unix_timestamp format argument must be a string, got {data_type}"
        ))),
    }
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

fn time_with_try(input: ScalarFunctionInput, is_try: bool) -> PlanFunctionResult<BoundExpr> {
    let udf = ScalarUDF::from(Time::new(is_try));
    if input.arguments.len() == 1 {
        Ok(call_udf(udf, input.arguments))
    } else if input.arguments.len() == 2 {
        let (expr, format) = input.arguments.two()?;
        Ok(call_udf(udf, vec![expr, format]))
    } else {
        let name = if is_try { "try_to_time" } else { "to_time" };
        Err(PlanFunctionError::invalid(format!(
            "{name} requires 1 or 2 arguments"
        )))
    }
}

fn timestamp_with_try(
    input: ScalarFunctionInput,
    timestamp_ntz: bool,
    is_try: bool,
) -> PlanFunctionResult<BoundExpr> {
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
        Err(PlanFunctionError::invalid(format!(
            "{name} requires 1 or 2 arguments"
        )))
    }
}
