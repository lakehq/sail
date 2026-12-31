// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use datafusion::arrow::compute::can_cast_types;
use datafusion::arrow::datatypes::{DataType, TimeUnit};
use datafusion_common::ScalarValue;
use datafusion_expr::{HigherOrderUDF, ScalarUDF};
use sail_common::utils::datetime::MICROS_PER_DAY;
use sail_common_datafusion::literal::LiteralValue;
use sail_common_datafusion::utils::items::ItemTaker;
use sail_common_datafusion::variant::is_variant_storage_field;
use sail_function::scalar::datetime::convert_tz::{ConvertTz, ConvertTzLazy};
use sail_function::scalar::datetime::date_format::DateFormat;
use sail_function::scalar::datetime::timestamp::Timestamp;

use crate::builtin::common::{FunctionContextInput, ScalarFunctionInput};
use crate::builtin::scalar::datetime::utils::cast_timestamp_ltz_to_ntz;
use crate::builtin::scalar::datetime::{calendar_date_argument, session_timestamp};
use crate::builtin::scalar::lambda::lambda_with_fresh_parameter;
use crate::error::{PlanFunctionError, PlanFunctionResult};
use crate::kernel::{
    BoundExpr, builtin, call_higher_order, call_udf, cast, lit, private_cast, when,
};

pub(crate) fn date_format(
    value: BoundExpr,
    format: BoundExpr,
    context: &FunctionContextInput,
) -> PlanFunctionResult<BoundExpr> {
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

pub(super) fn date_to_char(
    input: ScalarFunctionInput,
    format: &str,
) -> PlanFunctionResult<BoundExpr> {
    let value = calendar_date_argument(input.arguments.one()?, &input.function_context)?;
    let value = match value.data_type()? {
        DataType::Timestamp(_, Some(_)) => cast(value, DataType::Date32),
        _ => value,
    };
    Ok(builtin::to_char(value, lit(format)))
}

pub(super) fn from_unixtime(input: ScalarFunctionInput) -> PlanFunctionResult<BoundExpr> {
    let (expr, format) = if input.arguments.len() == 1 {
        let expr = input.arguments.one()?;
        Ok((expr, lit("yyyy-MM-dd HH:mm:ss")))
    } else if input.arguments.len() == 2 {
        input.arguments.two()
    } else {
        return Err(PlanFunctionError::invalid(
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

pub(super) fn current_timezone(input: ScalarFunctionInput) -> PlanFunctionResult<BoundExpr> {
    let session_tz = session_timezone(&input);
    input.arguments.zero()?;
    Ok(session_tz)
}

pub(super) fn current_date_in_session_timezone(
    input: ScalarFunctionInput,
) -> PlanFunctionResult<BoundExpr> {
    if !input.arguments.is_empty() {
        return Err(PlanFunctionError::invalid(format!(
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

pub(super) fn current_timestamp_microseconds(
    input: ScalarFunctionInput,
) -> PlanFunctionResult<BoundExpr> {
    match input.arguments.as_slice() {
        [] => {}
        [precision] => {
            let invalid = || {
                PlanFunctionError::invalid(
                    "timestamp precision must be a constant integer from 6 to 9",
                )
            };
            if precision.is_volatile() || precision.has_non_constant_arg() {
                return Err(invalid());
            }
            let value = precision.as_literal().ok_or_else(invalid)?;
            match LiteralValue(value).try_to_i32().map_err(|_| invalid())? {
                6 => {}
                7..=9 => return Err(PlanFunctionError::todo("nanosecond timestamp precision")),
                _ => return Err(invalid()),
            }
        }
        _ => {
            return Err(PlanFunctionError::invalid(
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

pub(super) fn current_localtimestamp_microseconds(
    input: ScalarFunctionInput,
) -> PlanFunctionResult<BoundExpr> {
    let expr = current_timestamp_microseconds(input)?;
    Ok(builtin::to_local_time(vec![expr]))
}

pub(super) fn current_time_operation(input: ScalarFunctionInput) -> PlanFunctionResult<BoundExpr> {
    let target_type = match input.arguments.as_slice() {
        [] => DataType::Time64(TimeUnit::Microsecond),
        [precision] => {
            let invalid = || {
                PlanFunctionError::invalid("time precision must be a constant integer from 0 to 6")
            };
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
            return Err(PlanFunctionError::invalid(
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
    let local_ts = builtin::to_local_time(vec![now]);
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

pub(super) fn convert_timezone(input: ScalarFunctionInput) -> PlanFunctionResult<BoundExpr> {
    let session_tz = input.function_context.plan_config.session_timezone.clone();
    let args = input.arguments;
    let (from_tz, to_tz, ts) = match args.len() {
        3 => Ok(args.three()?),
        2 => {
            let (to_tz, ts) = args.two()?;
            Ok((lit(session_tz.to_string()), to_tz, ts))
        }
        _ => Err(PlanFunctionError::invalid(format!(
            "convert_timezone takes 2 or 3 arguments, got {args:?}"
        ))),
    }?;
    validate_convert_timezone_zone(&from_tz)?;
    validate_convert_timezone_zone(&to_tz)?;
    ts.validate_cast_chain()?;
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

pub(super) fn from_utc_timestamp(input: ScalarFunctionInput) -> PlanFunctionResult<BoundExpr> {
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

pub(super) fn to_utc_timestamp(input: ScalarFunctionInput) -> PlanFunctionResult<BoundExpr> {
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

pub(super) fn convert_tz(
    from_tz: BoundExpr,
    to_tz: BoundExpr,
    ts: BoundExpr,
    classic: bool,
    with_null_short_circuit: bool,
) -> PlanFunctionResult<BoundExpr> {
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

fn session_timezone(input: &ScalarFunctionInput) -> BoundExpr {
    lit(input
        .function_context
        .plan_config
        .session_timezone_id
        .to_string())
}

fn validate_convert_timezone_zone(expr: &BoundExpr) -> PlanFunctionResult<()> {
    let field = expr.field_ref()?;
    if !can_cast_types(field.data_type(), &DataType::Utf8)
        && !is_variant_storage_field(field.as_ref())
    {
        return Err(PlanFunctionError::invalid(format!(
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
) -> PlanFunctionResult<(BoundExpr, TimeUnit)> {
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
        x => Err(PlanFunctionError::invalid(format!(
            "invalid NTZ timestamp type: {x:?}"
        ))),
    }
}

fn utc_ntz_timestamp_and_unit(
    ts: BoundExpr,
    session_tz: &Arc<str>,
    ansi_mode: bool,
) -> PlanFunctionResult<(BoundExpr, TimeUnit)> {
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
            return Err(PlanFunctionError::invalid(format!(
                "invalid UTC NTZ timestamp type: {x:?}"
            )));
        }
    };
    let ts = private_cast(ts, DataType::Timestamp(unit, None));
    Ok((ts, unit))
}
