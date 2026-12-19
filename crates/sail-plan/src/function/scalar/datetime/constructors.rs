// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use arrow::datatypes::{DataType, Field, TimeUnit};
use datafusion_expr::expr::{Cast, Expr};
use datafusion_expr::{ExprSchemable, ScalarUDF, cast, try_cast};
use sail_common_datafusion::data_type::{unpacked_values_nullable, unwrap_dictionary_and_ree};
use sail_function::scalar::conversion::cast_string_to_int32::CastStringToInt32;
use sail_function::scalar::conversion::float_to_decimal::FloatToDecimal;
use sail_function::scalar::conversion::to_string::ToUtf8;
use sail_function::scalar::datetime::make_date::MakeDate;
use sail_function::scalar::datetime::make_dt_interval::SparkMakeDtInterval;
use sail_function::scalar::datetime::make_interval::SparkMakeInterval;
use sail_function::scalar::datetime::make_time::MakeTime;
use sail_function::scalar::datetime::make_timestamp::MakeTimestamp;
use sail_function::scalar::datetime::make_ym_interval::MakeYmInterval;

use crate::config::DefaultTimestampType;
use crate::error::{PlanError, PlanResult};
use crate::function::common::{
    FunctionContextInput, ScalarFunction, ScalarFunctionBuilder as F, ScalarFunctionInput,
};

const TIMESTAMP_SEC_PRECISION: u8 = 16;
const INTERVAL_SECS_PRECISION: u8 = 18;

/// Performs Spark's `ImplicitCastInputTypes` (`Cast.canANSIStoreAssign(inType, IntegerType)`)
/// coercion to `Int32`, governed strictly by `ansi_mode` (never `is_try`).
pub(super) fn coerce_ansi_store_assign_int32(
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
        DataType::Int64
        | DataType::UInt32
        | DataType::UInt64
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
                Ok(try_cast(expr, DataType::Int32))
            }
        }
        _ => Err(PlanError::invalid(format!(
            "[DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE] Cannot resolve `{func_name}` due to data type mismatch: parameter {param_idx} requires the \"INT\" type, however got \"{dt}\"."
        ))),
    }
}

/// Performs Spark's `ImplicitCastInputTypes` (`Cast.canANSIStoreAssign(inType, DecimalType(precision, 6))`)
/// coercion with `ROUND_HALF_UP`, governed strictly by `ansi_mode` (never `is_try`).
fn coerce_ansi_store_assign_decimal_sec(
    expr: Expr,
    precision: u8,
    context: &FunctionContextInput,
    func_name: &str,
    param_idx: usize,
) -> PlanResult<Expr> {
    let target_dt = DataType::Decimal128(precision, 6);
    let (_, field) = expr.to_field(context.schema)?;
    let dt = field.data_type();
    let leaf = unwrap_dictionary_and_ree(dt);
    let input_nullable = field.is_nullable() || dt.is_null() || unpacked_values_nullable(dt);
    let ansi_mode = context.plan_config.ansi_mode;

    match leaf {
        DataType::Null => Ok(cast(expr, target_dt)),
        DataType::Int8
        | DataType::Int16
        | DataType::Int32
        | DataType::UInt8
        | DataType::UInt16
        | DataType::UInt32 => Ok(Expr::Cast(Cast::new_from_field(
            Box::new(expr),
            Arc::new(Field::new(field.name(), target_dt, input_nullable)),
        ))),
        DataType::Float16 | DataType::Float32 | DataType::Float64 => {
            let float_expr = if matches!(leaf, DataType::Float16) {
                cast(expr, DataType::Float32)
            } else if dt != leaf {
                cast(expr, leaf.clone())
            } else {
                expr
            };
            Ok(
                ScalarUDF::from(FloatToDecimal::new(precision, 6, !ansi_mode))
                    .call(vec![float_expr]),
            )
        }
        DataType::Decimal32(p, s)
        | DataType::Decimal64(p, s)
        | DataType::Decimal128(p, s)
        | DataType::Decimal256(p, s) => {
            if dt == &target_dt {
                return Ok(expr);
            }
            let target_int_digits = i16::from(precision) - 6;
            let src_int_digits = i16::from(*p) - i16::from(*s);
            let can_overflow = target_int_digits < src_int_digits
                || (target_int_digits == src_int_digits && 6 < *s);
            if can_overflow {
                if ansi_mode {
                    Ok(expr)
                } else {
                    Ok(try_cast(expr, target_dt))
                }
            } else {
                let force_nullable =
                    !(*p <= precision && *s == 6) && target_int_digits <= src_int_digits;
                Ok(Expr::Cast(Cast::new_from_field(
                    Box::new(expr),
                    Arc::new(Field::new(
                        field.name(),
                        target_dt,
                        input_nullable || force_nullable,
                    )),
                )))
            }
        }
        DataType::Int64 | DataType::UInt64 => {
            if ansi_mode {
                Ok(expr)
            } else {
                Ok(try_cast(expr, target_dt))
            }
        }
        leaf if leaf.is_string() => Ok(expr),
        _ => Err(PlanError::invalid(format!(
            "[DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE] Cannot resolve `{func_name}` due to data type mismatch: parameter {param_idx} requires the \"DECIMAL({precision}, 6)\" type, however got \"{dt}\"."
        ))),
    }
}

fn validate_expects_date_arg(
    expr: Expr,
    context: &FunctionContextInput,
    func_name: &str,
) -> PlanResult<Expr> {
    let dt = expr.get_type(context.schema)?;
    match unwrap_dictionary_and_ree(&dt) {
        DataType::Null => Ok(cast(expr, DataType::Date32)),
        DataType::Date32 | DataType::Date64 => Ok(expr),
        _ => Err(PlanError::invalid(format!(
            "[DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE] Cannot resolve `{func_name}` due to data type mismatch: parameter 1 requires the \"DATE\" type, however got \"{dt}\"."
        ))),
    }
}

fn validate_expects_time_arg(
    expr: Expr,
    context: &FunctionContextInput,
    func_name: &str,
) -> PlanResult<Expr> {
    let dt = expr.get_type(context.schema)?;
    match unwrap_dictionary_and_ree(&dt) {
        DataType::Null => Ok(cast(expr, DataType::Time64(TimeUnit::Microsecond))),
        DataType::Time32(TimeUnit::Second | TimeUnit::Millisecond)
        | DataType::Time64(TimeUnit::Microsecond | TimeUnit::Nanosecond) => Ok(expr),
        _ => Err(PlanError::invalid(format!(
            "[DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE] Cannot resolve `{func_name}` due to data type mismatch: parameter 2 requires the \"TIME\" type, however got \"{dt}\"."
        ))),
    }
}

fn validate_timezone_arg(
    expr: Expr,
    context: &FunctionContextInput,
    func_name: &str,
    param_idx: usize,
    allow_implicit_atomic_cast: bool,
) -> PlanResult<Expr> {
    let dt = expr.get_type(context.schema)?;
    match unwrap_dictionary_and_ree(&dt) {
        DataType::Null => Ok(cast(expr, DataType::Utf8)),
        leaf if leaf.is_string() => Ok(expr),
        DataType::Boolean
        | DataType::Int8
        | DataType::Int16
        | DataType::Int32
        | DataType::Int64
        | DataType::UInt8
        | DataType::UInt16
        | DataType::UInt32
        | DataType::UInt64
        | DataType::Float16
        | DataType::Float32
        | DataType::Float64
        | DataType::Decimal32(_, _)
        | DataType::Decimal64(_, _)
        | DataType::Decimal128(_, _)
        | DataType::Decimal256(_, _)
        | DataType::Date32
        | DataType::Date64
        | DataType::Time32(_)
        | DataType::Time64(_)
        | DataType::Timestamp(_, _)
            if allow_implicit_atomic_cast =>
        {
            Ok(ScalarUDF::from(
                ToUtf8::new()
                    .with_timezone(Some(Arc::clone(&context.plan_config.session_timezone))),
            )
            .call(vec![expr]))
        }
        _ => Err(PlanError::invalid(format!(
            "[DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE] Cannot resolve `{func_name}` due to data type mismatch: parameter {param_idx} requires the \"STRING\" type, however got \"{dt}\"."
        ))),
    }
}

fn coerce_timestamp_components(
    args: Vec<Expr>,
    context: &FunctionContextInput,
    func_name: &str,
) -> PlanResult<Vec<Expr>> {
    let mut out = Vec::with_capacity(args.len());
    for (idx, expr) in args.into_iter().enumerate() {
        let param_idx = idx + 1;
        let coerced = match idx {
            0..=4 => coerce_ansi_store_assign_int32(expr, context, func_name, param_idx)?,
            5 => coerce_ansi_store_assign_decimal_sec(
                expr,
                TIMESTAMP_SEC_PRECISION,
                context,
                func_name,
                param_idx,
            )?,
            6 => validate_timezone_arg(expr, context, func_name, param_idx, true)?,
            _ => {
                return Err(PlanError::invalid(format!(
                    "`{func_name}` got unexpected argument count"
                )));
            }
        };
        out.push(coerced);
    }
    Ok(out)
}

fn coerce_date_time_args(
    args: Vec<Expr>,
    context: &FunctionContextInput,
    func_name: &str,
) -> PlanResult<Vec<Expr>> {
    let mut iter = args.into_iter();
    let Some(date_arg) = iter.next() else {
        return Err(PlanError::invalid(format!(
            "`{func_name}` requires at least 1 argument"
        )));
    };
    let mut out = vec![validate_expects_date_arg(date_arg, context, func_name)?];
    if let Some(time_arg) = iter.next() {
        out.push(validate_expects_time_arg(time_arg, context, func_name)?);
    }
    if let Some(tz_arg) = iter.next() {
        out.push(validate_timezone_arg(tz_arg, context, func_name, 3, false)?);
    }
    Ok(out)
}

fn build_make_date(input: ScalarFunctionInput) -> PlanResult<Expr> {
    let ctx = &input.function_context;
    if input.arguments.len() != 3 {
        return Err(PlanError::invalid(format!(
            "`make_date` requires 3 arguments, got {}",
            input.arguments.len()
        )));
    }
    let coerced = input
        .arguments
        .into_iter()
        .enumerate()
        .map(|(i, arg)| coerce_ansi_store_assign_int32(arg, ctx, "make_date", i + 1))
        .collect::<PlanResult<Vec<_>>>()?;
    Ok(ScalarUDF::from(MakeDate::new(ctx.plan_config.ansi_mode)).call(coerced))
}

fn build_make_time(input: ScalarFunctionInput) -> PlanResult<Expr> {
    let ctx = &input.function_context;
    let [h, m, s] = <[Expr; 3]>::try_from(input.arguments).map_err(|v| {
        PlanError::invalid(format!("`make_time` requires 3 arguments, got {}", v.len()))
    })?;
    let h = coerce_ansi_store_assign_int32(h, ctx, "make_time", 1)?;
    let m = coerce_ansi_store_assign_int32(m, ctx, "make_time", 2)?;
    let s = coerce_ansi_store_assign_decimal_sec(s, TIMESTAMP_SEC_PRECISION, ctx, "make_time", 3)?;
    Ok(ScalarUDF::from(MakeTime::new()).call(vec![h, m, s]))
}

fn build_make_timestamp(input: ScalarFunctionInput, is_try: bool) -> PlanResult<Expr> {
    let ctx = &input.function_context;
    let func_name = if is_try {
        "try_make_timestamp"
    } else {
        "make_timestamp"
    };
    let ansi_mode = ctx.plan_config.ansi_mode;
    let session_tz = &ctx.plan_config.session_timezone;
    let n = input.arguments.len();

    match n {
        // 1/2/3-arg `MakeTimestampFromDateTime` ALWAYS returns `TIMESTAMP_LTZ`, even when
        // `spark.sql.timestampType = TIMESTAMP_NTZ` (`datetimeExpressions.scala:4388`, D9 #4).
        1 | 2 => {
            let coerced = coerce_date_time_args(input.arguments, ctx, func_name)?;
            Ok(ScalarUDF::from(MakeTimestamp::new(
                Some(Arc::clone(session_tz)),
                true,
                ansi_mode,
                is_try,
            ))
            .call(coerced))
        }
        3 => {
            let coerced = coerce_date_time_args(input.arguments, ctx, func_name)?;
            Ok(ScalarUDF::from(MakeTimestamp::new(None, true, ansi_mode, is_try)).call(coerced))
        }
        6 | 7 => {
            let coerced = coerce_timestamp_components(input.arguments, ctx, func_name)?;
            let is_ltz = matches!(
                ctx.plan_config.default_timestamp_type,
                DefaultTimestampType::TimestampLtz
            );
            let default_tz = (is_ltz && n == 6).then(|| Arc::clone(session_tz));
            Ok(
                ScalarUDF::from(MakeTimestamp::new(default_tz, is_ltz, ansi_mode, is_try))
                    .call(coerced),
            )
        }
        _ => Err(PlanError::invalid(format!(
            "`{func_name}` expects 1, 2, 3, 6, or 7 arguments, got {n}"
        ))),
    }
}

fn build_make_timestamp_ltz(input: ScalarFunctionInput, is_try: bool) -> PlanResult<Expr> {
    let ctx = &input.function_context;
    let func_name = if is_try {
        "try_make_timestamp_ltz"
    } else {
        "make_timestamp_ltz"
    };
    let ansi_mode = ctx.plan_config.ansi_mode;
    let session_tz = &ctx.plan_config.session_timezone;
    let n = input.arguments.len();

    match n {
        2 => {
            let coerced = coerce_date_time_args(input.arguments, ctx, func_name)?;
            Ok(ScalarUDF::from(MakeTimestamp::new(
                Some(Arc::clone(session_tz)),
                true,
                ansi_mode,
                is_try,
            ))
            .call(coerced))
        }
        3 => {
            let coerced = coerce_date_time_args(input.arguments, ctx, func_name)?;
            Ok(ScalarUDF::from(MakeTimestamp::new(None, true, ansi_mode, is_try)).call(coerced))
        }
        6 => {
            let coerced = coerce_timestamp_components(input.arguments, ctx, func_name)?;
            Ok(ScalarUDF::from(MakeTimestamp::new(
                Some(Arc::clone(session_tz)),
                true,
                ansi_mode,
                is_try,
            ))
            .call(coerced))
        }
        7 => {
            let coerced = coerce_timestamp_components(input.arguments, ctx, func_name)?;
            Ok(ScalarUDF::from(MakeTimestamp::new(None, true, ansi_mode, is_try)).call(coerced))
        }
        _ => Err(PlanError::invalid(format!(
            "`{func_name}` expects 2, 3, 6, or 7 arguments, got {n}"
        ))),
    }
}

fn build_make_timestamp_ntz(input: ScalarFunctionInput, is_try: bool) -> PlanResult<Expr> {
    let ctx = &input.function_context;
    let func_name = if is_try {
        "try_make_timestamp_ntz"
    } else {
        "make_timestamp_ntz"
    };
    let ansi_mode = ctx.plan_config.ansi_mode;
    let n = input.arguments.len();

    match n {
        2 => {
            let coerced = coerce_date_time_args(input.arguments, ctx, func_name)?;
            Ok(ScalarUDF::from(MakeTimestamp::new(None, false, ansi_mode, is_try)).call(coerced))
        }
        6 => {
            let coerced = coerce_timestamp_components(input.arguments, ctx, func_name)?;
            Ok(ScalarUDF::from(MakeTimestamp::new(None, false, ansi_mode, is_try)).call(coerced))
        }
        _ => Err(PlanError::invalid(format!(
            "`{func_name}` requires 2 or 6 arguments, got {n}"
        ))),
    }
}

fn build_make_interval(input: ScalarFunctionInput, is_try: bool) -> PlanResult<Expr> {
    let ctx = &input.function_context;
    let func_name = if is_try {
        "try_make_interval"
    } else {
        "make_interval"
    };
    if input.arguments.len() > 7 {
        return Err(PlanError::invalid(format!(
            "`{func_name}` expects between 0 and 7 arguments, got {}",
            input.arguments.len()
        )));
    }
    let coerced = input
        .arguments
        .into_iter()
        .enumerate()
        .map(|(i, arg)| {
            if i < 6 {
                coerce_ansi_store_assign_int32(arg, ctx, func_name, i + 1)
            } else {
                coerce_ansi_store_assign_decimal_sec(
                    arg,
                    INTERVAL_SECS_PRECISION,
                    ctx,
                    func_name,
                    7,
                )
            }
        })
        .collect::<PlanResult<Vec<_>>>()?;
    Ok(ScalarUDF::from(SparkMakeInterval::from_parts(
        ctx.plan_config.ansi_mode,
        is_try,
    ))
    .call(coerced))
}

fn build_make_dt_interval(input: ScalarFunctionInput) -> PlanResult<Expr> {
    let ctx = &input.function_context;
    if input.arguments.len() > 4 {
        return Err(PlanError::invalid(format!(
            "`make_dt_interval` expects between 0 and 4 arguments, got {}",
            input.arguments.len()
        )));
    }
    let coerced = input
        .arguments
        .into_iter()
        .enumerate()
        .map(|(i, arg)| {
            if i < 3 {
                coerce_ansi_store_assign_int32(arg, ctx, "make_dt_interval", i + 1)
            } else {
                coerce_ansi_store_assign_decimal_sec(
                    arg,
                    INTERVAL_SECS_PRECISION,
                    ctx,
                    "make_dt_interval",
                    4,
                )
            }
        })
        .collect::<PlanResult<Vec<_>>>()?;
    Ok(
        ScalarUDF::from(SparkMakeDtInterval::new().with_ansi_mode(ctx.plan_config.ansi_mode))
            .call(coerced),
    )
}

fn build_make_ym_interval(input: ScalarFunctionInput) -> PlanResult<Expr> {
    let ctx = &input.function_context;
    if input.arguments.len() > 2 {
        return Err(PlanError::invalid(format!(
            "`make_ym_interval` expects between 0 and 2 arguments, got {}",
            input.arguments.len()
        )));
    }
    let coerced = input
        .arguments
        .into_iter()
        .enumerate()
        .map(|(i, arg)| coerce_ansi_store_assign_int32(arg, ctx, "make_ym_interval", i + 1))
        .collect::<PlanResult<Vec<_>>>()?;
    Ok(
        ScalarUDF::from(MakeYmInterval::new().with_ansi_mode(ctx.plan_config.ansi_mode))
            .call(coerced),
    )
}

pub(super) fn list_functions() -> Vec<(&'static str, ScalarFunction)> {
    vec![
        ("make_date", F::custom(build_make_date)),
        ("make_dt_interval", F::custom(build_make_dt_interval)),
        (
            "make_interval",
            F::custom(|i| build_make_interval(i, false)),
        ),
        ("make_time", F::custom(build_make_time)),
        (
            "make_timestamp",
            F::custom(|i| build_make_timestamp(i, false)),
        ),
        (
            "make_timestamp_ltz",
            F::custom(|i| build_make_timestamp_ltz(i, false)),
        ),
        (
            "make_timestamp_ntz",
            F::custom(|i| build_make_timestamp_ntz(i, false)),
        ),
        ("make_ym_interval", F::custom(build_make_ym_interval)),
        (
            "try_make_interval",
            F::custom(|i| build_make_interval(i, true)),
        ),
        (
            "try_make_timestamp",
            F::custom(|i| build_make_timestamp(i, true)),
        ),
        (
            "try_make_timestamp_ltz",
            F::custom(|i| build_make_timestamp_ltz(i, true)),
        ),
        (
            "try_make_timestamp_ntz",
            F::custom(|i| build_make_timestamp_ntz(i, true)),
        ),
    ]
}
