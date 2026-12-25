// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use datafusion::arrow::compute::can_cast_types;
use datafusion::arrow::datatypes::{DataType, Field, TimeUnit};
use datafusion::functions::expr_fn;
use datafusion_common::{DFSchemaRef, ScalarValue};
use datafusion_expr::expr::{self, Cast, Expr};
use datafusion_expr::{
    BinaryExpr, ExprSchemable, HigherOrderUDF, Operator, ScalarUDF, cast, lit, try_cast, when,
};
use datafusion_functions::core::expr_ext::FieldAccessor;
use datafusion_spark::function::datetime::make_dt_interval::SparkMakeDtInterval;
use datafusion_spark::function::datetime::make_interval::SparkMakeInterval;
use sail_common::datetime::calendar::MICROS_PER_DAY;
use sail_common::utils::string::SPARK_WHITESPACE_OR_ISO_CONTROL_CHARACTERS;
use sail_common_datafusion::data_type::{unpacked_values_nullable, unwrap_dictionary_and_ree};
use sail_common_datafusion::literal::{LiteralEvaluator, LiteralValue};
use sail_common_datafusion::utils::items::ItemTaker;
use sail_common_datafusion::variant::is_variant_storage_field;
use sail_function::scalar::conversion::cast_string_to_int32::CastStringToInt32;
use sail_function::scalar::conversion::float_to_decimal::FloatToDecimal;
use sail_function::scalar::datetime::convert_tz::{ConvertTz, ConvertTzLazy};
use sail_function::scalar::datetime::date::Date;
use sail_function::scalar::datetime::date_format::{DateFormat, FromUnixTime};
use sail_function::scalar::datetime::date_part::DatePart;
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
use sail_function::scalar::datetime::timestamp::numeric::{EpochConvert, EpochConvertKind};
use sail_function::scalar::datetime::timestamp_add_interval::{
    DateAddInterval, MonthsBetween, TimestampAddInterval, TimestampDiff,
};
use sail_function::scalar::datetime::timestamp_cast::{
    cast_timestamp_ltz_to_ntz, cast_timestamp_ntz_to_ltz, session_wall_clock,
};
use sail_function::scalar::datetime::timestamp_now::TimestampNow;
use sail_function::scalar::datetime::unix_timestamp::UnixTimestamp;
use sail_function::scalar::datetime::utils::common::is_valid_timestamp_unit;
use sail_function::scalar::datetime::window_buckets::WindowBuckets;
use sail_function::scalar::explode::{Explode, ExplodeKind};
use sail_function::scalar::string::btrim::BTrimFunc;
use sail_function::scalar::string::make_valid_utf8::MakeValidUtf8;
use sail_function::scalar::variant::variant_get::VariantGet;
use sail_python_udf::udf::expr_contains_python_udf;
use sail_sql_analyzer::literal::interval::IntervalValue;
use sail_sql_analyzer::parser::parse_interval;

use super::lambda::lambda_with_fresh_parameter;
use crate::config::DefaultTimestampType;
use crate::error::{PlanError, PlanResult};
use crate::function::common::{
    FunctionContextInput, ScalarFunction, ScalarFunctionBuilder as F, ScalarFunctionInput,
    annotate_interval_expr, expr_contains_spark_cast_to_variant,
};

const TIMESTAMP_SEC_PRECISION: u8 = 16;
const MAX_OVERLAPPING_WINDOWS: i64 = 1_000_000;

fn session_ts_ltz(ctx: &FunctionContextInput) -> DataType {
    DataType::Timestamp(
        TimeUnit::Microsecond,
        Some(ctx.plan_config.session_timezone_label()),
    )
}

fn unpack_if_wrapped(expr: Expr, dt: &DataType, raw: &DataType) -> Expr {
    if dt == raw {
        expr
    } else if unpacked_values_nullable(dt) {
        try_cast(expr, raw.clone())
    } else {
        cast(expr, raw.clone())
    }
}

fn cast_lossless_nullable(
    expr: Expr,
    field: &Field,
    target: DataType,
    force_nullable: bool,
) -> Expr {
    if unpacked_values_nullable(field.data_type()) || force_nullable {
        try_cast(expr, target)
    } else {
        Expr::Cast(Cast::new_from_field(
            Box::new(expr),
            Arc::new(Field::new(
                field.name(),
                target,
                field.is_nullable() || field.data_type().is_null(),
            )),
        ))
    }
}

fn variant_extract(expr: Expr, target: &str, tz: &Arc<str>, is_try: bool) -> Expr {
    ScalarUDF::from(VariantGet::new(is_try, Arc::clone(tz))).call(vec![expr, lit("$"), lit(target)])
}

fn spark_trim_control_and_whitespace(expr: Expr) -> Expr {
    ScalarUDF::from(BTrimFunc::new())
        .call(vec![expr, lit(SPARK_WHITESPACE_OR_ISO_CONTROL_CHARACTERS)])
}

fn coerce_atomic_to_utf8(expr: Expr, field: &Field, schema: &DFSchemaRef) -> PlanResult<Expr> {
    let dt = field.data_type();
    let raw = unwrap_dictionary_and_ree(dt);
    if raw.is_string() || raw.is_null() {
        return Ok(expr);
    }
    if matches!(
        raw,
        DataType::Binary
            | DataType::LargeBinary
            | DataType::BinaryView
            | DataType::FixedSizeBinary(_)
    ) {
        return Ok(ScalarUDF::from(MakeValidUtf8::preserving_nullability())
            .call(vec![unpack_if_wrapped(expr, dt, raw)]));
    }
    let expr = annotate_interval_expr(expr, field, schema)?;
    Ok(cast(unpack_if_wrapped(expr, dt, raw), DataType::Utf8))
}

/// Coerces strings, dates, and wall-clock timestamps to `TIMESTAMP` (LTZ) using the session
/// time zone. When `preserve_unit` is true, existing LTZ units (`s`/`ms`/`us`/`ns`) and zone
/// labels are kept so wide `Timestamp(s|ms)` values outside `±294,247` years do not overflow
/// `Microsecond`, `Timestamp(Nanosecond, tz)` preserves nanosecond precision, and column inputs
/// remain bare columns for `DateTrunc::preimage` scan pruning.
fn coerce_timestamp_ltz(
    value: Expr,
    ctx: &FunctionContextInput,
    fn_name: &str,
    preserve_unit: bool,
    allow_variant: bool,
    allow_time: bool,
) -> PlanResult<Expr> {
    let zone = &ctx.plan_config.session_timezone;
    let tz_label = ctx.plan_config.session_timezone_label();
    let (_, field) = value.to_field(ctx.schema)?;
    if allow_variant && is_variant_storage_field(field.as_ref()) {
        return Ok(variant_extract(value, "timestamp", &tz_label, false));
    }
    let dt = field.data_type();
    let raw = unwrap_dictionary_and_ree(dt);
    match raw {
        DataType::Timestamp(unit, Some(tz)) => {
            if preserve_unit || (*unit == TimeUnit::Microsecond && dt == raw && tz == &tz_label) {
                Ok(value)
            } else {
                Ok(cast(unpack_if_wrapped(value, dt, raw), session_ts_ltz(ctx)))
            }
        }
        DataType::Timestamp(unit, None) => {
            let unpacked = unpack_if_wrapped(value, dt, raw);
            if preserve_unit && ctx.plan_config.spark_timezone.is_fixed_zero_offset() {
                Ok(cast(
                    cast(unpacked, DataType::Int64),
                    DataType::Timestamp(*unit, Some(tz_label)),
                ))
            } else {
                Ok(cast_timestamp_ntz_to_ltz(unpacked, zone, false))
            }
        }
        DataType::Date32 | DataType::Date64 => Ok(cast_timestamp_ntz_to_ltz(
            unpack_if_wrapped(value, dt, raw),
            zone,
            false,
        )),
        DataType::Time32(_) | DataType::Time64(_) if allow_time => Ok(value),
        DataType::Null => Ok(cast(value, session_ts_ltz(ctx))),
        ty if ty.is_string() => Ok(ScalarUDF::from(Timestamp::try_new(
            Some(Arc::clone(zone)),
            ctx.plan_config.ansi_mode,
            false,
        )?)
        .call(vec![unpack_if_wrapped(value, dt, raw)])),
        _ => Err(PlanError::AnalysisError(format!(
            "[DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE] `{fn_name}` requires TIMESTAMP, DATE, or STRING input, got {dt}"
        ))),
    }
}

fn coerce_to_session_date(
    value: Expr,
    ctx: &FunctionContextInput,
    preserve_date64: bool,
) -> PlanResult<Expr> {
    let dt = value.get_type(ctx.schema)?;
    let raw = unwrap_dictionary_and_ree(&dt);
    if raw.is_string() {
        Ok(ScalarUDF::from(Date::new(!ctx.plan_config.ansi_mode))
            .call(vec![unpack_if_wrapped(value, &dt, raw)]))
    } else if matches!(raw, DataType::Timestamp(_, _))
        || (matches!(raw, DataType::Date64) && !preserve_date64)
    {
        Ok(cast(unpack_if_wrapped(value, &dt, raw), DataType::Date32))
    } else {
        Ok(value)
    }
}

fn coerce_date_param(
    value: Expr,
    ctx: &FunctionContextInput,
    fn_name: &str,
    param_idx: usize,
) -> PlanResult<Expr> {
    let dt = value.get_type(ctx.schema)?;
    let raw = unwrap_dictionary_and_ree(&dt);
    match raw {
        DataType::Date32 | DataType::Date64 => Ok(value),
        DataType::Null => Ok(cast(value, DataType::Date32)),
        DataType::Timestamp(_, _) => coerce_to_session_date(value, ctx, true),
        ty if ty.is_string() => coerce_to_session_date(value, ctx, true),
        _ => Err(PlanError::AnalysisError(format!(
            "[DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE] Cannot resolve `{fn_name}` due to data type mismatch: parameter {param_idx} requires the \"DATE\" type, however got \"{dt}\"."
        ))),
    }
}

fn coerce_time_param(value: Expr, fn_name: &str, ctx: &FunctionContextInput) -> PlanResult<Expr> {
    let dt = value.get_type(ctx.schema)?;
    let raw = unwrap_dictionary_and_ree(&dt);
    match raw {
        DataType::Time32(_) | DataType::Time64(_) => Ok(value),
        DataType::Null => Ok(cast(value, DataType::Time64(TimeUnit::Microsecond))),
        DataType::Timestamp(_, Some(_)) => Ok(session_wall_clock(
            unpack_if_wrapped(value, &dt, raw),
            &DataType::Time64(TimeUnit::Microsecond),
            &ctx.plan_config.session_timezone,
        )),
        DataType::Timestamp(_, None) => Ok(cast(
            unpack_if_wrapped(value, &dt, raw),
            DataType::Time64(TimeUnit::Microsecond),
        )),
        ty if ty.is_string() => {
            let unpacked = unpack_if_wrapped(value, &dt, raw);
            Ok(if ctx.plan_config.ansi_mode {
                cast(unpacked, DataType::Time64(TimeUnit::Microsecond))
            } else {
                try_cast(unpacked, DataType::Time64(TimeUnit::Microsecond))
            })
        }
        _ => Err(PlanError::AnalysisError(format!(
            "[DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE] `{fn_name}` requires TIME type, got {dt}"
        ))),
    }
}

fn coerce_datetime_format_with_ctx(
    fn_name: &str,
    format: Expr,
    ctx: &FunctionContextInput,
    allow_atomic_cast: bool,
) -> PlanResult<Expr> {
    let tz_label = ctx.plan_config.session_timezone_label();
    let (_, field) = format.to_field(ctx.schema)?;
    if is_variant_storage_field(field.as_ref()) {
        return Ok(variant_extract(format, "string", &tz_label, false));
    }
    let dt = field.data_type();
    let raw = unwrap_dictionary_and_ree(dt);
    if raw.is_string() || raw.is_null() {
        Ok(format)
    } else if allow_atomic_cast && !raw.is_nested() {
        coerce_atomic_to_utf8(format, field.as_ref(), ctx.schema)
    } else {
        Err(PlanError::AnalysisError(format!(
            "[DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE] `{fn_name}` format argument must be a string, got {dt}"
        )))
    }
}

fn ignored_format_nullability(
    arg1: &Expr,
    format: &Expr,
    schema: &DFSchemaRef,
) -> PlanResult<Option<bool>> {
    let (_, field1) = arg1.to_field(schema)?;
    let is_ignored = matches!(
        unwrap_dictionary_and_ree(field1.data_type()),
        DataType::Date32 | DataType::Date64 | DataType::Timestamp(_, _) | DataType::Null
    ) || matches!(arg1, Expr::Literal(sv, _) if sv.is_null());
    if !is_ignored {
        return Ok(None);
    }
    let (_, fmt_field) = format.to_field(schema)?;
    let fmt_nullable = fmt_field.is_nullable()
        || unwrap_dictionary_and_ree(fmt_field.data_type()).is_null()
        || unpacked_values_nullable(fmt_field.data_type());
    Ok(Some(fmt_nullable))
}

enum IntCoercion {
    ExpectsInt32,
    ImplicitInt32,
    ImplicitInt64,
}

fn coerce_spark_int(
    expr: Expr,
    ctx: &FunctionContextInput,
    fn_name: &str,
    param_idx: usize,
    mode: IntCoercion,
) -> PlanResult<Expr> {
    let (_, field) = expr.to_field(ctx.schema)?;
    let dt = field.data_type();
    let leaf = unwrap_dictionary_and_ree(dt);
    let ansi_mode = ctx.plan_config.ansi_mode;
    let target = match mode {
        IntCoercion::ExpectsInt32 | IntCoercion::ImplicitInt32 => DataType::Int32,
        IntCoercion::ImplicitInt64 => DataType::Int64,
    };

    if leaf.is_null() {
        return Ok(cast(expr, target));
    }
    if leaf == &target {
        return Ok(if dt == &target {
            expr
        } else {
            cast_lossless_nullable(expr, field.as_ref(), target, false)
        });
    }
    let is_widening = match mode {
        IntCoercion::ExpectsInt32 | IntCoercion::ImplicitInt32 => matches!(
            leaf,
            DataType::Int8 | DataType::Int16 | DataType::UInt8 | DataType::UInt16
        ),
        IntCoercion::ImplicitInt64 => matches!(
            leaf,
            DataType::Int8
                | DataType::Int16
                | DataType::Int32
                | DataType::UInt8
                | DataType::UInt16
                | DataType::UInt32
        ),
    };
    if is_widening {
        return Ok(cast_lossless_nullable(expr, field.as_ref(), target, false));
    }
    if leaf.is_string() {
        let unpacked = unpack_if_wrapped(expr, dt, leaf);
        return match mode {
            IntCoercion::ImplicitInt64 => {
                let trimmed = spark_trim_control_and_whitespace(unpacked);
                Ok(if ansi_mode {
                    cast(trimmed, target)
                } else {
                    try_cast(trimmed, target)
                })
            }
            IntCoercion::ExpectsInt32 | IntCoercion::ImplicitInt32 if ansi_mode => {
                Ok(cast(spark_trim_control_and_whitespace(unpacked), target))
            }
            IntCoercion::ExpectsInt32 | IntCoercion::ImplicitInt32 => {
                Ok(ScalarUDF::from(CastStringToInt32::new()).call(vec![unpacked]))
            }
        };
    }
    if !matches!(mode, IntCoercion::ExpectsInt32) && leaf.is_numeric() {
        let unpacked = unpack_if_wrapped(expr, dt, leaf);
        return Ok(if ansi_mode {
            cast(unpacked, target)
        } else {
            try_cast(unpacked, target)
        });
    }
    let expected = match mode {
        IntCoercion::ExpectsInt32 => "(\"INT\" or \"SMALLINT\" or \"TINYINT\")",
        IntCoercion::ImplicitInt32 => "\"INT\"",
        IntCoercion::ImplicitInt64 => "\"BIGINT\"",
    };
    Err(PlanError::AnalysisError(format!(
        "[DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE] Cannot resolve `{fn_name}` due to data type mismatch: parameter {param_idx} requires the {expected} type, however got \"{dt}\"."
    )))
}

fn coerce_ansi_store_assign_decimal_sec(
    expr: Expr,
    precision: u8,
    ctx: &FunctionContextInput,
    fn_name: &str,
    param_idx: usize,
) -> PlanResult<Expr> {
    let target_dt = DataType::Decimal128(precision, 6);
    let (_, field) = expr.to_field(ctx.schema)?;
    let dt = field.data_type();
    let leaf = unwrap_dictionary_and_ree(dt);
    let ansi_mode = ctx.plan_config.ansi_mode;

    match leaf {
        DataType::Null => Ok(cast(expr, target_dt)),
        DataType::Int8
        | DataType::Int16
        | DataType::Int32
        | DataType::UInt8
        | DataType::UInt16
        | DataType::UInt32 => Ok(cast_lossless_nullable(
            expr,
            field.as_ref(),
            target_dt,
            false,
        )),
        DataType::Float16 | DataType::Float32 | DataType::Float64 => {
            let float_expr = if matches!(leaf, DataType::Float16) {
                cast_lossless_nullable(expr, field.as_ref(), DataType::Float32, false)
            } else {
                unpack_if_wrapped(expr, dt, leaf)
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
                Ok(if ansi_mode {
                    cast(unpack_if_wrapped(expr, dt, leaf), target_dt)
                } else {
                    try_cast(unpack_if_wrapped(expr, dt, leaf), target_dt)
                })
            } else {
                let force_nullable =
                    !(*p <= precision && *s <= 6) && target_int_digits <= src_int_digits;
                Ok(cast_lossless_nullable(
                    expr,
                    field.as_ref(),
                    target_dt,
                    force_nullable,
                ))
            }
        }
        DataType::Int64 | DataType::UInt64 => Ok(if ansi_mode {
            cast(unpack_if_wrapped(expr, dt, leaf), target_dt)
        } else {
            try_cast(unpack_if_wrapped(expr, dt, leaf), target_dt)
        }),
        leaf if leaf.is_string() => {
            let trimmed = spark_trim_control_and_whitespace(unpack_if_wrapped(expr, dt, leaf));
            Ok(if ansi_mode {
                cast(trimmed, target_dt)
            } else {
                try_cast(trimmed, target_dt)
            })
        }
        _ => Err(PlanError::AnalysisError(format!(
            "[DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE] Cannot resolve `{fn_name}` due to data type mismatch: parameter {param_idx} requires the \"DECIMAL({precision}, 6)\" type, however got \"{dt}\"."
        ))),
    }
}

// ---------------------------------------------------------------------------
// Extraction and truncation functions
// ---------------------------------------------------------------------------

fn is_time_of_day_part(part: &str) -> bool {
    matches!(
        part.trim_matches(['\'', '"']).to_ascii_lowercase().as_str(),
        "hour"
            | "h"
            | "hours"
            | "hr"
            | "hrs"
            | "minute"
            | "m"
            | "min"
            | "mins"
            | "minutes"
            | "second"
            | "s"
            | "sec"
            | "seconds"
            | "secs"
    )
}

fn date_part_argument(
    value: Expr,
    part: Option<&str>,
    ctx: &FunctionContextInput,
) -> PlanResult<Expr> {
    let (_, field) = value.to_field(ctx.schema)?;
    let raw = unwrap_dictionary_and_ree(field.data_type());
    if part.is_some_and(|p| p.trim_matches(['\'', '"']).eq_ignore_ascii_case("epoch")) {
        return if raw.is_string() {
            coerce_timestamp_ltz(value, ctx, "date_part", false, false, false)
        } else {
            annotate_interval_expr(value, field.as_ref(), ctx.schema)
        };
    }
    if part.is_some_and(is_time_of_day_part)
        && (raw.is_string() || matches!(raw, DataType::Date32 | DataType::Date64))
    {
        coerce_timestamp_ltz(value, ctx, "date_part", false, false, false)
    } else if part.is_some() && raw.is_string() {
        coerce_to_session_date(value, ctx, true)
    } else if part.is_none() && raw.is_string() {
        coerce_timestamp_ltz(value, ctx, "date_part", false, false, false)
    } else {
        annotate_interval_expr(value, field.as_ref(), ctx.schema)
    }
}

fn session_date_part(input: ScalarFunctionInput, fn_name: &str, part: &str) -> PlanResult<Expr> {
    if input.arguments.len() != 1 {
        return Err(PlanError::invalid(format!(
            "{fn_name} requires 1 argument, got {}",
            input.arguments.len()
        )));
    }
    let value = input.arguments.one()?;
    let ctx = &input.function_context;
    let dt = value.get_type(ctx.schema)?;
    let raw_dt = unwrap_dictionary_and_ree(&dt);
    if matches!(raw_dt, DataType::Interval(_) | DataType::Duration(_)) {
        return Err(PlanError::AnalysisError(format!(
            "[DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE] `{fn_name}` does not accept interval type {dt}"
        )));
    }
    if !matches!(
        raw_dt,
        DataType::Null
            | DataType::Date32
            | DataType::Date64
            | DataType::Timestamp(_, _)
            | DataType::Time32(_)
            | DataType::Time64(_)
            | DataType::Utf8
            | DataType::LargeUtf8
            | DataType::Utf8View
    ) {
        return Err(PlanError::AnalysisError(format!(
            "[DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE] `{fn_name}` requires DATE, TIMESTAMP, TIME, or STRING input, got {dt}"
        )));
    }
    let value = date_part_argument(value, Some(part), ctx)?;
    let timezone = Some(Arc::clone(&ctx.plan_config.session_timezone));
    Ok(ScalarUDF::from(DatePart::integer().with_timezone(timezone))
        .call(vec![lit(part.to_uppercase()), value]))
}

fn date_part(input: ScalarFunctionInput) -> PlanResult<Expr> {
    let (mut part, date) = input.arguments.two()?;
    let ctx = &input.function_context;
    let part_dt = part.get_type(ctx.schema)?;
    let part_raw = unwrap_dictionary_and_ree(&part_dt);
    if !part_raw.is_null() && !part_raw.is_string() {
        return Err(PlanError::AnalysisError(format!(
            "[DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE] `date_part` field must be STRING, got {part_dt}"
        )));
    }
    if !matches!(&part, Expr::Literal(_, _))
        && part.column_refs().is_empty()
        && !part.is_volatile()
        && !expr_contains_python_udf(&part)?
        && let Ok(value) = ctx.evaluate_constant(part.clone())
    {
        part = Expr::Literal(value, None);
    }
    let is_null_part = matches!(&part, Expr::Literal(sv, _) if sv.is_null());
    let field = match &part {
        Expr::Literal(value, _) => value.try_as_str().flatten(),
        _ => None,
    };
    let date = if is_null_part {
        let dt = date.get_type(ctx.schema)?;
        if unwrap_dictionary_and_ree(&dt).is_string() {
            coerce_timestamp_ltz(date, ctx, "date_part", false, false, false)?
        } else {
            date
        }
    } else {
        date_part_argument(date, field, ctx)?
    };
    let timezone = Some(Arc::clone(&ctx.plan_config.session_timezone));
    let udf = ScalarUDF::from(DatePart::new().with_timezone(timezone));
    match field
        .map(|s| s.trim_matches(['\'', '"']).to_ascii_uppercase())
        .as_deref()
    {
        Some("DOW" | "DAYOFWEEK") => Ok(udf.call(vec![lit("DOW"), date])),
        Some("DOW_ISO" | "DAYOFWEEK_ISO") => Ok(udf.call(vec![lit("ISODOW"), date])),
        _ => Ok(udf.call(vec![part, date])),
    }
}

fn trunc(input: ScalarFunctionInput) -> PlanResult<Expr> {
    let (date, part) = input.arguments.two()?;
    let ctx = &input.function_context;
    let dt = date.get_type(ctx.schema)?;
    let date_arg = if unwrap_dictionary_and_ree(&dt).is_null() {
        cast(date, DataType::Date32)
    } else {
        coerce_to_session_date(date, ctx, true)?
    };
    Ok(ScalarUDF::from(DateTrunc::new()).call(vec![part, date_arg]))
}

fn date_trunc(input: ScalarFunctionInput) -> PlanResult<Expr> {
    let (part, timestamp) = input.arguments.two()?;
    let ctx = &input.function_context;
    let tz = Arc::clone(&ctx.plan_config.session_timezone);
    let part = coerce_datetime_format_with_ctx("date_trunc", part, ctx, false)?;
    let ts_dt = timestamp.get_type(ctx.schema)?;
    let timestamp = match unwrap_dictionary_and_ree(&ts_dt) {
        // Spark `TruncTimestamp`: `Timestamp(Nanosecond, None)` preserves NTZ nanosecond
        // wall-clock semantics (`#C6`), while `Timestamp(Nanosecond, Some(_))` and other
        // inputs preserve their timestamp unit and timezone label via `preserve_unit = true`.
        DataType::Timestamp(TimeUnit::Nanosecond, None) => timestamp,
        _ => coerce_timestamp_ltz(timestamp, ctx, "date_trunc", true, true, false)?,
    };
    Ok(ScalarUDF::from(DateTrunc::new().with_timezone(Some(tz))).call(vec![part, timestamp]))
}

fn date_udf(
    mut input: ScalarFunctionInput,
    udf: ScalarUDF,
    preserve_date64: bool,
) -> PlanResult<Expr> {
    if let Some(value) = input.arguments.first_mut() {
        *value = coerce_to_session_date(value.clone(), &input.function_context, preserve_date64)?;
    }
    Ok(udf.call(input.arguments))
}

fn next_day(input: ScalarFunctionInput) -> PlanResult<Expr> {
    let ansi_mode = input.function_context.plan_config.ansi_mode;
    let udf = ScalarUDF::from(NextDay::new(ansi_mode));
    date_udf(input, udf, false)
}

fn format_date_abbr(input: ScalarFunctionInput, fn_name: &str, pattern: &str) -> PlanResult<Expr> {
    let value = input.arguments.one()?;
    let ctx = &input.function_context;
    let value = coerce_date_param(value, ctx, fn_name, 1)?;
    Ok(ScalarUDF::from(DateFormat::new(Arc::clone(
        &ctx.plan_config.session_timezone,
    )))
    .call(vec![value, lit(pattern)]))
}

// ---------------------------------------------------------------------------
// Arithmetic and window functions
// ---------------------------------------------------------------------------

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
        .map(|(i, arg)| {
            coerce_spark_int(
                arg,
                ctx,
                "make_ym_interval",
                i + 1,
                IntCoercion::ImplicitInt32,
            )
        })
        .collect::<PlanResult<Vec<_>>>()?;
    Ok(ScalarUDF::from(MakeYmInterval::new()).call(coerced))
}

fn resolve_datetime_unit_expr(
    unit: Expr,
    ctx: &FunctionContextInput,
    fn_name: &str,
    allow_dayofyear: bool,
) -> PlanResult<Expr> {
    let upper_fn = fn_name.to_ascii_uppercase();
    if let Expr::Column(col) = &unit
        && col.relation.is_none()
    {
        if is_valid_timestamp_unit(col.name(), allow_dayofyear) {
            return Ok(lit(col.name().to_string()));
        }
        if unit.get_type(ctx.schema).is_err() {
            return Err(PlanError::AnalysisError(format!(
                "[INVALID_PARAMETER_VALUE.DATETIME_UNIT] The value of parameter(s) `unit` in `{upper_fn}` is invalid: got \"{}\".",
                col.name()
            )));
        }
    }
    let dt = unit.get_type(ctx.schema)?;
    let raw = unwrap_dictionary_and_ree(&dt);
    if !raw.is_null() && !raw.is_string() {
        return Err(PlanError::AnalysisError(format!(
            "[DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE] Cannot resolve `{fn_name}` due to data type mismatch: parameter 1 requires the \"STRING\" type, however got \"{dt}\"."
        )));
    }
    if let Expr::Literal(sv, _) = &unit
        && let Some(s) = sv.try_as_str().flatten()
        && !is_valid_timestamp_unit(s, allow_dayofyear)
    {
        return Err(PlanError::AnalysisError(format!(
            "[INVALID_PARAMETER_VALUE.DATETIME_UNIT] The value of parameter(s) `unit` in `{upper_fn}` is invalid: got \"{s}\"."
        )));
    }
    Ok(unit)
}

fn add_months(input: ScalarFunctionInput) -> PlanResult<Expr> {
    let (date, months) = input.arguments.two()?;
    let ctx = &input.function_context;
    let date = coerce_date_param(date, ctx, "add_months", 1)?;
    let months = coerce_spark_int(months, ctx, "add_months", 2, IntCoercion::ImplicitInt32)?;
    let months_iv = ScalarUDF::from(MakeYmInterval::new()).call(vec![lit(0_i32), months]);
    Ok(ScalarUDF::from(DateAddInterval::new(
        Arc::clone(&ctx.plan_config.session_timezone),
        false,
        ctx.plan_config.ansi_mode,
        false,
    ))
    .call(vec![date, months_iv]))
}

fn date_add_days(input: ScalarFunctionInput, fn_name: &str, subtract: bool) -> PlanResult<Expr> {
    let (date, days) = input.arguments.two()?;
    let ctx = &input.function_context;
    let date = coerce_date_param(date, ctx, fn_name, 1)?;
    let date_dt = date.get_type(ctx.schema)?;
    let date = if unwrap_dictionary_and_ree(&date_dt) == &DataType::Date64 {
        cast(date, DataType::Date32)
    } else {
        date
    };
    let days = coerce_spark_int(days, ctx, fn_name, 2, IntCoercion::ExpectsInt32)?;
    let base = cast(date, DataType::Int32);
    let shifted = if subtract { base - days } else { base + days };
    Ok(cast(shifted, DataType::Date32))
}

fn add_years(input: ScalarFunctionInput) -> PlanResult<Expr> {
    let (date, years) = input.arguments.two()?;
    let ctx = &input.function_context;
    let date = coerce_date_param(date, ctx, "add_years", 1)?;
    let years = coerce_spark_int(years, ctx, "add_years", 2, IntCoercion::ExpectsInt32)?;
    let years_iv = ScalarUDF::from(MakeYmInterval::new()).call(vec![years]);
    Ok(ScalarUDF::from(DateAddInterval::new(
        Arc::clone(&ctx.plan_config.session_timezone),
        false,
        ctx.plan_config.ansi_mode,
        false,
    ))
    .call(vec![date, years_iv]))
}

fn timestampadd(input: ScalarFunctionInput, fn_name: &str) -> PlanResult<Expr> {
    let (unit, quantity, timestamp) = input.arguments.three()?;
    let ctx = &input.function_context;
    let unit_expr = resolve_datetime_unit_expr(unit, ctx, fn_name, true)?;
    let qty_expr = coerce_spark_int(quantity, ctx, fn_name, 2, IntCoercion::ImplicitInt64)?;
    let dt = timestamp.get_type(ctx.schema)?;
    let raw = unwrap_dictionary_and_ree(&dt);
    let ts_expr = match raw {
        DataType::Timestamp(_, None) | DataType::Timestamp(_, Some(_)) => timestamp,
        DataType::Date32 | DataType::Date64 => {
            coerce_timestamp_ltz(timestamp, ctx, fn_name, false, false, false)?
        }
        ty if ty.is_string() => coerce_timestamp_ltz(timestamp, ctx, fn_name, false, false, false)?,
        DataType::Null => {
            let tz = (!matches!(
                ctx.plan_config.default_timestamp_type,
                DefaultTimestampType::TimestampNtz
            ))
            .then(|| ctx.plan_config.session_timezone_label());
            cast(timestamp, DataType::Timestamp(TimeUnit::Microsecond, tz))
        }
        _ => {
            return Err(PlanError::AnalysisError(format!(
                "[DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE] Cannot resolve `{fn_name}` due to data type mismatch: parameter 3 requires the (\"TIMESTAMP\" or \"TIMESTAMP_NTZ\") type, however got \"{dt}\"."
            )));
        }
    };
    Ok(ScalarUDF::from(
        TimestampAddInterval::new()
            .with_ansi_mode(ctx.plan_config.ansi_mode)
            .with_timezone(Some(Arc::clone(&ctx.plan_config.session_timezone))),
    )
    .call(vec![ts_expr, unit_expr, qty_expr, lit(false)]))
}

fn dateadd(input: ScalarFunctionInput, fn_name: &str) -> PlanResult<Expr> {
    match input.arguments.len() {
        2 => date_add_days(input, fn_name, false),
        3 => timestampadd(input, fn_name),
        n => Err(PlanError::AnalysisError(format!(
            "[WRONG_NUM_ARGS.WITHOUT_SUGGESTION] The `{fn_name}` requires [2, 3] parameters but the actual number is {n}."
        ))),
    }
}

fn timestampdiff(input: ScalarFunctionInput, fn_name: &str) -> PlanResult<Expr> {
    let (unit, start, end) = input.arguments.three()?;
    let ctx = &input.function_context;
    let unit_expr = resolve_datetime_unit_expr(unit, ctx, fn_name, false)?;
    let start_ts = coerce_timestamp_ltz(start, ctx, fn_name, true, false, false)?;
    let end_ts = coerce_timestamp_ltz(end, ctx, fn_name, true, false, false)?;
    Ok(ScalarUDF::from(TimestampDiff::new(Arc::clone(
        &ctx.plan_config.session_timezone,
    )))
    .call(vec![unit_expr, start_ts, end_ts]))
}

fn datediff(input: ScalarFunctionInput, fn_name: &str) -> PlanResult<Expr> {
    match input.arguments.len() {
        2 => {
            let (end_date, start_date) = input.arguments.two()?;
            let ctx = &input.function_context;
            let end_date = coerce_date_param(end_date, ctx, fn_name, 1)?;
            let start_date = coerce_date_param(start_date, ctx, fn_name, 2)?;
            let to_d32 = |e: Expr| -> PlanResult<Expr> {
                let dt = e.get_type(ctx.schema)?;
                if unwrap_dictionary_and_ree(&dt) == &DataType::Date64 {
                    Ok(cast(e, DataType::Date32))
                } else {
                    Ok(e)
                }
            };
            let end_d32 = to_d32(end_date)?;
            let start_d32 = to_d32(start_date)?;
            Ok(cast(end_d32, DataType::Int32) - cast(start_d32, DataType::Int32))
        }
        3 => timestampdiff(input, fn_name),
        n => Err(PlanError::AnalysisError(format!(
            "[WRONG_NUM_ARGS.WITHOUT_SUGGESTION] The `{fn_name}` requires [2, 3] parameters but the actual number is {n}."
        ))),
    }
}

fn months_between(input: ScalarFunctionInput) -> PlanResult<Expr> {
    let ctx = &input.function_context;
    let (date1, date2, round_off_opt) = match <[Expr; 3]>::try_from(input.arguments) {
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
    let ts1 = coerce_timestamp_ltz(date1, ctx, "months_between", true, false, false)?;
    let ts2 = coerce_timestamp_ltz(date2, ctx, "months_between", true, false, false)?;
    let udf = ScalarUDF::from(MonthsBetween::new(
        Arc::clone(&ctx.plan_config.session_timezone),
        ctx.plan_config.ansi_mode,
    ));
    if let Some(round_off) = round_off_opt {
        let r_dt = round_off.get_type(ctx.schema)?;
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

fn month_day_nano_to_window_micros(
    months: i32,
    days: i32,
    nanoseconds: i64,
    detail: impl FnOnce() -> String,
) -> PlanResult<i64> {
    if months != 0 {
        return Err(window_month_interval_err(&detail()));
    }
    i128::from(days)
        .checked_mul(i128::from(MICROS_PER_DAY))
        .and_then(|d| d.checked_add(i128::from(nanoseconds.div_euclid(1_000))))
        .and_then(|total| i64::try_from(total).ok())
        .ok_or_else(window_interval_overflow_err)
}

fn window_interval_micros(expr: &Expr, ctx: &FunctionContextInput) -> PlanResult<i64> {
    let scalar = match expr {
        Expr::Literal(value, _) => value.clone(),
        other
            if !other.is_volatile()
                && other.column_refs().is_empty()
                && !expr_contains_python_udf(other)? =>
        {
            ctx.evaluate_constant(other.clone())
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
            } => month_day_nano_to_window_micros(months, days, nanoseconds, || s.to_string()),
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
            month_day_nano_to_window_micros(v.months, v.days, v.nanoseconds, || {
                format!("{} months", v.months)
            })
        }
        _ => Err(invalid_window_duration_err()),
    }
}

fn extract_window_struct_end_minus_one_micro(arg: Expr, dt: &DataType) -> Option<Expr> {
    let raw = unwrap_dictionary_and_ree(dt);
    let DataType::Struct(fields) = raw else {
        return None;
    };
    let [start_field, end_field] = fields.as_ref() else {
        return None;
    };
    if start_field.name() != "start" || end_field.name() != "end" {
        return None;
    }
    let (DataType::Timestamp(_, start_tz), DataType::Timestamp(end_unit, end_tz)) = (
        unwrap_dictionary_and_ree(start_field.data_type()),
        unwrap_dictionary_and_ree(end_field.data_type()),
    ) else {
        return None;
    };
    if start_tz.is_some() != end_tz.is_some() {
        return None;
    }
    let end_expr = unpack_if_wrapped(arg, dt, raw).field("end");
    let end_micros = if *end_unit == TimeUnit::Microsecond
        && end_field.data_type() == unwrap_dictionary_and_ree(end_field.data_type())
    {
        end_expr
    } else {
        cast(
            end_expr,
            DataType::Timestamp(TimeUnit::Microsecond, end_tz.clone()),
        )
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

fn window_time_argument(time: Expr, ctx: &FunctionContextInput) -> PlanResult<Expr> {
    let dt = time.get_type(ctx.schema)?;
    if let Some(wt_expr) = extract_window_struct_end_minus_one_micro(time.clone(), &dt) {
        return window_time_argument(wt_expr, ctx);
    }
    let raw = unwrap_dictionary_and_ree(&dt);
    match raw {
        DataType::Timestamp(TimeUnit::Microsecond, None) if &dt == raw => Ok(time),
        DataType::Timestamp(_, None) => Ok(cast(
            unpack_if_wrapped(time, &dt, raw),
            DataType::Timestamp(TimeUnit::Microsecond, None),
        )),
        DataType::Timestamp(_, Some(_)) | DataType::Date32 | DataType::Date64 => {
            coerce_timestamp_ltz(time, ctx, "window", false, false, false)
        }
        ty if ty.is_string() => coerce_timestamp_ltz(time, ctx, "window", false, false, false),
        DataType::Null => {
            let tz = (!matches!(
                ctx.plan_config.default_timestamp_type,
                DefaultTimestampType::TimestampNtz
            ))
            .then(|| ctx.plan_config.session_timezone_label());
            Ok(cast(time, DataType::Timestamp(TimeUnit::Microsecond, tz)))
        }
        _ => Err(PlanError::AnalysisError(format!(
            "[DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE] Cannot resolve `window` due to data type mismatch: The first parameter requires the (\"TIMESTAMP\" or \"TIMESTAMP_NTZ\" or \"STRUCT<start: TIMESTAMP, end: TIMESTAMP>\" or \"STRUCT<start: TIMESTAMP_NTZ, end: TIMESTAMP_NTZ>\") type, however got \"{dt}\"."
        ))),
    }
}

fn window(input: ScalarFunctionInput) -> PlanResult<Expr> {
    let args = input.arguments;
    let ctx = &input.function_context;
    if !(2..=4).contains(&args.len()) {
        return Err(PlanError::AnalysisError(format!(
            "[WRONG_NUM_ARGS.WITHOUT_SUGGESTION] The `window` requires [2, 3, 4] parameters but the actual number is {}.",
            args.len()
        )));
    }
    let Some(dur_arg) = args.get(1) else {
        return Err(PlanError::internal("window missing duration argument"));
    };
    let window_duration = window_interval_micros(dur_arg, ctx)?;
    let slide_duration = match args.get(2) {
        Some(arg) => window_interval_micros(arg, ctx)?,
        None => window_duration,
    };
    let start_time = match args.get(3) {
        Some(arg) => window_interval_micros(arg, ctx)?,
        None => 0,
    };
    let time = args
        .into_iter()
        .next()
        .ok_or_else(|| PlanError::internal("window missing time column"))?;
    let time_ts = window_time_argument(time, ctx)?;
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
    let buckets = ScalarUDF::from(WindowBuckets::new(
        window_duration,
        slide_duration,
        start_time,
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
    let arg = input.arguments.one()?;
    let dt = arg.get_type(input.function_context.schema)?;
    if let Some(expr) = extract_window_struct_end_minus_one_micro(arg, &dt) {
        return Ok(expr);
    }
    let expected = if matches!(unwrap_dictionary_and_ree(&dt), DataType::Struct(_)) {
        "STRUCT<start: TIMESTAMP, end: TIMESTAMP>"
    } else {
        "STRUCT"
    };
    Err(PlanError::AnalysisError(format!(
        "[DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE] Cannot resolve `window_time` due to data type mismatch: The first parameter requires the \"{expected}\" type, however got \"{dt}\"."
    )))
}

// ---------------------------------------------------------------------------
// Remaining pre-PR 6 functions
// ---------------------------------------------------------------------------

fn make_date(year: Expr, month: Expr, day: Expr) -> Expr {
    match (&year, &month, &day) {
        (Expr::Literal(ScalarValue::Null, metadata), _, _)
        | (_, Expr::Literal(ScalarValue::Null, metadata), _)
        | (_, _, Expr::Literal(ScalarValue::Null, metadata)) => {
            Expr::Literal(ScalarValue::Null, metadata.clone())
        }
        _ => expr_fn::make_date(year, month, day),
    }
}

fn timestamp_micros(expr: Expr) -> Expr {
    cast(
        cast(expr, DataType::Timestamp(TimeUnit::Microsecond, None)),
        DataType::Int64,
    )
}

fn session_timezone(input: &ScalarFunctionInput) -> Expr {
    lit(input
        .function_context
        .plan_config
        .session_timezone_id
        .to_string())
}

fn current_timezone(input: ScalarFunctionInput) -> PlanResult<Expr> {
    let session_tz = session_timezone(&input);
    input.arguments.zero()?;
    Ok(session_tz)
}

fn coerce_datetime_format(
    function_name: &str,
    format: Expr,
    schema: &DFSchemaRef,
) -> PlanResult<Expr> {
    let data_type = format.get_type(schema)?;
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

fn declare_nullable_result(expr: Expr, nullable: bool, schema: &DFSchemaRef) -> PlanResult<Expr> {
    if nullable && !expr.nullable(schema)? {
        let null = lit(ScalarValue::try_from(&expr.get_type(schema)?)?);
        Ok(when(lit(true), expr).otherwise(null)?)
    } else {
        Ok(expr)
    }
}

fn to_date(input: ScalarFunctionInput) -> PlanResult<Expr> {
    let null_on_error = !input.function_context.plan_config.ansi_mode;
    if input.arguments.len() == 1 {
        let Some(expr) = input.arguments.first().cloned() else {
            return Err(PlanError::invalid("to_date requires 1 or 2 arguments"));
        };
        let data_type = expr.get_type(input.function_context.schema)?;
        if data_type.is_string() {
            Ok(ScalarUDF::from(Date::new(null_on_error)).call(vec![expr]))
        } else {
            Ok(cast(expr, DataType::Date32))
        }
    } else if input.arguments.len() == 2 {
        let (expr, raw_format) = input.arguments.two()?;
        let format = coerce_datetime_format("to_date", raw_format, input.function_context.schema)?;
        let expr_type = expr.get_type(input.function_context.schema);
        if matches!(
            expr_type,
            Ok(DataType::Date32 | DataType::Date64 | DataType::Timestamp(_, _))
        ) {
            let nullable = !input.function_context.plan_config.ansi_mode
                || expr.nullable(input.function_context.schema)?
                || format.nullable(input.function_context.schema)?;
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
            return declare_nullable_result(
                cast(expr, DataType::Date32),
                nullable,
                input.function_context.schema,
            );
        }
        let expr = match expr_type {
            Ok(data_type) if data_type.is_string() || data_type.is_nested() => expr,
            _ => cast(expr, DataType::Utf8),
        };
        Ok(ScalarUDF::from(Date::new(null_on_error)).call(vec![expr, format]))
    } else {
        Err(PlanError::invalid("to_date requires 1 or 2 arguments"))
    }
}

fn unix_timestamp_with_name(input: ScalarFunctionInput, fn_name: &str) -> PlanResult<Expr> {
    let ctx = &input.function_context;
    let tz = Arc::clone(&ctx.plan_config.session_timezone);
    let tz_label = ctx.plan_config.session_timezone_label();
    let ansi_mode = ctx.plan_config.ansi_mode;
    let coerce_arg1 = |expr: Expr| -> PlanResult<Expr> {
        let (_, field) = expr.to_field(ctx.schema)?;
        if is_variant_storage_field(field.as_ref()) {
            return Ok(variant_extract(expr, "string", &tz_label, false));
        }
        let dt = field.data_type();
        let raw = unwrap_dictionary_and_ree(dt);
        if raw.is_string()
            || matches!(
                raw,
                DataType::Date32 | DataType::Date64 | DataType::Timestamp(_, _) | DataType::Null
            )
        {
            Ok(expr)
        } else {
            Err(PlanError::AnalysisError(format!(
                "[DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE] Cannot resolve `{fn_name}` due to data type mismatch: The first parameter requires the \"STRING\", \"DATE\", \"TIMESTAMP\", or \"TIMESTAMP_NTZ\" type, however got \"{dt}\"."
            )))
        }
    };
    match input.arguments.len() {
        0 => {
            let expr = ScalarUDF::from(TimestampNow::new(tz, TimeUnit::Second)).call(vec![]);
            Ok(cast(expr, DataType::Int64))
        }
        1 => {
            let arg1 = coerce_arg1(input.arguments.one()?)?;
            Ok(ScalarUDF::from(UnixTimestamp::new(tz, ansi_mode)).call(vec![arg1]))
        }
        2 => {
            let (expr, format) = input.arguments.two()?;
            let arg1 = coerce_arg1(expr)?;
            let format = coerce_datetime_format_with_ctx(fn_name, format, ctx, false)?;
            let args = match ignored_format_nullability(&arg1, &format, ctx.schema)? {
                Some(true) => vec![arg1, lit(ScalarValue::Utf8(None))],
                Some(false) => vec![arg1],
                None => vec![arg1, format],
            };
            Ok(ScalarUDF::from(UnixTimestamp::new(tz, ansi_mode)).call(args))
        }
        _ => Err(PlanError::invalid(format!(
            "{fn_name} requires 0, 1, or 2 arguments"
        ))),
    }
}

fn to_unix_timestamp(input: ScalarFunctionInput) -> PlanResult<Expr> {
    if !(1..=2).contains(&input.arguments.len()) {
        Err(PlanError::invalid(
            "to_unix_timestamp requires 1 or 2 arguments",
        ))
    } else {
        unix_timestamp_with_name(input, "to_unix_timestamp")
    }
}

pub(super) fn date_format(
    value: Expr,
    format: Expr,
    context: &FunctionContextInput,
) -> PlanResult<Expr> {
    let format = coerce_datetime_format_with_ctx("date_format", format, context, true)?;
    let ts_dt = value.get_type(context.schema)?;
    let value = if matches!(
        unwrap_dictionary_and_ree(&ts_dt),
        DataType::Timestamp(TimeUnit::Nanosecond, None)
    ) {
        value
    } else {
        coerce_timestamp_ltz(value, context, "date_format", true, true, true)?
    };
    Ok(ScalarUDF::from(DateFormat::new(Arc::clone(
        &context.plan_config.session_timezone,
    )))
    .call(vec![value, format]))
}

fn timestamp_data_type(input: &ScalarFunctionInput, timestamp_ntz: bool) -> DataType {
    let timezone = if timestamp_ntz {
        None
    } else {
        Some(input.function_context.plan_config.session_timezone_label())
    };
    DataType::Timestamp(TimeUnit::Microsecond, timezone)
}

fn timestamp_null(input: &ScalarFunctionInput, timestamp_ntz: bool) -> Expr {
    let timezone = if timestamp_ntz {
        None
    } else {
        Some(input.function_context.plan_config.session_timezone_label())
    };
    lit(ScalarValue::TimestampMicrosecond(None, timezone))
}

fn is_null_literal(expr: &Expr) -> bool {
    matches!(expr, Expr::Literal(value, _) if value.is_null())
}

pub(super) fn to_timestamp(input: ScalarFunctionInput, timestamp_ntz: bool) -> PlanResult<Expr> {
    timestamp_with_try(input, timestamp_ntz, false)
}

fn to_time(input: ScalarFunctionInput) -> PlanResult<Expr> {
    time_with_try(input, false)
}

fn try_to_time(input: ScalarFunctionInput) -> PlanResult<Expr> {
    time_with_try(input, true)
}

fn time_with_try(input: ScalarFunctionInput, is_try: bool) -> PlanResult<Expr> {
    let fn_name = if is_try { "try_to_time" } else { "to_time" };
    let ctx = &input.function_context;
    let tz_label = ctx.plan_config.session_timezone_label();
    let coerce_str = |expr: Expr, ordinal: &str| -> PlanResult<Expr> {
        let (_, field) = expr.to_field(ctx.schema)?;
        if is_variant_storage_field(field.as_ref()) {
            return Ok(variant_extract(expr, "string", &tz_label, false));
        }
        let dt = field.data_type();
        let raw = unwrap_dictionary_and_ree(dt);
        if raw.is_string() || raw.is_null() {
            Ok(expr)
        } else {
            Err(PlanError::AnalysisError(format!(
                "[DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE] Cannot resolve `{fn_name}` due to data type mismatch: The {ordinal} parameter requires the \"STRING\" type, however got \"{dt}\"."
            )))
        }
    };
    let udf = ScalarUDF::from(Time::new(is_try));
    match input.arguments.len() {
        1 => Ok(udf.call(vec![coerce_str(input.arguments.one()?, "first")?])),
        2 => {
            let (expr, format) = input.arguments.two()?;
            Ok(udf.call(vec![
                coerce_str(expr, "first")?,
                coerce_str(format, "second")?,
            ]))
        }
        _ => Err(PlanError::invalid(format!(
            "{fn_name} requires 1 or 2 arguments"
        ))),
    }
}

fn time_trunc(input: ScalarFunctionInput) -> PlanResult<Expr> {
    let (unit, time) = input.arguments.two()?;
    let ctx = &input.function_context;
    let unit_dt = unit.get_type(ctx.schema)?;
    let unit_raw = unwrap_dictionary_and_ree(&unit_dt);
    if !unit_raw.is_null() && !unit_raw.is_string() {
        return Err(PlanError::AnalysisError(format!(
            "[DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE] `time_trunc` unit must be STRING, got {unit_dt}"
        )));
    }
    let time = coerce_time_param(time, "time_trunc", ctx)?;
    Ok(ScalarUDF::from(TimeTrunc::new()).call(vec![unit, time]))
}

fn time_diff(input: ScalarFunctionInput) -> PlanResult<Expr> {
    let (unit, start, end) = input.arguments.three()?;
    let ctx = &input.function_context;
    let unit_dt = unit.get_type(ctx.schema)?;
    let unit_raw = unwrap_dictionary_and_ree(&unit_dt);
    if !unit_raw.is_null() && !unit_raw.is_string() {
        return Err(PlanError::AnalysisError(format!(
            "[DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE] `time_diff` unit must be STRING, got {unit_dt}"
        )));
    }
    let start = coerce_time_param(start, "time_diff", ctx)?;
    let end = coerce_time_param(end, "time_diff", ctx)?;
    Ok(ScalarUDF::from(TimeDiff::new()).call(vec![unit, start, end]))
}

fn build_make_time(input: ScalarFunctionInput) -> PlanResult<Expr> {
    let ctx = &input.function_context;
    let [h, m, s] = <[Expr; 3]>::try_from(input.arguments).map_err(|v| {
        PlanError::invalid(format!("`make_time` requires 3 arguments, got {}", v.len()))
    })?;
    let h = coerce_spark_int(h, ctx, "make_time", 1, IntCoercion::ImplicitInt32)?;
    let m = coerce_spark_int(m, ctx, "make_time", 2, IntCoercion::ImplicitInt32)?;
    let s = coerce_ansi_store_assign_decimal_sec(s, TIMESTAMP_SEC_PRECISION, ctx, "make_time", 3)?;
    Ok(ScalarUDF::from(MakeTime::new()).call(vec![h, m, s]))
}

fn try_to_timestamp(input: ScalarFunctionInput, timestamp_ntz: bool) -> PlanResult<Expr> {
    timestamp_with_try(input, timestamp_ntz, true)
}

fn timestamp_with_try(
    input: ScalarFunctionInput,
    timestamp_ntz: bool,
    is_try: bool,
) -> PlanResult<Expr> {
    let data_type = timestamp_data_type(&input, timestamp_ntz);
    let ansi_mode = input.function_context.plan_config.ansi_mode;
    let timezone = if timestamp_ntz {
        None
    } else {
        Some(input.function_context.plan_config.session_timezone.clone())
    };
    if input.arguments.len() == 1 {
        let expr = input.arguments.one()?;
        let expr_type = expr.get_type(input.function_context.schema)?;
        if expr_type.is_string() || (!timestamp_ntz && expr_type.is_numeric()) {
            let udf = ScalarUDF::from(Timestamp::try_new(timezone, ansi_mode, is_try)?);
            Ok(udf.call(vec![expr]))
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
        let null = timestamp_null(&input, timestamp_ntz);
        let schema = input.function_context.schema;
        let session_tz = &input.function_context.plan_config.session_timezone;
        let (value, raw_format) = input.arguments.two()?;
        let value_type = value.get_type(schema)?;
        if matches!(
            value_type,
            DataType::Timestamp(_, _) | DataType::Date32 | DataType::Date64
        ) {
            let format = coerce_datetime_format("to_timestamp", raw_format, schema)?;
            let nullable =
                is_try || !ansi_mode || value.nullable(schema)? || format.nullable(schema)?;
            let value = match value_type {
                DataType::Timestamp(_, _) => value,
                _ => cast_timestamp_ntz_to_ltz(value, session_tz, is_try),
            };
            let micros = timestamp_micros(value);
            return declare_nullable_result(cast(micros, data_type), nullable, schema);
        }
        let arguments = vec![value, raw_format];
        if arguments.iter().any(is_null_literal) {
            return Ok(null);
        }
        Ok(cast(
            ScalarUDF::from(Timestamp::try_new(timezone, ansi_mode, is_try)?).call(arguments),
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

fn from_unixtime(input: ScalarFunctionInput) -> PlanResult<Expr> {
    let ctx = &input.function_context;
    let tz = Arc::clone(&ctx.plan_config.session_timezone);
    let tz_label = ctx.plan_config.session_timezone_label();
    let ansi_mode = ctx.plan_config.ansi_mode;
    let (sec, format) = match input.arguments.len() {
        1 => (input.arguments.one()?, lit("yyyy-MM-dd HH:mm:ss")),
        2 => {
            let (sec, raw_format) = input.arguments.two()?;
            let format = coerce_datetime_format_with_ctx("from_unixtime", raw_format, ctx, true)?;
            (sec, format)
        }
        _ => {
            return Err(PlanError::invalid(
                "from_unixtime requires 1 or 2 arguments",
            ));
        }
    };
    let (_, sec_field) = sec.to_field(ctx.schema)?;
    let sec_i64 = if is_variant_storage_field(sec_field.as_ref()) {
        variant_extract(sec, "bigint", &tz_label, !ansi_mode)
    } else {
        let dt = sec_field.data_type();
        let raw = unwrap_dictionary_and_ree(dt);
        if raw.is_null() || raw == &DataType::Int64 {
            sec
        } else if raw.is_string() {
            let trimmed = spark_trim_control_and_whitespace(unpack_if_wrapped(sec, dt, raw));
            if ansi_mode {
                cast(trimmed, DataType::Int64)
            } else {
                try_cast(trimmed, DataType::Int64)
            }
        } else if raw.is_numeric() {
            let unpacked = unpack_if_wrapped(sec, dt, raw);
            if ansi_mode {
                cast(unpacked, DataType::Int64)
            } else {
                try_cast(unpacked, DataType::Int64)
            }
        } else {
            return Err(PlanError::AnalysisError(format!(
                "[DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE] Cannot resolve `from_unixtime` due to data type mismatch: The first parameter requires the \"BIGINT\" type, however got \"{dt}\"."
            )));
        }
    };
    Ok(ScalarUDF::from(FromUnixTime::new(tz)).call(vec![sec_i64, format]))
}

fn date_from_unix_date(input: ScalarFunctionInput) -> PlanResult<Expr> {
    let arg = input.arguments.one()?;
    let ctx = &input.function_context;
    let (_, field) = arg.to_field(ctx.schema)?;
    let as_i32 = if is_variant_storage_field(field.as_ref()) {
        variant_extract(
            arg,
            "int",
            &ctx.plan_config.session_timezone_label(),
            !ctx.plan_config.ansi_mode,
        )
    } else {
        coerce_spark_int(
            arg,
            ctx,
            "date_from_unix_date",
            1,
            IntCoercion::ImplicitInt32,
        )?
    };
    Ok(cast(as_i32, DataType::Date32))
}

fn unix_date(input: ScalarFunctionInput) -> PlanResult<Expr> {
    let arg = input.arguments.one()?;
    let dt = arg.get_type(input.function_context.schema)?;
    let raw = unwrap_dictionary_and_ree(&dt);
    match raw {
        DataType::Date32 => Ok(cast(
            unpack_if_wrapped(arg, &dt, &DataType::Date32),
            DataType::Int32,
        )),
        DataType::Date64 => Ok(cast(cast(arg, DataType::Date32), DataType::Int32)),
        DataType::Null => Ok(cast(arg, DataType::Int32)),
        _ => Err(PlanError::AnalysisError(format!(
            "[DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE] Cannot resolve `unix_date` due to data type mismatch: The first parameter requires the \"DATE\" type, however got \"{dt}\"."
        ))),
    }
}

fn unary_checked_udf(
    input: ScalarFunctionInput,
    fn_name: &str,
    expected_label: &str,
    pred: impl Fn(&DataType) -> bool,
    udf: ScalarUDF,
) -> PlanResult<Expr> {
    let arg = input.arguments.one()?;
    let dt = arg.get_type(input.function_context.schema)?;
    let raw = unwrap_dictionary_and_ree(&dt);
    if raw.is_null() || pred(raw) {
        Ok(udf.call(vec![arg]))
    } else {
        Err(PlanError::AnalysisError(format!(
            "[DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE] Cannot resolve `{fn_name}` due to data type mismatch: The first parameter requires the {expected_label} type, however got \"{dt}\"."
        )))
    }
}

fn epoch_convert_entry(
    name: &'static str,
    expected_label: &'static str,
    pred: fn(&DataType) -> bool,
    kind: EpochConvertKind,
) -> (&'static str, ScalarFunction) {
    (
        name,
        F::custom(move |i| {
            unary_checked_udf(
                i,
                name,
                expected_label,
                pred,
                ScalarUDF::from(EpochConvert::new(kind)),
            )
        }),
    )
}

fn is_time_type(dt: &DataType) -> bool {
    matches!(dt, DataType::Time32(_) | DataType::Time64(_))
}

fn is_timestamp_type(dt: &DataType) -> bool {
    matches!(dt, DataType::Timestamp(_, _))
}

fn current_timestamp_microseconds(input: ScalarFunctionInput) -> PlanResult<Expr> {
    match input.arguments.as_slice() {
        [] => {}
        [precision] => {
            let invalid =
                || PlanError::invalid("timestamp precision must be a constant integer from 6 to 9");
            if precision.is_volatile() || !precision.column_refs().is_empty() {
                return Err(invalid());
            }
            let value = LiteralEvaluator::new()
                .evaluate(precision)
                .map_err(|_| invalid())?;
            match LiteralValue(&value).try_to_i32().map_err(|_| invalid())? {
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
    Ok(ScalarUDF::from(TimestampNow::new(timezone, TimeUnit::Microsecond)).call(vec![]))
}

fn current_localtimestamp_microseconds(input: ScalarFunctionInput) -> PlanResult<Expr> {
    let expr = current_timestamp_microseconds(input)?;
    Ok(expr_fn::to_local_time(vec![expr]))
}

fn convert_tz(
    from_tz: Expr,
    to_tz: Expr,
    ts: Expr,
    classic: bool,
    with_null_short_circuit: bool,
) -> PlanResult<Expr> {
    let func = ConvertTz::new(classic);
    if with_null_short_circuit {
        let arguments = [from_tz, to_tz, ts]
            .into_iter()
            .map(|argument| lambda_with_fresh_parameter(argument, "_convert_tz"))
            .collect::<PlanResult<Vec<_>>>()?;
        Ok(Expr::HigherOrderFunction(expr::HigherOrderFunction::new(
            Arc::new(HigherOrderUDF::new_from_impl(ConvertTzLazy::new(
                func.with_null_short_circuit(),
            ))),
            arguments,
        )))
    } else {
        Ok(ScalarUDF::from(func).call(vec![from_tz, to_tz, ts]))
    }
}

fn validate_convert_timezone_zone(expr: &Expr, schema: &DFSchemaRef) -> PlanResult<()> {
    let field = expr.to_field(schema)?.1;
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
    ts: Expr,
    timezone: &str,
    schema: &DFSchemaRef,
    ansi_mode: bool,
) -> PlanResult<(Expr, TimeUnit)> {
    match ts.get_type(schema)? {
        DataType::Timestamp(_, Some(_)) => Ok((
            cast_timestamp_ltz_to_ntz(ts, timezone, false),
            TimeUnit::Microsecond,
        )),
        DataType::Timestamp(unit, None) => Ok((ts, unit)),
        DataType::Null => {
            let unit = TimeUnit::Microsecond;
            Ok((cast(ts, DataType::Timestamp(unit, None)), unit))
        }
        DataType::Date32 | DataType::Date64 => {
            let unit = TimeUnit::Microsecond;
            Ok((cast(ts, DataType::Timestamp(unit, None)), unit))
        }
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View => {
            let unit = TimeUnit::Microsecond;
            let ts = ScalarUDF::from(Timestamp::try_new(None, ansi_mode, false)?).call(vec![ts]);
            Ok((ts, unit))
        }
        x => Err(PlanError::invalid(format!(
            "invalid NTZ timestamp type: {x:?}"
        ))),
    }
}

fn convert_timezone(input: ScalarFunctionInput) -> PlanResult<Expr> {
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
    validate_convert_timezone_zone(&from_tz, input.function_context.schema)?;
    validate_convert_timezone_zone(&to_tz, input.function_context.schema)?;
    let (ts, _unit) = ntz_timestamp_and_unit(
        ts,
        &session_tz,
        input.function_context.schema,
        input.function_context.plan_config.ansi_mode,
    )?;
    let requires_scalar_evaluation =
        [&from_tz, &to_tz, &ts]
            .into_iter()
            .try_fold(false, |found, argument| {
                if found {
                    PlanResult::Ok(true)
                } else {
                    Ok(expr_contains_python_udf(argument)?
                        || expr_contains_spark_cast_to_variant(argument)?)
                }
            })?;

    if requires_scalar_evaluation {
        Ok(
            ScalarUDF::from(ConvertTz::new(true).with_null_short_circuit())
                .call(vec![from_tz, to_tz, ts]),
        )
    } else {
        convert_tz(from_tz, to_tz, ts, true, true)
    }
}

fn utc_ntz_timestamp_and_unit(
    ts: Expr,
    schema: &DFSchemaRef,
    session_tz: &Arc<str>,
    ansi_mode: bool,
) -> PlanResult<(Expr, TimeUnit)> {
    let (ts, unit) = match ts.get_type(schema)? {
        DataType::Timestamp(unit, Some(_)) => (ts, unit),
        DataType::Timestamp(unit, None) => {
            let ts = cast(ts, DataType::Timestamp(unit, Some(session_tz.clone())));
            (ts, unit)
        }
        DataType::Date32 | DataType::Date64 => {
            let unit = TimeUnit::Microsecond;
            let ts = cast(ts, DataType::Timestamp(unit, Some(session_tz.clone())));
            (ts, unit)
        }
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View => {
            let unit = TimeUnit::Microsecond;
            let ts = ScalarUDF::from(Timestamp::try_new(
                Some(session_tz.clone()),
                ansi_mode,
                false,
            )?)
            .call(vec![ts]);
            (ts, unit)
        }
        x => {
            return Err(PlanError::invalid(format!(
                "invalid UTC NTZ timestamp type: {x:?}"
            )));
        }
    };
    let ts = cast(ts, DataType::Timestamp(unit, None));
    Ok((ts, unit))
}

fn from_utc_timestamp(input: ScalarFunctionInput) -> PlanResult<Expr> {
    let session_tz = input.function_context.plan_config.session_timezone.clone();
    let (ts, to_tz) = input.arguments.two()?;
    let (ts, unit) = utc_ntz_timestamp_and_unit(
        ts,
        input.function_context.schema,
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

fn to_utc_timestamp(input: ScalarFunctionInput) -> PlanResult<Expr> {
    let session_tz = input.function_context.plan_config.session_timezone.clone();
    let (ts, from_tz) = input.arguments.two()?;
    let (ts, unit) = utc_ntz_timestamp_and_unit(
        ts,
        input.function_context.schema,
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

fn make_timestamp_ltz(args: Vec<Expr>, session_tz: &Arc<str>, is_try: bool) -> PlanResult<Expr> {
    let ntz_ts = if args.len() == 2 || args.len() == 6 {
        ScalarUDF::from(MakeTimestampNtz::new(is_try)).call(args)
    } else if args.len() == 3 || args.len() == 7 {
        let mut args = args;
        let from_tz = args
            .pop()
            .ok_or_else(|| PlanError::internal("missing timezone argument"))?;
        let ntz_ts = ScalarUDF::from(MakeTimestampNtz::new(is_try)).call(args);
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

fn make_timestamp_ntz(args: Vec<Expr>, is_try: bool) -> PlanResult<Expr> {
    if args.len() == 2 || args.len() == 6 {
        Ok(ScalarUDF::from(MakeTimestampNtz::new(is_try)).call(args))
    } else {
        Err(PlanError::invalid(format!(
            "{}make_timestamp_ntz requires 2 or 6 arguments, got {:?}",
            if is_try { "try_" } else { "" },
            args
        )))
    }
}

fn make_timestamp(input: ScalarFunctionInput, is_try: bool) -> PlanResult<Expr> {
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

pub(super) fn list_built_in_datetime_functions() -> Vec<(&'static str, ScalarFunction)> {
    vec![
        (
            "add_days",
            F::custom(|i| date_add_days(i, "add_days", false)),
        ),
        ("add_months", F::custom(add_months)),
        ("add_years", F::custom(add_years)),
        ("convert_timezone", F::custom(convert_timezone)),
        ("curdate", F::nullary(expr_fn::current_date)),
        ("current_date", F::nullary(expr_fn::current_date)),
        ("current_time", F::nullary(expr_fn::current_time)),
        (
            "current_timestamp",
            F::custom(current_timestamp_microseconds),
        ),
        ("current_timezone", F::custom(current_timezone)),
        ("date_add", F::custom(|i| dateadd(i, "date_add"))),
        ("date_diff", F::custom(|i| datediff(i, "date_diff"))),
        (
            "date_format",
            F::custom(|input| {
                let (value, format) = input.arguments.two()?;
                date_format(value, format, &input.function_context)
            }),
        ),
        ("date_from_unix_date", F::custom(date_from_unix_date)),
        ("date_part", F::custom(date_part)),
        (
            "date_sub",
            F::custom(|i| date_add_days(i, "date_sub", true)),
        ),
        ("date_trunc", F::custom(date_trunc)),
        ("dateadd", F::custom(|i| dateadd(i, "dateadd"))),
        ("datediff", F::custom(|i| datediff(i, "datediff"))),
        ("datepart", F::custom(date_part)),
        ("day", F::custom(|i| session_date_part(i, "day", "DAY"))),
        (
            "dayname",
            F::custom(|input| format_date_abbr(input, "dayname", "EEE")),
        ),
        (
            "dayofmonth",
            F::custom(|i| session_date_part(i, "dayofmonth", "DAY")),
        ),
        (
            "dayofweek",
            F::custom(|i| session_date_part(i, "dayofweek", "DOW")),
        ),
        (
            "dayofyear",
            F::custom(|i| session_date_part(i, "dayofyear", "DOY")),
        ),
        ("extract", F::custom(date_part)),
        ("from_unixtime", F::custom(from_unixtime)),
        ("from_utc_timestamp", F::custom(from_utc_timestamp)),
        ("hour", F::custom(|i| session_date_part(i, "hour", "HOUR"))),
        (
            "last_day",
            F::custom(|i| date_udf(i, ScalarUDF::from(LastDay::new()), false)),
        ),
        ("localtime", F::unknown("localtime")),
        (
            "localtimestamp",
            F::custom(current_localtimestamp_microseconds),
        ),
        ("make_date", F::ternary(make_date)),
        ("make_dt_interval", F::udf(SparkMakeDtInterval::new())),
        ("make_interval", F::udf(SparkMakeInterval::new())),
        ("make_time", F::custom(build_make_time)),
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
        ("make_ym_interval", F::custom(build_make_ym_interval)),
        (
            "minute",
            F::custom(|i| session_date_part(i, "minute", "MINUTE")),
        ),
        (
            "month",
            F::custom(|i| session_date_part(i, "month", "MONTH")),
        ),
        (
            "monthname",
            F::custom(|input| format_date_abbr(input, "monthname", "MMM")),
        ),
        ("months_between", F::custom(months_between)),
        ("next_day", F::custom(next_day)),
        ("now", F::custom(current_timestamp_microseconds)),
        (
            "quarter",
            F::custom(|i| session_date_part(i, "quarter", "QUARTER")),
        ),
        (
            "second",
            F::custom(|i| session_date_part(i, "second", "SECOND")),
        ),
        ("session_window", F::unknown("session_window")),
        ("time_bucket", F::unknown("time_bucket")),
        ("time_diff", F::custom(time_diff)),
        epoch_convert_entry(
            "time_from_micros",
            "\"INTEGRAL\"",
            DataType::is_integer,
            EpochConvertKind::TimeFromMicros,
        ),
        epoch_convert_entry(
            "time_from_millis",
            "\"INTEGRAL\"",
            DataType::is_integer,
            EpochConvertKind::TimeFromMillis,
        ),
        epoch_convert_entry(
            "time_from_seconds",
            "\"NUMERIC\"",
            DataType::is_numeric,
            EpochConvertKind::TimeFromSeconds,
        ),
        epoch_convert_entry(
            "time_to_micros",
            "\"TIME\"",
            is_time_type,
            EpochConvertKind::TimeToMicros,
        ),
        epoch_convert_entry(
            "time_to_millis",
            "\"TIME\"",
            is_time_type,
            EpochConvertKind::TimeToMillis,
        ),
        epoch_convert_entry(
            "time_to_seconds",
            "\"TIME\"",
            is_time_type,
            EpochConvertKind::TimeToSeconds,
        ),
        ("time_trunc", F::custom(time_trunc)),
        (
            "timestamp_add",
            F::custom(|i| timestampadd(i, "timestamp_add")),
        ),
        (
            "timestamp_diff",
            F::custom(|i| timestampdiff(i, "timestamp_diff")),
        ),
        epoch_convert_entry(
            "timestamp_micros",
            "\"INTEGRAL\"",
            DataType::is_integer,
            EpochConvertKind::TimestampMicros,
        ),
        epoch_convert_entry(
            "timestamp_millis",
            "\"INTEGRAL\"",
            DataType::is_integer,
            EpochConvertKind::TimestampMillis,
        ),
        ("timestamp_nanos", F::unknown("timestamp_nanos")),
        epoch_convert_entry(
            "timestamp_seconds",
            "\"NUMERIC\"",
            DataType::is_numeric,
            EpochConvertKind::TimestampSeconds,
        ),
        (
            "timestampadd",
            F::custom(|i| timestampadd(i, "timestampadd")),
        ),
        (
            "timestampdiff",
            F::custom(|i| timestampdiff(i, "timestampdiff")),
        ),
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
        ("unix_date", F::custom(unix_date)),
        epoch_convert_entry(
            "unix_micros",
            "\"TIMESTAMP\" or \"TIMESTAMP_NTZ\"",
            is_timestamp_type,
            EpochConvertKind::UnixMicros,
        ),
        epoch_convert_entry(
            "unix_millis",
            "\"TIMESTAMP\" or \"TIMESTAMP_NTZ\"",
            is_timestamp_type,
            EpochConvertKind::UnixMillis,
        ),
        ("unix_nanos", F::unknown("unix_nanos")),
        epoch_convert_entry(
            "unix_seconds",
            "\"TIMESTAMP\" or \"TIMESTAMP_NTZ\"",
            is_timestamp_type,
            EpochConvertKind::UnixSeconds,
        ),
        (
            "unix_timestamp",
            F::custom(|input| unix_timestamp_with_name(input, "unix_timestamp")),
        ),
        (
            "weekday",
            F::custom(|i| Ok((session_date_part(i, "weekday", "DOW")? + lit(5)) % lit(7))),
        ),
        (
            "weekofyear",
            F::custom(|i| session_date_part(i, "weekofyear", "WEEK")),
        ),
        ("window", F::custom(window)),
        ("window_time", F::custom(window_time)),
        ("year", F::custom(|i| session_date_part(i, "year", "YEAR"))),
        (
            "years",
            F::custom(|i| session_date_part(i, "years", "YEAR")),
        ),
    ]
}
