// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use datafusion::arrow::compute::can_cast_types;
use datafusion::arrow::datatypes::{DataType, Field, TimeUnit};
use datafusion_common::ScalarValue;
use datafusion_expr::expr::{self, Cast, Expr};
use datafusion_expr::{
    BinaryExpr, ExprSchemable, HigherOrderUDF, Operator, ScalarUDF, cast, lit, try_cast,
};
use datafusion_functions::core::expr_ext::FieldAccessor;
use datafusion_spark::function::datetime::make_dt_interval::SparkMakeDtInterval;
use datafusion_spark::function::datetime::make_interval::SparkMakeInterval;
use sail_common::datetime::calendar::MICROS_PER_DAY;
use sail_common::spec::SAIL_SPARK_INTERVAL_METADATA_KEY;
use sail_common::utils::string::SPARK_WHITESPACE_OR_ISO_CONTROL_CHARACTERS;
use sail_common_datafusion::data_type::{unpacked_values_nullable, unwrap_dictionary_and_ree};
use sail_common_datafusion::literal::LiteralValue;
use sail_common_datafusion::metadata::cast_with_type_metadata;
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
use sail_function::scalar::datetime::make_timestamp::{MakeDate, MakeTimestamp};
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
use sail_function::scalar::datetime::timestamp_cast::SparkCast;
use sail_function::scalar::datetime::timestamp_now::SparkClock;
use sail_function::scalar::datetime::unix_timestamp::UnixTimestamp;
use sail_function::scalar::datetime::window_buckets::WindowBuckets;
use sail_function::scalar::explode::{Explode, ExplodeKind};
use sail_function::scalar::string::btrim::BTrimFunc;
use sail_function::scalar::string::make_valid_utf8::MakeValidUtf8;
use sail_function::scalar::variant::variant_get::VariantGet;
use sail_python_udf::udf::expr_contains_python_udf;
use sail_sql_analyzer::literal::interval::IntervalValue;
use sail_sql_analyzer::parser::parse_interval;

use super::lambda::lambda_with_fresh_parameter;
use crate::error::{PlanError, PlanResult};
use crate::function::common::{
    FunctionContextInput, ScalarFunction, ScalarFunctionBuilder as F, ScalarFunctionInput,
    expr_contains_spark_cast_to_variant,
};
use crate::resolver::spark_interval_metadata_for_expression;

const TIMESTAMP_SEC_PRECISION: u8 = 16;
const MAX_OVERLAPPING_WINDOWS: i64 = 1_000_000;

fn canonical_ts_ltz() -> DataType {
    DataType::Timestamp(TimeUnit::Microsecond, Some(Arc::from("UTC")))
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

/// Emits a lossless cast to `target` while widening logical and physical nullability whenever
/// unpacking an encoded column (such as non-nullable-outer `RunEndEncoded` or `Dictionary` with
/// nullable values) or `force_nullable` requires a nullable output. Uses `Expr::TryCast` because
/// DataFusion's `Expr::Cast::to_field` always inherits the input expression's outer nullability.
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

fn annotate_interval_expr(
    expr: Expr,
    field: &Field,
    schema: &datafusion_common::DFSchemaRef,
) -> PlanResult<Expr> {
    if field
        .metadata()
        .contains_key(SAIL_SPARK_INTERVAL_METADATA_KEY)
    {
        return Ok(expr);
    }
    if let Some(meta) = spark_interval_metadata_for_expression(&expr, schema)? {
        let mut metadata = field.metadata().clone();
        metadata.insert(
            SAIL_SPARK_INTERVAL_METADATA_KEY.to_string(),
            meta.to_json()?,
        );
        let tagged = field.clone().with_metadata(metadata);
        return Ok(cast_with_type_metadata(expr, &tagged));
    }
    Ok(expr)
}

fn coerce_atomic_to_utf8(
    expr: Expr,
    field: &Field,
    schema: &datafusion_common::DFSchemaRef,
) -> PlanResult<Expr> {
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
    Ok(cast(expr, DataType::Utf8))
}

/// Coerces strings, dates, and wall-clock timestamps to `TIMESTAMP` (LTZ) using the session
/// time zone. When `preserve_unit` is true, existing LTZ units (`s`/`ms`/`us`/`ns`) are kept so
/// wide `Timestamp(s|ms)` values outside `±294,247` years do not overflow `Microsecond`.
fn coerce_timestamp_ltz(
    value: Expr,
    ctx: &FunctionContextInput,
    fn_name: &str,
    preserve_unit: bool,
    allow_variant: bool,
    allow_time: bool,
) -> PlanResult<Expr> {
    let zone = &ctx.plan_config.session_timezone;
    let (_, field) = value.to_field(ctx.schema)?;
    if allow_variant && is_variant_storage_field(field.as_ref()) {
        return Ok(variant_extract(value, "timestamp", zone, false));
    }
    let dt = field.data_type();
    let raw = unwrap_dictionary_and_ree(dt);
    match raw {
        DataType::Timestamp(unit, Some(tz)) => {
            if preserve_unit
                || (*unit == TimeUnit::Microsecond && dt == raw && tz.as_ref() == "UTC")
            {
                Ok(value)
            } else {
                Ok(cast(unpack_if_wrapped(value, dt, raw), canonical_ts_ltz()))
            }
        }
        DataType::Timestamp(unit, None) => {
            let target = if preserve_unit {
                DataType::Timestamp(*unit, Some(Arc::from("UTC")))
            } else {
                canonical_ts_ltz()
            };
            Ok(cast(unpack_if_wrapped(value, dt, raw), target))
        }
        DataType::Date32 | DataType::Date64 => Ok(cast(value, canonical_ts_ltz())),
        DataType::Time32(_) | DataType::Time64(_) if allow_time => Ok(value),
        DataType::Null => Ok(cast(value, canonical_ts_ltz())),
        ty if ty.is_string() => Ok(cast(value, canonical_ts_ltz())),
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
    if raw.is_string()
        || matches!(raw, DataType::Timestamp(_, _))
        || (matches!(raw, DataType::Date64) && !preserve_date64)
    {
        Ok(cast(value, DataType::Date32))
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
        DataType::Null | DataType::Timestamp(_, _) => {
            Ok(cast(value, DataType::Time64(TimeUnit::Microsecond)))
        }
        ty if ty.is_string() => Ok(cast(value, DataType::Time64(TimeUnit::Microsecond))),
        _ => Err(PlanError::AnalysisError(format!(
            "[DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE] `{fn_name}` requires TIME type, got {dt}"
        ))),
    }
}

fn coerce_datetime_format(
    fn_name: &str,
    format: Expr,
    ctx: &FunctionContextInput,
    allow_atomic_cast: bool,
) -> PlanResult<Expr> {
    let tz = &ctx.plan_config.session_timezone;
    let (_, field) = format.to_field(ctx.schema)?;
    if is_variant_storage_field(field.as_ref()) {
        return Ok(variant_extract(format, "string", tz, false));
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

fn coerce_timezone_arg(
    expr: Expr,
    fn_name: &str,
    ctx: &FunctionContextInput,
    allow_cast: bool,
) -> PlanResult<Expr> {
    let tz = &ctx.plan_config.session_timezone;
    let (_, field) = expr.to_field(ctx.schema)?;
    if is_variant_storage_field(field.as_ref()) {
        return Ok(variant_extract(expr, "string", tz, false));
    }
    let dt = field.data_type();
    let raw = unwrap_dictionary_and_ree(dt);
    if raw.is_string() || raw.is_null() {
        Ok(expr)
    } else if allow_cast && !raw.is_nested() && can_cast_types(raw, &DataType::Utf8) {
        Ok(cast(unpack_if_wrapped(expr, dt, raw), DataType::Utf8))
    } else {
        Err(PlanError::AnalysisError(format!(
            "[DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE] `{fn_name}` requires STRING time zone type, got {dt}"
        )))
    }
}

enum IntCoercion {
    /// Spark `ExpectsInputTypes(..., TypeCollection(Int, Short, Byte))`: rejects `Int64`,
    /// `UInt32+`, `Float*`, and `Decimal*` at analysis.
    ExpectsInt32,
    /// Spark `ImplicitCastInputTypes(..., IntegerType)` (`make_date`, `make_time`,
    /// `make_timestamp*`, `make_ym_interval`, `add_months`).
    ImplicitInt32,
    /// Spark `ImplicitCastInputTypes(..., LongType)` (`timestampadd`).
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
                    try_cast(expr, target_dt)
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
            try_cast(expr, target_dt)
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
// Timezone functions
// ---------------------------------------------------------------------------

fn current_timezone(input: ScalarFunctionInput) -> PlanResult<Expr> {
    input.arguments.zero()?;
    Ok(ScalarUDF::from(SparkClock::current_timezone()).call(vec![]))
}

fn convert_timezone(input: ScalarFunctionInput) -> PlanResult<Expr> {
    let ctx = &input.function_context;
    let session_tz = Arc::clone(&ctx.plan_config.session_timezone);
    let args = input.arguments;
    let (from_tz, to_tz, ts) = match args.len() {
        3 => {
            let (from_tz, to_tz, ts) = args.three()?;
            (
                coerce_timezone_arg(from_tz, "convert_timezone", ctx, true)?,
                coerce_timezone_arg(to_tz, "convert_timezone", ctx, true)?,
                ts,
            )
        }
        2 => {
            let (to_tz, ts) = args.two()?;
            (
                ScalarUDF::from(SparkClock::current_timezone()).call(vec![]),
                coerce_timezone_arg(to_tz, "convert_timezone", ctx, true)?,
                ts,
            )
        }
        _ => {
            return Err(PlanError::invalid(format!(
                "convert_timezone takes 2 or 3 arguments, got {args:?}"
            )));
        }
    };
    let (_, field) = ts.to_field(ctx.schema)?;
    let ts = if is_variant_storage_field(field.as_ref()) {
        variant_extract(ts, "timestamp_ntz", &session_tz, false)
    } else {
        let dt = field.data_type();
        let raw = unwrap_dictionary_and_ree(dt);
        match raw {
            DataType::Timestamp(unit, Some(_)) => cast(
                unpack_if_wrapped(ts, dt, raw),
                DataType::Timestamp(*unit, None),
            ),
            DataType::Timestamp(_, None) => ts,
            DataType::Date32 | DataType::Date64 | DataType::Null => {
                cast(ts, DataType::Timestamp(TimeUnit::Microsecond, None))
            }
            ty if ty.is_string() => cast(ts, DataType::Timestamp(TimeUnit::Microsecond, None)),
            x => {
                return Err(PlanError::AnalysisError(format!(
                    "[DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE] invalid NTZ timestamp type: {x:?}"
                )));
            }
        }
    };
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
        Ok(ScalarUDF::from(ConvertTz::new()).call(vec![from_tz, to_tz, ts]))
    } else {
        let arguments = [from_tz, to_tz, ts]
            .into_iter()
            .map(|argument| lambda_with_fresh_parameter(argument, "_convert_tz"))
            .collect::<PlanResult<Vec<_>>>()?;
        Ok(Expr::HigherOrderFunction(expr::HigherOrderFunction::new(
            Arc::new(HigherOrderUDF::new_from_impl(ConvertTzLazy::new(
                ConvertTz::new(),
            ))),
            arguments,
        )))
    }
}

fn utc_timestamp_convert(input: ScalarFunctionInput, from_utc: bool) -> PlanResult<Expr> {
    let fn_name = if from_utc {
        "from_utc_timestamp"
    } else {
        "to_utc_timestamp"
    };
    let ctx = &input.function_context;
    let (ts, tz_arg) = input.arguments.two()?;
    let tz_arg = coerce_timezone_arg(tz_arg, fn_name, ctx, true)?;
    let ts = coerce_timestamp_ltz(ts, ctx, fn_name, true, true, false)?;
    let args = if from_utc {
        vec![lit("UTC"), tz_arg, ts]
    } else {
        vec![tz_arg, lit("UTC"), ts]
    };
    Ok(ScalarUDF::from(ConvertTz::new_with_ltz_output()).call(args))
}

// ---------------------------------------------------------------------------
// Parsing and formatting functions
// ---------------------------------------------------------------------------

pub(super) fn date_format(
    value: Expr,
    format: Expr,
    ctx: &FunctionContextInput,
) -> PlanResult<Expr> {
    let format = coerce_datetime_format("date_format", format, ctx, true)?;
    let value = coerce_timestamp_ltz(value, ctx, "date_format", true, true, true)?;
    Ok(ScalarUDF::from(DateFormat::new(Arc::clone(
        &ctx.plan_config.session_timezone,
    )))
    .call(vec![value, format]))
}

/// Returns `Some(fmt_nullable)` when the first argument to a 2-argument formatted temporal parser
/// (`to_date`, `to_timestamp*`, `unix_timestamp`, `to_unix_timestamp`) is already a typed `DATE`
/// or `TIMESTAMP` or `NULL`, so the unused `format` expression can be pruned without evaluating it
/// (preserving Spark's `NullIntolerant` schema nullability).
fn ignored_format_nullability(
    arg1: &Expr,
    format: &Expr,
    schema: &datafusion_common::DFSchemaRef,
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

fn date_with_try(input: ScalarFunctionInput, is_try: bool) -> PlanResult<Expr> {
    let fn_name = if is_try { "try_to_date" } else { "to_date" };
    let ctx = &input.function_context;
    let tz = Arc::clone(&ctx.plan_config.session_timezone);
    let coerce_arg1 = |arg1: Expr| -> PlanResult<Expr> {
        let (_, field1) = arg1.to_field(ctx.schema)?;
        if is_variant_storage_field(field1.as_ref()) {
            return Ok(variant_extract(arg1, "string", &tz, false));
        }
        let raw1 = unwrap_dictionary_and_ree(field1.data_type());
        if raw1.is_nested() {
            return Err(PlanError::AnalysisError(format!(
                "[DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE] `{fn_name}` does not support {}",
                field1.data_type()
            )));
        }
        if matches!(
            raw1,
            DataType::Date32 | DataType::Date64 | DataType::Timestamp(_, _) | DataType::Null
        ) || raw1.is_string()
        {
            Ok(arg1)
        } else {
            coerce_atomic_to_utf8(arg1, field1.as_ref(), ctx.schema)
        }
    };
    match input.arguments.len() {
        1 => {
            let arg1 = coerce_arg1(input.arguments.one()?)?;
            if is_try {
                // Spark `TryToDate` -> `ParseToDate(left, None, ansiEnabled = false)` ->
                // `Cast(left, DateType, tz, EvalMode.LEGACY)`.
                let (_, field1) = arg1.to_field(ctx.schema)?;
                let target_field = Arc::new(Field::new(fn_name, DataType::Date32, true));
                Ok(ScalarUDF::from(SparkCast::for_cast(
                    field1.as_ref(),
                    target_field,
                    Some(&arg1),
                    Some(tz),
                    false,
                    false,
                ))
                .call(vec![arg1]))
            } else {
                Ok(cast(arg1, DataType::Date32))
            }
        }
        2 => {
            let (arg1, format) = input.arguments.two()?;
            let arg1 = coerce_arg1(arg1)?;
            let format = coerce_datetime_format(fn_name, format, ctx, true)?;
            let format = match ignored_format_nullability(&arg1, &format, ctx.schema)? {
                Some(true) => lit(ScalarValue::Utf8(None)),
                Some(false) => lit(""),
                None => format,
            };
            let udf = ScalarUDF::from(Date::from_parts(
                is_try,
                Some(Arc::clone(&tz)),
                ctx.plan_config.ansi_mode,
            ));
            Ok(udf.call(vec![arg1, format]))
        }
        _ => Err(PlanError::invalid(format!(
            "{fn_name} requires 1 or 2 arguments"
        ))),
    }
}

fn timestamp_with_try(
    input: ScalarFunctionInput,
    timestamp_ntz: bool,
    is_try: bool,
) -> PlanResult<Expr> {
    let is_ltz = !timestamp_ntz;
    let fn_name = match (is_try, timestamp_ntz) {
        (false, false) => "to_timestamp",
        (false, true) => "to_timestamp_ntz",
        (true, _) => "try_to_timestamp",
    };
    let ctx = &input.function_context;
    let tz = Arc::clone(&ctx.plan_config.session_timezone);
    let num_args = input.arguments.len();
    let coerce_arg1 = |arg1: Expr| -> PlanResult<Expr> {
        let (_, field1) = arg1.to_field(ctx.schema)?;
        if is_variant_storage_field(field1.as_ref()) {
            return Ok(variant_extract(arg1, "string", &tz, false));
        }
        let raw1 = unwrap_dictionary_and_ree(field1.data_type());
        if raw1.is_nested() {
            return Err(PlanError::AnalysisError(format!(
                "[DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE] `{fn_name}` does not support {}",
                field1.data_type()
            )));
        }
        if matches!(
            raw1,
            DataType::Date32 | DataType::Date64 | DataType::Timestamp(_, _) | DataType::Null
        ) || raw1.is_string()
            || (num_args == 1 && is_ltz && raw1.is_numeric())
        {
            Ok(arg1)
        } else {
            coerce_atomic_to_utf8(arg1, field1.as_ref(), ctx.schema)
        }
    };
    match num_args {
        1 => {
            let arg1 = coerce_arg1(input.arguments.one()?)?;
            let target_dt =
                DataType::Timestamp(TimeUnit::Microsecond, is_ltz.then(|| Arc::from("UTC")));
            if is_try {
                // Spark `TryToTimestamp` -> `ParseToTimestamp(left, None, target, failOnError = false)`
                // -> `Cast(left, target, tz, EvalMode.LEGACY)`.
                let (_, field1) = arg1.to_field(ctx.schema)?;
                let target_field = Arc::new(Field::new(fn_name, target_dt, true));
                Ok(ScalarUDF::from(SparkCast::for_cast(
                    field1.as_ref(),
                    target_field,
                    Some(&arg1),
                    Some(tz),
                    false,
                    false,
                ))
                .call(vec![arg1]))
            } else {
                Ok(cast(arg1, target_dt))
            }
        }
        2 => {
            let (arg1, format) = input.arguments.two()?;
            let arg1 = coerce_arg1(arg1)?;
            let format = coerce_datetime_format(fn_name, format, ctx, true)?;
            let format = match ignored_format_nullability(&arg1, &format, ctx.schema)? {
                Some(true) => lit(ScalarValue::Utf8(None)),
                Some(false) => lit(""),
                None => format,
            };
            let udf = ScalarUDF::from(
                Timestamp::try_new(Some(Arc::clone(&tz)), ctx.plan_config.ansi_mode, is_try)?
                    .with_is_ltz(is_ltz),
            );
            Ok(udf.call(vec![arg1, format]))
        }
        _ => Err(PlanError::invalid(format!(
            "{fn_name} requires 1 or 2 arguments"
        ))),
    }
}

fn time_with_try(input: ScalarFunctionInput, is_try: bool) -> PlanResult<Expr> {
    let fn_name = if is_try { "try_to_time" } else { "to_time" };
    let ctx = &input.function_context;
    let tz = Arc::clone(&ctx.plan_config.session_timezone);
    let coerce_str = |expr: Expr, ordinal: &str| -> PlanResult<Expr> {
        let (_, field) = expr.to_field(ctx.schema)?;
        if is_variant_storage_field(field.as_ref()) {
            return Ok(variant_extract(expr, "string", &tz, false));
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

fn unix_timestamp_with_name(input: ScalarFunctionInput, fn_name: &str) -> PlanResult<Expr> {
    let ctx = &input.function_context;
    let tz = Arc::clone(&ctx.plan_config.session_timezone);
    let ansi_mode = ctx.plan_config.ansi_mode;
    let coerce_arg1 = |expr: Expr| -> PlanResult<Expr> {
        let (_, field) = expr.to_field(ctx.schema)?;
        if is_variant_storage_field(field.as_ref()) {
            return Ok(variant_extract(expr, "string", &tz, false));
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
        0 => Ok(
            ScalarUDF::from(EpochConvert::new(EpochConvertKind::UnixSeconds)).call(vec![
                ScalarUDF::from(SparkClock::current_timestamp(TimeUnit::Second)).call(vec![]),
            ]),
        ),
        1 => {
            let arg1 = coerce_arg1(input.arguments.one()?)?;
            Ok(ScalarUDF::from(UnixTimestamp::new(tz, ansi_mode)).call(vec![arg1]))
        }
        2 => {
            let (expr, format) = input.arguments.two()?;
            let arg1 = coerce_arg1(expr)?;
            let format = coerce_datetime_format(fn_name, format, ctx, false)?;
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

fn from_unixtime(input: ScalarFunctionInput) -> PlanResult<Expr> {
    let ctx = &input.function_context;
    let tz = Arc::clone(&ctx.plan_config.session_timezone);
    let ansi_mode = ctx.plan_config.ansi_mode;
    let (sec, format) = match input.arguments.len() {
        1 => (input.arguments.one()?, lit("yyyy-MM-dd HH:mm:ss")),
        2 => {
            let (sec, raw_format) = input.arguments.two()?;
            let format = coerce_datetime_format("from_unixtime", raw_format, ctx, true)?;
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
        variant_extract(sec, "bigint", &tz, !ansi_mode)
    } else {
        let dt = sec_field.data_type();
        let raw = unwrap_dictionary_and_ree(dt);
        if raw.is_null() {
            sec
        } else if raw.is_string() {
            let unpacked = unpack_if_wrapped(sec, dt, raw);
            if ansi_mode {
                cast(spark_trim_control_and_whitespace(unpacked), DataType::Int64)
            } else {
                unpacked
            }
        } else if raw.is_numeric() {
            let unpacked = unpack_if_wrapped(sec, dt, raw);
            if raw == &DataType::Int64 {
                unpacked
            } else if ansi_mode {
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

// ---------------------------------------------------------------------------
// Epoch and current-clock functions
// ---------------------------------------------------------------------------

fn validate_timestamp_precision(input: &ScalarFunctionInput) -> PlanResult<()> {
    match input.arguments.as_slice() {
        [] => Ok(()),
        [precision] => {
            let invalid =
                || PlanError::invalid("timestamp precision must be a constant integer from 6 to 9");
            if precision.is_volatile() || !precision.column_refs().is_empty() {
                return Err(invalid());
            }
            let value = input
                .function_context
                .evaluate_constant(precision.clone())
                .map_err(|_| invalid())?;
            match LiteralValue(&value).try_to_i32().map_err(|_| invalid())? {
                6 => Ok(()),
                7..=9 => Err(PlanError::todo("nanosecond timestamp precision")),
                _ => Err(invalid()),
            }
        }
        _ => Err(PlanError::invalid(
            "expected zero arguments or a timestamp precision",
        )),
    }
}

fn validate_time_precision(fn_name: &str, input: &ScalarFunctionInput) -> PlanResult<u8> {
    match input.arguments.as_slice() {
        [] => Ok(6),
        [precision] => {
            if precision.is_volatile() || !precision.column_refs().is_empty() {
                return Err(PlanError::invalid(format!(
                    "[DATATYPE_MISMATCH.NON_FOLDABLE_INPUT] `{fn_name}` precision must be a foldable integer expression"
                )));
            }
            let dt = precision.get_type(input.function_context.schema)?;
            let raw = unwrap_dictionary_and_ree(&dt);
            let value = input
                .function_context
                .evaluate_constant(precision.clone())
                .map_err(|_| {
                    PlanError::invalid(format!(
                        "[DATATYPE_MISMATCH.NON_FOLDABLE_INPUT] `{fn_name}` precision must be a constant integer expression"
                    ))
                })?;
            if value.is_null() {
                return Err(PlanError::invalid(
                    "[DATATYPE_MISMATCH.UNEXPECTED_NULL] The `precision` must not be null.",
                ));
            }
            if !raw.is_integer() {
                return Err(PlanError::invalid(format!(
                    "[DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE] Cannot resolve `{fn_name}` due to data type mismatch: The first parameter requires the \"INT\" type, however got \"{dt}\"."
                )));
            }
            let p = LiteralValue(&value).try_to_i64().map_err(|_| {
                PlanError::invalid(format!(
                    "[DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE] `{fn_name}` precision must be an integer"
                ))
            })?;
            if !(0..=9).contains(&p) {
                return Err(PlanError::invalid(format!(
                    "[DATATYPE_MISMATCH.VALUE_OUT_OF_RANGE] The `precision` must be between [0, 9], but got {p}."
                )));
            }
            Ok(p as u8)
        }
        other => Err(PlanError::invalid(format!(
            "`{fn_name}` expects 0 or 1 arguments, got {}",
            other.len()
        ))),
    }
}

fn current_date(input: ScalarFunctionInput) -> PlanResult<Expr> {
    input.arguments.zero()?;
    Ok(ScalarUDF::from(SparkClock::current_date(
        Arc::clone(&input.function_context.plan_config.session_timezone),
        0,
    ))
    .call(vec![]))
}

fn current_time_with_name(input: ScalarFunctionInput, fn_name: &str) -> PlanResult<Expr> {
    let precision = validate_time_precision(fn_name, &input)?;
    let timezone = Arc::clone(&input.function_context.plan_config.session_timezone);
    Ok(ScalarUDF::from(SparkClock::current_time(timezone, precision)).call(vec![]))
}

fn current_timestamp(input: ScalarFunctionInput, is_local: bool) -> PlanResult<Expr> {
    validate_timestamp_precision(&input)?;
    let tz = Arc::clone(&input.function_context.plan_config.session_timezone);
    let udf = if is_local {
        ScalarUDF::from(SparkClock::local_timestamp(tz, 6))
    } else {
        ScalarUDF::from(SparkClock::current_timestamp(TimeUnit::Microsecond))
    };
    Ok(udf.call(vec![]))
}

fn date_from_unix_date(input: ScalarFunctionInput) -> PlanResult<Expr> {
    let arg = input.arguments.one()?;
    let ctx = &input.function_context;
    let ansi_mode = ctx.plan_config.ansi_mode;
    let tz = &ctx.plan_config.session_timezone;
    let (_, field) = arg.to_field(ctx.schema)?;
    let as_i32 = if is_variant_storage_field(field.as_ref()) {
        variant_extract(arg, "int", tz, !ansi_mode)
    } else {
        let dt = field.data_type();
        let raw = unwrap_dictionary_and_ree(dt);
        if raw.is_null() {
            cast(arg, DataType::Int32)
        } else if raw.is_string() {
            let unpacked = unpack_if_wrapped(arg, dt, raw);
            if ansi_mode {
                cast(spark_trim_control_and_whitespace(unpacked), DataType::Int32)
            } else {
                ScalarUDF::from(CastStringToInt32::new()).call(vec![unpacked])
            }
        } else if raw.is_numeric() {
            let unpacked = unpack_if_wrapped(arg, dt, raw);
            if raw == &DataType::Int32 {
                unpacked
            } else if ansi_mode {
                cast(unpacked, DataType::Int32)
            } else {
                try_cast(unpacked, DataType::Int32)
            }
        } else {
            return Err(PlanError::AnalysisError(format!(
                "[DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE] Cannot resolve `date_from_unix_date` due to data type mismatch: The first parameter requires the \"INT\" type, however got \"{dt}\"."
            )));
        }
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
        // Spark implicitly coerces both `STRING` and `DATE` (`00:00:00` in `session_timezone`,
        // e.g. `America/Sao_Paulo` midnight DST jump -> `HOUR = 1`) to `TIMESTAMP_LTZ`.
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
    let part = coerce_datetime_format("date_trunc", part, ctx, false)?;
    let ts_dt = timestamp.get_type(ctx.schema)?;
    let timestamp = match unwrap_dictionary_and_ree(&ts_dt) {
        // Spark `TruncTimestamp`: `AnyTimestampNanoType` keeps NTZ wall-clock semantics
        // (downscaled to microsecond NTZ by `DateTrunc`), whereas microsecond `TIMESTAMP_NTZ`
        // coerces to session-zone `TIMESTAMP` (LTZ).
        DataType::Timestamp(TimeUnit::Nanosecond, None) => timestamp,
        DataType::Timestamp(TimeUnit::Nanosecond, Some(_)) => {
            coerce_timestamp_ltz(timestamp, ctx, "date_trunc", false, true, false)?
        }
        _ => coerce_timestamp_ltz(timestamp, ctx, "date_trunc", true, true, false)?,
    };
    Ok(ScalarUDF::from(DateTrunc::new().with_timezone(Some(tz))).call(vec![part, timestamp]))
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

fn format_date_abbr(input: ScalarFunctionInput, fn_name: &str, pattern: &str) -> PlanResult<Expr> {
    let value = input.arguments.one()?;
    let ctx = &input.function_context;
    let value = coerce_date_param(value, ctx, fn_name, 1)?;
    Ok(ScalarUDF::from(DateFormat::new(Arc::clone(
        &ctx.plan_config.session_timezone,
    )))
    .call(vec![value, lit(pattern)]))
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

// ---------------------------------------------------------------------------
// Constructor functions
// ---------------------------------------------------------------------------

fn validate_make_tz_arg(
    expr: Expr,
    ctx: &FunctionContextInput,
    fn_name: &str,
    param_idx: usize,
    allow_atomic_cast: bool,
) -> PlanResult<Expr> {
    let dt = expr.get_type(ctx.schema)?;
    match unwrap_dictionary_and_ree(&dt) {
        DataType::Null => Ok(cast(expr, DataType::Utf8)),
        leaf if leaf.is_string() => Ok(expr),
        DataType::Boolean
        | DataType::Date32
        | DataType::Date64
        | DataType::Time32(_)
        | DataType::Time64(_)
        | DataType::Timestamp(_, _)
            if allow_atomic_cast =>
        {
            Ok(cast(expr, DataType::Utf8))
        }
        leaf if allow_atomic_cast && leaf.is_numeric() => Ok(cast(expr, DataType::Utf8)),
        _ => Err(PlanError::AnalysisError(format!(
            "[DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE] Cannot resolve `{fn_name}` due to data type mismatch: parameter {param_idx} requires the \"STRING\" type, however got \"{dt}\"."
        ))),
    }
}

fn coerce_timestamp_components(
    args: Vec<Expr>,
    ctx: &FunctionContextInput,
    fn_name: &str,
) -> PlanResult<Vec<Expr>> {
    args.into_iter()
        .enumerate()
        .map(|(idx, expr)| match idx {
            0..=4 => coerce_spark_int(expr, ctx, fn_name, idx + 1, IntCoercion::ImplicitInt32),
            5 => {
                coerce_ansi_store_assign_decimal_sec(expr, TIMESTAMP_SEC_PRECISION, ctx, fn_name, 6)
            }
            6 => validate_make_tz_arg(expr, ctx, fn_name, 7, true),
            _ => Err(PlanError::invalid(format!(
                "`{fn_name}` got unexpected argument count"
            ))),
        })
        .collect()
}

fn coerce_date_time_args(
    args: Vec<Expr>,
    ctx: &FunctionContextInput,
    fn_name: &str,
) -> PlanResult<Vec<Expr>> {
    let mut iter = args.into_iter();
    let Some(date_arg) = iter.next() else {
        return Err(PlanError::invalid(format!(
            "`{fn_name}` requires at least 1 argument"
        )));
    };
    let date_dt = date_arg.get_type(ctx.schema)?;
    let date_coerced = match unwrap_dictionary_and_ree(&date_dt) {
        DataType::Null => cast(date_arg, DataType::Date32),
        DataType::Date32 | DataType::Date64 => date_arg,
        _ => {
            return Err(PlanError::AnalysisError(format!(
                "[DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE] Cannot resolve `{fn_name}` due to data type mismatch: parameter 1 requires the \"DATE\" type, however got \"{date_dt}\"."
            )));
        }
    };
    let mut out = vec![date_coerced];
    if let Some(time_arg) = iter.next() {
        let time_dt = time_arg.get_type(ctx.schema)?;
        let time_coerced = match unwrap_dictionary_and_ree(&time_dt) {
            DataType::Null => cast(time_arg, DataType::Time64(TimeUnit::Microsecond)),
            DataType::Time32(TimeUnit::Second | TimeUnit::Millisecond)
            | DataType::Time64(TimeUnit::Microsecond | TimeUnit::Nanosecond) => time_arg,
            _ => {
                return Err(PlanError::AnalysisError(format!(
                    "[DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE] Cannot resolve `{fn_name}` due to data type mismatch: parameter 2 requires the \"TIME\" type, however got \"{time_dt}\"."
                )));
            }
        };
        out.push(time_coerced);
    }
    if let Some(tz_arg) = iter.next() {
        out.push(validate_make_tz_arg(tz_arg, ctx, fn_name, 3, false)?);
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
        .map(|(i, arg)| coerce_spark_int(arg, ctx, "make_date", i + 1, IntCoercion::ImplicitInt32))
        .collect::<PlanResult<Vec<_>>>()?;
    Ok(ScalarUDF::from(MakeDate::new(ctx.plan_config.ansi_mode)).call(coerced))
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

enum MakeTimestampVariant {
    Default,
    Ltz,
    Ntz,
}

fn build_make_timestamp_variant(
    input: ScalarFunctionInput,
    variant: MakeTimestampVariant,
    is_try: bool,
) -> PlanResult<Expr> {
    let ctx = &input.function_context;
    let fn_name = match (&variant, is_try) {
        (MakeTimestampVariant::Default, false) => "make_timestamp",
        (MakeTimestampVariant::Default, true) => "try_make_timestamp",
        (MakeTimestampVariant::Ltz, false) => "make_timestamp_ltz",
        (MakeTimestampVariant::Ltz, true) => "try_make_timestamp_ltz",
        (MakeTimestampVariant::Ntz, false) => "make_timestamp_ntz",
        (MakeTimestampVariant::Ntz, true) => "try_make_timestamp_ntz",
    };
    let ansi_mode = ctx.plan_config.ansi_mode;
    let session_tz = &ctx.plan_config.session_timezone;
    let n = input.arguments.len();

    let (coerced, is_ltz, default_tz) = match variant {
        MakeTimestampVariant::Default => match n {
            // 1/2/3-arg `MakeTimestampFromDateTime` ALWAYS returns `TIMESTAMP_LTZ`, even when
            // `spark.sql.timestampType = TIMESTAMP_NTZ` (`datetimeExpressions.scala:4388`).
            1 | 2 => (
                coerce_date_time_args(input.arguments, ctx, fn_name)?,
                true,
                Some(Arc::clone(session_tz)),
            ),
            3 => (
                coerce_date_time_args(input.arguments, ctx, fn_name)?,
                true,
                None,
            ),
            6 | 7 => {
                let is_ltz = !ctx.plan_config.is_timestamp_ntz();
                let tz = (is_ltz && n == 6).then(|| Arc::clone(session_tz));
                (
                    coerce_timestamp_components(input.arguments, ctx, fn_name)?,
                    is_ltz,
                    tz,
                )
            }
            _ => {
                return Err(PlanError::invalid(format!(
                    "`{fn_name}` expects 1, 2, 3, 6, or 7 arguments, got {n}"
                )));
            }
        },
        MakeTimestampVariant::Ltz => match n {
            2 => (
                coerce_date_time_args(input.arguments, ctx, fn_name)?,
                true,
                Some(Arc::clone(session_tz)),
            ),
            3 => (
                coerce_date_time_args(input.arguments, ctx, fn_name)?,
                true,
                None,
            ),
            6 => (
                coerce_timestamp_components(input.arguments, ctx, fn_name)?,
                true,
                Some(Arc::clone(session_tz)),
            ),
            7 => (
                coerce_timestamp_components(input.arguments, ctx, fn_name)?,
                true,
                None,
            ),
            _ => {
                return Err(PlanError::invalid(format!(
                    "`{fn_name}` expects 2, 3, 6, or 7 arguments, got {n}"
                )));
            }
        },
        MakeTimestampVariant::Ntz => match n {
            2 => (
                coerce_date_time_args(input.arguments, ctx, fn_name)?,
                false,
                None,
            ),
            6 => (
                coerce_timestamp_components(input.arguments, ctx, fn_name)?,
                false,
                None,
            ),
            _ => {
                return Err(PlanError::invalid(format!(
                    "`{fn_name}` requires 2 or 6 arguments, got {n}"
                )));
            }
        },
    };
    Ok(ScalarUDF::from(MakeTimestamp::new(default_tz, is_ltz, ansi_mode, is_try)).call(coerced))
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

// ---------------------------------------------------------------------------
// Arithmetic and window functions
// ---------------------------------------------------------------------------

fn is_valid_timestamp_unit_keyword(raw: &str, allow_dayofyear: bool) -> bool {
    let upper = raw.trim().to_ascii_uppercase();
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
    ctx: &FunctionContextInput,
    fn_name: &str,
    allow_dayofyear: bool,
) -> PlanResult<Expr> {
    let upper_fn = fn_name.to_ascii_uppercase();
    if let Expr::Column(col) = &unit
        && col.relation.is_none()
    {
        if is_valid_timestamp_unit_keyword(col.name(), allow_dayofyear) {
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
            let tz = (!ctx.plan_config.is_timestamp_ntz()).then(|| Arc::from("UTC"));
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
    let end_is_ltz = end_tz.is_some();
    let end_micros = if *end_unit == TimeUnit::Microsecond
        && (!end_is_ltz || end_tz.as_deref() == Some("UTC"))
        && end_field.data_type() == unwrap_dictionary_and_ree(end_field.data_type())
    {
        end_expr
    } else {
        cast(
            end_expr,
            DataType::Timestamp(TimeUnit::Microsecond, end_is_ltz.then(|| Arc::from("UTC"))),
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
        DataType::Null => Ok(cast(
            time,
            DataType::Timestamp(
                TimeUnit::Microsecond,
                (!ctx.plan_config.is_timestamp_ntz()).then(|| Arc::from("UTC")),
            ),
        )),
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
// Function registry
// ---------------------------------------------------------------------------

pub(super) fn list_built_in_datetime_functions() -> Vec<(&'static str, ScalarFunction)> {
    vec![
        (
            "add_days",
            F::custom(|i| date_add_days(i, "add_days", false)),
        ),
        ("add_months", F::custom(add_months)),
        ("add_years", F::custom(add_years)),
        ("convert_timezone", F::custom(convert_timezone)),
        ("curdate", F::custom(current_date)),
        ("current_date", F::custom(current_date)),
        (
            "current_time",
            F::custom(|i| current_time_with_name(i, "current_time")),
        ),
        (
            "current_timestamp",
            F::custom(|i| current_timestamp(i, false)),
        ),
        ("current_timezone", F::custom(current_timezone)),
        ("date_add", F::custom(|i| dateadd(i, "date_add"))),
        ("date_diff", F::custom(|i| datediff(i, "date_diff"))),
        (
            "date_format",
            F::custom(|i| {
                let (v, f) = i.arguments.two()?;
                date_format(v, f, &i.function_context)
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
            F::custom(|i| format_date_abbr(i, "dayname", "EEE")),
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
        (
            "from_utc_timestamp",
            F::custom(|i| utc_timestamp_convert(i, true)),
        ),
        ("hour", F::custom(|i| session_date_part(i, "hour", "HOUR"))),
        (
            "last_day",
            F::custom(|i| date_udf(i, ScalarUDF::from(LastDay::new()), false)),
        ),
        (
            "localtime",
            F::custom(|i| current_time_with_name(i, "localtime")),
        ),
        ("localtimestamp", F::custom(|i| current_timestamp(i, true))),
        ("make_date", F::custom(build_make_date)),
        ("make_dt_interval", F::udf(SparkMakeDtInterval::new())),
        ("make_interval", F::udf(SparkMakeInterval::new())),
        ("make_time", F::custom(build_make_time)),
        (
            "make_timestamp",
            F::custom(|i| build_make_timestamp_variant(i, MakeTimestampVariant::Default, false)),
        ),
        (
            "make_timestamp_ltz",
            F::custom(|i| build_make_timestamp_variant(i, MakeTimestampVariant::Ltz, false)),
        ),
        (
            "make_timestamp_ntz",
            F::custom(|i| build_make_timestamp_variant(i, MakeTimestampVariant::Ntz, false)),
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
            F::custom(|i| format_date_abbr(i, "monthname", "MMM")),
        ),
        ("months_between", F::custom(months_between)),
        (
            "next_day",
            F::custom(|i| {
                let udf = ScalarUDF::from(NextDay::new(i.function_context.plan_config.ansi_mode));
                date_udf(i, udf, false)
            }),
        ),
        ("now", F::custom(|i| current_timestamp(i, false))),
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
        (
            "time_from_micros",
            F::custom(|i| {
                unary_checked_udf(
                    i,
                    "time_from_micros",
                    "\"INTEGRAL\"",
                    DataType::is_integer,
                    ScalarUDF::from(EpochConvert::new(EpochConvertKind::TimeFromMicros)),
                )
            }),
        ),
        (
            "time_from_millis",
            F::custom(|i| {
                unary_checked_udf(
                    i,
                    "time_from_millis",
                    "\"INTEGRAL\"",
                    DataType::is_integer,
                    ScalarUDF::from(EpochConvert::new(EpochConvertKind::TimeFromMillis)),
                )
            }),
        ),
        (
            "time_from_seconds",
            F::custom(|i| {
                unary_checked_udf(
                    i,
                    "time_from_seconds",
                    "\"NUMERIC\"",
                    DataType::is_numeric,
                    ScalarUDF::from(EpochConvert::new(EpochConvertKind::TimeFromSeconds)),
                )
            }),
        ),
        (
            "time_to_micros",
            F::custom(|i| {
                unary_checked_udf(
                    i,
                    "time_to_micros",
                    "\"TIME\"",
                    |dt| matches!(dt, DataType::Time32(_) | DataType::Time64(_)),
                    ScalarUDF::from(EpochConvert::new(EpochConvertKind::TimeToMicros)),
                )
            }),
        ),
        (
            "time_to_millis",
            F::custom(|i| {
                unary_checked_udf(
                    i,
                    "time_to_millis",
                    "\"TIME\"",
                    |dt| matches!(dt, DataType::Time32(_) | DataType::Time64(_)),
                    ScalarUDF::from(EpochConvert::new(EpochConvertKind::TimeToMillis)),
                )
            }),
        ),
        (
            "time_to_seconds",
            F::custom(|i| {
                unary_checked_udf(
                    i,
                    "time_to_seconds",
                    "\"TIME\"",
                    |dt| matches!(dt, DataType::Time32(_) | DataType::Time64(_)),
                    ScalarUDF::from(EpochConvert::new(EpochConvertKind::TimeToSeconds)),
                )
            }),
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
        (
            "timestamp_micros",
            F::custom(|i| {
                unary_checked_udf(
                    i,
                    "timestamp_micros",
                    "\"INTEGRAL\"",
                    DataType::is_integer,
                    ScalarUDF::from(EpochConvert::new(EpochConvertKind::TimestampMicros)),
                )
            }),
        ),
        (
            "timestamp_millis",
            F::custom(|i| {
                unary_checked_udf(
                    i,
                    "timestamp_millis",
                    "\"INTEGRAL\"",
                    DataType::is_integer,
                    ScalarUDF::from(EpochConvert::new(EpochConvertKind::TimestampMillis)),
                )
            }),
        ),
        ("timestamp_nanos", F::unknown("timestamp_nanos")),
        (
            "timestamp_seconds",
            F::custom(|i| {
                unary_checked_udf(
                    i,
                    "timestamp_seconds",
                    "\"NUMERIC\"",
                    DataType::is_numeric,
                    ScalarUDF::from(EpochConvert::new(EpochConvertKind::TimestampSeconds)),
                )
            }),
        ),
        (
            "timestampadd",
            F::custom(|i| timestampadd(i, "timestampadd")),
        ),
        (
            "timestampdiff",
            F::custom(|i| timestampdiff(i, "timestampdiff")),
        ),
        ("to_date", F::custom(|i| date_with_try(i, false))),
        ("to_time", F::custom(|i| time_with_try(i, false))),
        (
            "to_timestamp",
            F::custom(|i| {
                let is_ntz = i.function_context.plan_config.is_timestamp_ntz();
                timestamp_with_try(i, is_ntz, false)
            }),
        ),
        (
            "to_timestamp_ltz",
            F::custom(|i| timestamp_with_try(i, false, false)),
        ),
        (
            "to_timestamp_ntz",
            F::custom(|i| timestamp_with_try(i, true, false)),
        ),
        (
            "to_unix_timestamp",
            F::custom(|i| {
                if !(1..=2).contains(&i.arguments.len()) {
                    Err(PlanError::invalid(
                        "to_unix_timestamp requires 1 or 2 arguments",
                    ))
                } else {
                    unix_timestamp_with_name(i, "to_unix_timestamp")
                }
            }),
        ),
        (
            "to_utc_timestamp",
            F::custom(|i| utc_timestamp_convert(i, false)),
        ),
        ("trunc", F::custom(trunc)),
        ("try_make_interval", F::udf(SparkMakeInterval::new())),
        (
            "try_make_timestamp",
            F::custom(|i| build_make_timestamp_variant(i, MakeTimestampVariant::Default, true)),
        ),
        (
            "try_make_timestamp_ltz",
            F::custom(|i| build_make_timestamp_variant(i, MakeTimestampVariant::Ltz, true)),
        ),
        (
            "try_make_timestamp_ntz",
            F::custom(|i| build_make_timestamp_variant(i, MakeTimestampVariant::Ntz, true)),
        ),
        ("try_to_date", F::custom(|i| date_with_try(i, true))),
        ("try_to_time", F::custom(|i| time_with_try(i, true))),
        (
            "try_to_timestamp",
            F::custom(|i| {
                let is_ntz = i.function_context.plan_config.is_timestamp_ntz();
                timestamp_with_try(i, is_ntz, true)
            }),
        ),
        ("unix_date", F::custom(unix_date)),
        (
            "unix_micros",
            F::custom(|i| {
                unary_checked_udf(
                    i,
                    "unix_micros",
                    "\"TIMESTAMP\" or \"TIMESTAMP_NTZ\"",
                    |dt| matches!(dt, DataType::Timestamp(_, _)),
                    ScalarUDF::from(EpochConvert::new(EpochConvertKind::UnixMicros)),
                )
            }),
        ),
        (
            "unix_millis",
            F::custom(|i| {
                unary_checked_udf(
                    i,
                    "unix_millis",
                    "\"TIMESTAMP\" or \"TIMESTAMP_NTZ\"",
                    |dt| matches!(dt, DataType::Timestamp(_, _)),
                    ScalarUDF::from(EpochConvert::new(EpochConvertKind::UnixMillis)),
                )
            }),
        ),
        ("unix_nanos", F::unknown("unix_nanos")),
        (
            "unix_seconds",
            F::custom(|i| {
                unary_checked_udf(
                    i,
                    "unix_seconds",
                    "\"TIMESTAMP\" or \"TIMESTAMP_NTZ\"",
                    |dt| matches!(dt, DataType::Timestamp(_, _)),
                    ScalarUDF::from(EpochConvert::new(EpochConvertKind::UnixSeconds)),
                )
            }),
        ),
        (
            "unix_timestamp",
            F::custom(|i| unix_timestamp_with_name(i, "unix_timestamp")),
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
