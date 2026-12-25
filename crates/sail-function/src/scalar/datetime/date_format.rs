// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use datafusion::arrow::array::{
    Array, ArrayRef, ArrowPrimitiveType, AsArray, StringBuilder, new_empty_array, new_null_array,
};
use datafusion::arrow::compute::{CastOptions, cast_with_options};
use datafusion::arrow::datatypes::{
    DataType, Date32Type, Date64Type, Field, FieldRef, Int64Type, Time32MillisecondType,
    Time32SecondType, Time64MicrosecondType, Time64NanosecondType, TimeUnit,
    TimestampMicrosecondType, TimestampMillisecondType, TimestampNanosecondType,
    TimestampSecondType,
};
use datafusion_common::utils::take_function_args;
use datafusion_common::{Result, ScalarValue, exec_datafusion_err, exec_err, internal_err};
use datafusion_expr::{
    ColumnarValue, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDFImpl, Signature, Volatility,
};
use sail_common::datetime::timezone::{SparkTimeZone, UtcSpan};
use sail_common_datafusion::array::encoding::invoke_lifted_columnar;
use sail_common_datafusion::data_type::{unpacked_values_nullable, unwrap_dictionary_and_ree};
use sail_common_datafusion::utils::items::ItemTaker;

use crate::error::{invalid_arg_count_exec_err, unsupported_data_type_exec_err};
use crate::scalar::datetime::utils::common::{
    PinnedTimeZone, StringArgAccessor, scalar_str_ref, short_circuit_empty_or_null,
    to_primitive_array, unpack_columnar_to_array, wrap_columnar_output,
};
use crate::scalar::datetime::utils::format::{
    DateTimeFormat, WideDateTimeFormatInput, resolve_zone_rule,
};
use crate::scalar::string::utils::memo::StrMemo;

const DEFAULT_UNIXTIME_FORMAT: &str = "yyyy-MM-dd HH:mm:ss";

/// Formats temporal values (`Date32`, `Date64`, `Timestamp*`, `Time32`/`Time64`) using Java
/// `DateTimeFormatter` patterns (`spark_date_format`, `dayname`, `monthname`).
#[derive(Debug, PartialEq, Eq, Hash)]
pub struct DateFormat {
    session_timezone: PinnedTimeZone,
    nullable: bool,
    signature: Signature,
}

impl DateFormat {
    pub fn new(session_timezone: Arc<str>) -> Self {
        Self {
            session_timezone: PinnedTimeZone::new(session_timezone),
            nullable: false,
            signature: Signature::variadic_any(Volatility::Immutable),
        }
    }

    pub fn new_nullable(session_timezone: Arc<str>) -> Self {
        Self {
            nullable: true,
            ..Self::new(session_timezone)
        }
    }

    pub fn session_timezone(&self) -> &str {
        self.session_timezone.as_str()
    }

    pub fn nullable(&self) -> bool {
        self.nullable
    }
}

pub(crate) fn format_timestamp_value(
    value: i64,
    time_unit: &TimeUnit,
    tz: Option<&Arc<str>>,
    format: &DateTimeFormat,
) -> Result<String> {
    let mut out = String::with_capacity(32);
    match tz {
        Some(raw_tz) => {
            let zone = SparkTimeZone::parse(raw_tz).map_err(|e| exec_datafusion_err!("{e}"))?;
            let zone_rule = resolve_zone_rule(zone, raw_tz);
            let mut span = None;
            let input = WideDateTimeFormatInput::from_utc_ticks_with_span_and_rule(
                value, *time_unit, zone, raw_tz, zone_rule, &mut span,
            )?;
            format.write_into(input, &mut out)?;
        }
        None => {
            let input = WideDateTimeFormatInput::from_ntz_ticks(value, *time_unit)?;
            format.write_into(input, &mut out)?;
        }
    }
    Ok(out)
}

impl ScalarUDFImpl for DateFormat {
    fn name(&self) -> &str {
        "spark_date_format"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        internal_err!(
            "`return_type` should not be called; `return_field_from_args` is used instead"
        )
    }

    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<FieldRef> {
        let [timestamp_field, format_field] = take_function_args(self.name(), args.arg_fields)?;
        let nullable = self.nullable
            || timestamp_field.is_nullable()
            || format_field.is_nullable()
            || unwrap_dictionary_and_ree(timestamp_field.data_type()).is_null()
            || unwrap_dictionary_and_ree(format_field.data_type()).is_null()
            || unpacked_values_nullable(timestamp_field.data_type())
            || unpacked_values_nullable(format_field.data_type());
        Ok(Arc::new(Field::new(self.name(), DataType::Utf8, nullable)))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let ScalarFunctionArgs {
            args, number_rows, ..
        } = args;
        if args.len() != 2 {
            return exec_err!("spark_date_format requires 2 arguments");
        }
        if let Some(short) = short_circuit_empty_or_null(&args, number_rows, &DataType::Utf8)? {
            return Ok(short);
        }

        let (value_arg, format_arg) = args.two()?;
        if let ColumnarValue::Scalar(fmt_sv) = &format_arg {
            let Some(pattern) = scalar_str_ref(fmt_sv)? else {
                return Ok(if matches!(value_arg, ColumnarValue::Scalar(_)) {
                    ColumnarValue::Scalar(ScalarValue::Utf8(None))
                } else {
                    ColumnarValue::Array(new_null_array(&DataType::Utf8, number_rows))
                });
            };
            let compiled = DateTimeFormat::for_formatting_cached(pattern)?;
            return invoke_lifted_columnar(&value_arg, number_rows, |val_array| {
                format_temporal_array_with_compiled(
                    val_array,
                    compiled.as_ref(),
                    &self.session_timezone,
                )
            });
        }

        let all_scalar = matches!(
            (&value_arg, &format_arg),
            (ColumnarValue::Scalar(_), ColumnarValue::Scalar(_))
        );
        let rows = if all_scalar { 1 } else { number_rows };
        let val_array = unpack_columnar_to_array(&value_arg, rows)?;
        let fmt_acc = StringArgAccessor::try_from_columnar(&format_arg, val_array.len())?;
        if val_array.len() != fmt_acc.len() {
            return exec_err!(
                "spark_date_format: timestamp and format arrays must have the same length"
            );
        }
        let out = format_temporal_array_dynamic(&val_array, &fmt_acc, &self.session_timezone)?;
        wrap_columnar_output(out, all_scalar)
    }
}

fn format_temporal_array_with_compiled(
    val_array: &ArrayRef,
    compiled_fmt: &DateTimeFormat,
    pinned_tz: &PinnedTimeZone,
) -> Result<ArrayRef> {
    if val_array.data_type() == &DataType::Null || val_array.null_count() == val_array.len() {
        return Ok(new_null_array(&DataType::Utf8, val_array.len()));
    }
    let mut builder =
        StringBuilder::with_capacity(val_array.len(), val_array.len().saturating_mul(24));
    let raw_tz_id = pinned_tz.as_str();

    macro_rules! dispatch_ts {
        ($unit:expr, |$t:ident, $u:ident| $body:expr) => {
            match $unit {
                TimeUnit::Second => format_rows_compiled::<TimestampSecondType>(
                    val_array,
                    compiled_fmt,
                    &mut builder,
                    |$t| {
                        let $u = TimeUnit::Second;
                        $body
                    },
                )?,
                TimeUnit::Millisecond => format_rows_compiled::<TimestampMillisecondType>(
                    val_array,
                    compiled_fmt,
                    &mut builder,
                    |$t| {
                        let $u = TimeUnit::Millisecond;
                        $body
                    },
                )?,
                TimeUnit::Microsecond => format_rows_compiled::<TimestampMicrosecondType>(
                    val_array,
                    compiled_fmt,
                    &mut builder,
                    |$t| {
                        let $u = TimeUnit::Microsecond;
                        $body
                    },
                )?,
                TimeUnit::Nanosecond => format_rows_compiled::<TimestampNanosecondType>(
                    val_array,
                    compiled_fmt,
                    &mut builder,
                    |$t| {
                        let $u = TimeUnit::Nanosecond;
                        $body
                    },
                )?,
            }
        };
    }

    match val_array.data_type() {
        DataType::Date32 => format_rows_compiled::<Date32Type>(
            val_array,
            compiled_fmt,
            &mut builder,
            WideDateTimeFormatInput::from_date32,
        )?,
        DataType::Date64 => format_rows_compiled::<Date64Type>(
            val_array,
            compiled_fmt,
            &mut builder,
            WideDateTimeFormatInput::from_date64,
        )?,
        DataType::Timestamp(unit, Some(_)) => {
            let zone = pinned_tz.resolve()?;
            let zone_rule = resolve_zone_rule(zone, raw_tz_id);
            let mut cached_span: Option<UtcSpan> = None;
            dispatch_ts!(*unit, |ticks, u| {
                WideDateTimeFormatInput::from_utc_ticks_with_span_and_rule(
                    ticks,
                    u,
                    zone,
                    raw_tz_id,
                    zone_rule,
                    &mut cached_span,
                )
            });
        }
        DataType::Timestamp(unit, None) => {
            dispatch_ts!(*unit, |ticks, u| {
                WideDateTimeFormatInput::from_ntz_ticks(ticks, u)
            });
        }
        DataType::Time32(TimeUnit::Second) => {
            format_rows_compiled::<Time32SecondType>(val_array, compiled_fmt, &mut builder, |v| {
                WideDateTimeFormatInput::from_time_ticks(i64::from(v), TimeUnit::Second)
            })?
        }
        DataType::Time32(TimeUnit::Millisecond) => format_rows_compiled::<Time32MillisecondType>(
            val_array,
            compiled_fmt,
            &mut builder,
            |v| WideDateTimeFormatInput::from_time_ticks(i64::from(v), TimeUnit::Millisecond),
        )?,
        DataType::Time64(TimeUnit::Microsecond) => format_rows_compiled::<Time64MicrosecondType>(
            val_array,
            compiled_fmt,
            &mut builder,
            |v| WideDateTimeFormatInput::from_time_ticks(v, TimeUnit::Microsecond),
        )?,
        DataType::Time64(TimeUnit::Nanosecond) => format_rows_compiled::<Time64NanosecondType>(
            val_array,
            compiled_fmt,
            &mut builder,
            |v| WideDateTimeFormatInput::from_time_ticks(v, TimeUnit::Nanosecond),
        )?,
        other => {
            return exec_err!(
                "spark_date_format: expected date, timestamp, or time input, got {other}"
            );
        }
    }
    Ok(Arc::new(builder.finish()))
}

fn format_temporal_array_dynamic(
    val_array: &ArrayRef,
    fmt_acc: &StringArgAccessor,
    pinned_tz: &PinnedTimeZone,
) -> Result<ArrayRef> {
    let mut builder =
        StringBuilder::with_capacity(val_array.len(), val_array.len().saturating_mul(24));
    let raw_tz_id = pinned_tz.as_str();

    macro_rules! dispatch_ts {
        ($unit:expr, |$t:ident, $u:ident| $body:expr) => {
            match $unit {
                TimeUnit::Second => format_rows_dynamic::<TimestampSecondType>(
                    val_array,
                    fmt_acc,
                    &mut builder,
                    |$t| {
                        let $u = TimeUnit::Second;
                        $body
                    },
                )?,
                TimeUnit::Millisecond => format_rows_dynamic::<TimestampMillisecondType>(
                    val_array,
                    fmt_acc,
                    &mut builder,
                    |$t| {
                        let $u = TimeUnit::Millisecond;
                        $body
                    },
                )?,
                TimeUnit::Microsecond => format_rows_dynamic::<TimestampMicrosecondType>(
                    val_array,
                    fmt_acc,
                    &mut builder,
                    |$t| {
                        let $u = TimeUnit::Microsecond;
                        $body
                    },
                )?,
                TimeUnit::Nanosecond => format_rows_dynamic::<TimestampNanosecondType>(
                    val_array,
                    fmt_acc,
                    &mut builder,
                    |$t| {
                        let $u = TimeUnit::Nanosecond;
                        $body
                    },
                )?,
            }
        };
    }

    match val_array.data_type() {
        DataType::Date32 => format_rows_dynamic::<Date32Type>(
            val_array,
            fmt_acc,
            &mut builder,
            WideDateTimeFormatInput::from_date32,
        )?,
        DataType::Date64 => format_rows_dynamic::<Date64Type>(
            val_array,
            fmt_acc,
            &mut builder,
            WideDateTimeFormatInput::from_date64,
        )?,
        DataType::Timestamp(unit, Some(_)) => {
            let zone = pinned_tz.resolve()?;
            let zone_rule = resolve_zone_rule(zone, raw_tz_id);
            let mut cached_span: Option<UtcSpan> = None;
            dispatch_ts!(*unit, |ticks, u| {
                WideDateTimeFormatInput::from_utc_ticks_with_span_and_rule(
                    ticks,
                    u,
                    zone,
                    raw_tz_id,
                    zone_rule,
                    &mut cached_span,
                )
            });
        }
        DataType::Timestamp(unit, None) => {
            dispatch_ts!(*unit, |ticks, u| {
                WideDateTimeFormatInput::from_ntz_ticks(ticks, u)
            });
        }
        DataType::Time32(TimeUnit::Second) => {
            format_rows_dynamic::<Time32SecondType>(val_array, fmt_acc, &mut builder, |v| {
                WideDateTimeFormatInput::from_time_ticks(i64::from(v), TimeUnit::Second)
            })?
        }
        DataType::Time32(TimeUnit::Millisecond) => {
            format_rows_dynamic::<Time32MillisecondType>(val_array, fmt_acc, &mut builder, |v| {
                WideDateTimeFormatInput::from_time_ticks(i64::from(v), TimeUnit::Millisecond)
            })?
        }
        DataType::Time64(TimeUnit::Microsecond) => {
            format_rows_dynamic::<Time64MicrosecondType>(val_array, fmt_acc, &mut builder, |v| {
                WideDateTimeFormatInput::from_time_ticks(v, TimeUnit::Microsecond)
            })?
        }
        DataType::Time64(TimeUnit::Nanosecond) => {
            format_rows_dynamic::<Time64NanosecondType>(val_array, fmt_acc, &mut builder, |v| {
                WideDateTimeFormatInput::from_time_ticks(v, TimeUnit::Nanosecond)
            })?
        }
        DataType::Null => return Ok(new_null_array(&DataType::Utf8, val_array.len())),
        other => {
            return exec_err!(
                "spark_date_format: expected date, timestamp, or time input, got {other}"
            );
        }
    }
    Ok(Arc::new(builder.finish()))
}

fn format_rows_compiled<'z, T: ArrowPrimitiveType>(
    array: &ArrayRef,
    compiled_fmt: &DateTimeFormat,
    builder: &mut StringBuilder,
    mut build_input: impl FnMut(T::Native) -> Result<WideDateTimeFormatInput<'z>>,
) -> Result<()> {
    let arr = array
        .as_primitive_opt::<T>()
        .ok_or_else(|| exec_datafusion_err!("expected {} array", T::DATA_TYPE))?;
    for i in 0..arr.len() {
        if arr.is_null(i) {
            builder.append_null();
            continue;
        }
        compiled_fmt.write_into(build_input(arr.value(i))?, builder)?;
        builder.append_value("");
    }
    Ok(())
}

fn format_rows_dynamic<'a, 'z, T: ArrowPrimitiveType>(
    array: &ArrayRef,
    fmt_acc: &'a StringArgAccessor,
    builder: &mut StringBuilder,
    mut build_input: impl FnMut(T::Native) -> Result<WideDateTimeFormatInput<'z>>,
) -> Result<()> {
    let arr = array
        .as_primitive_opt::<T>()
        .ok_or_else(|| exec_datafusion_err!("expected {} array", T::DATA_TYPE))?;
    let mut memo = StrMemo::<Arc<DateTimeFormat>>::new();
    for i in 0..arr.len() {
        if arr.is_null(i) {
            builder.append_null();
            continue;
        }
        let Some(pattern) = fmt_acc.value_at(i) else {
            builder.append_null();
            continue;
        };
        let compiled_fmt =
            memo.get_or_try_insert_ref(pattern, DateTimeFormat::for_formatting_cached)?;
        compiled_fmt.write_into(build_input(arr.value(i))?, builder)?;
        builder.append_value("");
    }
    Ok(())
}

// ---------------------------------------------------------------------------
// `from_unixtime(unix_time[, fmt])`
// ---------------------------------------------------------------------------

#[derive(Debug, PartialEq, Eq, Hash)]
pub struct FromUnixTime {
    session_timezone: PinnedTimeZone,
    signature: Signature,
}

impl FromUnixTime {
    pub fn new(session_timezone: Arc<str>) -> Self {
        Self {
            session_timezone: PinnedTimeZone::new(session_timezone),
            signature: Signature::variadic_any(Volatility::Immutable),
        }
    }

    pub fn session_timezone(&self) -> &str {
        self.session_timezone.as_str()
    }
}

fn coerce_seconds_leaf_to_i64(sec_arr: &ArrayRef, fn_name: &str) -> Result<ArrayRef> {
    if sec_arr.data_type() == &DataType::Int64 {
        return Ok(Arc::clone(sec_arr));
    }
    let casted = cast_with_options(
        sec_arr.as_ref(),
        &DataType::Int64,
        &CastOptions {
            safe: true,
            ..Default::default()
        },
    )?;
    let _ = to_primitive_array::<Int64Type>(&casted, "seconds", fn_name)?;
    Ok(casted)
}

fn format_unix_seconds_compiled(
    sec_arr: &ArrayRef,
    compiled_fmt: &DateTimeFormat,
    spark_tz: SparkTimeZone,
    raw_tz: &str,
    fn_name: &str,
) -> Result<ArrayRef> {
    if sec_arr.is_empty() {
        return Ok(new_empty_array(&DataType::Utf8));
    }
    if sec_arr.data_type() == &DataType::Null || sec_arr.null_count() == sec_arr.len() {
        return Ok(new_null_array(&DataType::Utf8, sec_arr.len()));
    }
    let sec_i64 = coerce_seconds_leaf_to_i64(sec_arr, fn_name)?;
    if sec_i64.null_count() == sec_i64.len() {
        return Ok(new_null_array(&DataType::Utf8, sec_i64.len()));
    }
    let zone_rule = resolve_zone_rule(spark_tz, raw_tz);
    let mut span: Option<UtcSpan> = None;
    let mut builder = StringBuilder::with_capacity(sec_i64.len(), sec_i64.len().saturating_mul(24));
    format_rows_compiled::<Int64Type>(&sec_i64, compiled_fmt, &mut builder, |sec| {
        WideDateTimeFormatInput::from_utc_ticks_with_span_and_rule(
            sec.wrapping_mul(1_000_000),
            TimeUnit::Microsecond,
            spark_tz,
            raw_tz,
            zone_rule,
            &mut span,
        )
    })?;
    Ok(Arc::new(builder.finish()))
}

impl ScalarUDFImpl for FromUnixTime {
    fn name(&self) -> &str {
        "from_unixtime"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _: &[DataType]) -> Result<DataType> {
        internal_err!(
            "`return_type` should not be called; `return_field_from_args` is used instead"
        )
    }

    fn coerce_types(&self, arg_types: &[DataType]) -> Result<Vec<DataType>> {
        if !matches!(arg_types.len(), 1 | 2) {
            return Err(invalid_arg_count_exec_err(
                self.name(),
                (1, 2),
                arg_types.len(),
            ));
        }
        let Some(sec_dt) = arg_types.first() else {
            return Err(invalid_arg_count_exec_err(self.name(), (1, 2), 0));
        };
        let sec_raw = unwrap_dictionary_and_ree(sec_dt);
        let sec_coerced = if sec_raw == &DataType::Int64 {
            sec_dt.clone()
        } else if sec_raw.is_numeric() || sec_raw.is_string() || sec_raw.is_null() {
            DataType::Int64
        } else {
            return Err(unsupported_data_type_exec_err(
                self.name(),
                "BIGINT",
                sec_dt,
            ));
        };
        let mut coerced = vec![sec_coerced];
        if let Some(fmt_dt) = arg_types.get(1) {
            let fmt_raw = unwrap_dictionary_and_ree(fmt_dt);
            if fmt_raw.is_string() {
                coerced.push(fmt_dt.clone());
            } else if fmt_raw.is_null() {
                coerced.push(DataType::Utf8);
            } else {
                return Err(unsupported_data_type_exec_err(
                    self.name(),
                    "STRING",
                    fmt_dt,
                ));
            }
        }
        Ok(coerced)
    }

    fn return_field_from_args(&self, _: ReturnFieldArgs) -> Result<FieldRef> {
        Ok(Arc::new(Field::new(self.name(), DataType::Utf8, true)))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let ScalarFunctionArgs {
            args, number_rows, ..
        } = args;
        let Some(sec_arg) = args.first() else {
            return Err(invalid_arg_count_exec_err(self.name(), (1, 2), 0));
        };
        if args.len() > 2 {
            return Err(invalid_arg_count_exec_err(self.name(), (1, 2), args.len()));
        }
        if let Some(short) = short_circuit_empty_or_null(&args, number_rows, &DataType::Utf8)? {
            return Ok(short);
        }

        let scalar_pattern: Option<Option<&str>> = match args.get(1) {
            None => Some(Some(DEFAULT_UNIXTIME_FORMAT)),
            Some(ColumnarValue::Scalar(fmt_sv)) => Some(scalar_str_ref(fmt_sv)?),
            Some(ColumnarValue::Array(_)) => None,
        };

        if let Some(maybe_pat) = scalar_pattern {
            let Some(pattern) = maybe_pat else {
                return Ok(if matches!(sec_arg, ColumnarValue::Scalar(_)) {
                    ColumnarValue::Scalar(ScalarValue::Utf8(None))
                } else {
                    ColumnarValue::Array(new_null_array(&DataType::Utf8, number_rows))
                });
            };
            let compiled = DateTimeFormat::for_formatting_cached(pattern)?;
            let spark_tz = self.session_timezone.resolve()?;
            let raw_tz = self.session_timezone.as_str();
            let fn_name = self.name();
            return invoke_lifted_columnar(sec_arg, number_rows, |sec_arr| {
                format_unix_seconds_compiled(sec_arr, compiled.as_ref(), spark_tz, raw_tz, fn_name)
            });
        }

        let all_scalars = args.iter().all(|a| matches!(a, ColumnarValue::Scalar(_)));
        let rows = if all_scalars { 1 } else { number_rows };
        let sec_arr = unpack_columnar_to_array(sec_arg, rows)?;
        let sec_arr_i64 = coerce_seconds_leaf_to_i64(&sec_arr, self.name())?;
        if sec_arr_i64.null_count() == sec_arr_i64.len() {
            return wrap_columnar_output(new_null_array(&DataType::Utf8, rows), all_scalars);
        }
        let Some(fmt_arg) = args.get(1) else {
            return internal_err!(
                "from_unixtime expected second argument in dynamic format branch"
            );
        };
        let fmt_acc = StringArgAccessor::try_from_columnar(fmt_arg, sec_arr_i64.len())?;
        if sec_arr_i64.len() != fmt_acc.len() {
            return exec_err!(
                "from_unixtime: seconds length ({}) does not match format length ({})",
                sec_arr_i64.len(),
                fmt_acc.len()
            );
        }

        let spark_tz = self.session_timezone.resolve()?;
        let raw_tz = self.session_timezone.as_str();
        let zone_rule = resolve_zone_rule(spark_tz, raw_tz);
        let mut span: Option<UtcSpan> = None;
        let mut builder =
            StringBuilder::with_capacity(sec_arr_i64.len(), sec_arr_i64.len().saturating_mul(24));
        format_rows_dynamic::<Int64Type>(&sec_arr_i64, &fmt_acc, &mut builder, |sec| {
            WideDateTimeFormatInput::from_utc_ticks_with_span_and_rule(
                sec.wrapping_mul(1_000_000),
                TimeUnit::Microsecond,
                spark_tz,
                raw_tz,
                zone_rule,
                &mut span,
            )
        })?;
        wrap_columnar_output(Arc::new(builder.finish()), all_scalars)
    }
}
