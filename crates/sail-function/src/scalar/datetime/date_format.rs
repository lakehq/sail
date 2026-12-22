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
use sail_common_datafusion::utils::items::ItemTaker;

use crate::error::{invalid_arg_count_exec_err, unsupported_data_type_exec_err};
use crate::scalar::datetime::utils::common::{
    StringArgAccessor, is_empty_or_any_all_null, resolve_required_spark_tz, scalar_str_ref,
    short_circuit_empty_or_null, to_primitive_array, unpack_columnar_to_array,
    wrap_columnar_output,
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
    session_timezone: Arc<str>,
    parsed_timezone: Option<SparkTimeZone>,
    nullable: bool,
    signature: Signature,
}

impl DateFormat {
    pub fn new(session_timezone: Arc<str>) -> Self {
        let parsed_timezone = SparkTimeZone::parse(&session_timezone).ok();
        Self {
            session_timezone,
            parsed_timezone,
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
        &self.session_timezone
    }

    pub fn nullable(&self) -> bool {
        self.nullable
    }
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
            || timestamp_field.data_type().is_null()
            || format_field.data_type().is_null()
            || timestamp_field.is_nullable()
            || format_field.is_nullable();
        Ok(Arc::new(Field::new(self.name(), DataType::Utf8, nullable)))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let ScalarFunctionArgs {
            args, number_rows, ..
        } = args;
        if args.len() != 2 {
            return exec_err!("spark_date_format requires 2 arguments");
        }
        if number_rows == 0 {
            return Ok(ColumnarValue::Array(new_empty_array(&DataType::Utf8)));
        }

        let (value_arg, format_arg) = args.two()?;
        let all_scalar = matches!(
            (&value_arg, &format_arg),
            (ColumnarValue::Scalar(_), ColumnarValue::Scalar(_))
        );
        let rows = if all_scalar { 1 } else { number_rows };

        // Skip compiling format patterns or resolving session timezones when data or format has
        // zero non-null pairs.
        if is_empty_or_any_all_null(rows, &[&value_arg, &format_arg]) {
            return if all_scalar {
                Ok(ColumnarValue::Scalar(ScalarValue::Utf8(None)))
            } else {
                Ok(ColumnarValue::Array(new_null_array(&DataType::Utf8, rows)))
            };
        }

        let val_array = unpack_columnar_to_array(&value_arg, rows)?;
        let fmt_acc = StringArgAccessor::try_from_columnar(&format_arg, val_array.len())?;
        if val_array.len() != fmt_acc.len() {
            return exec_err!(
                "spark_date_format: timestamp and format arrays must have the same length"
            );
        }

        let mut builder =
            StringBuilder::with_capacity(val_array.len(), val_array.len().saturating_mul(24));
        let raw_tz_id = self.session_timezone.as_ref();

        macro_rules! dispatch_ts {
            ($unit:expr, |$t:ident, $u:ident| $body:expr) => {
                match $unit {
                    TimeUnit::Second => format_rows::<TimestampSecondType>(
                        &val_array,
                        &fmt_acc,
                        &mut builder,
                        |$t| {
                            let $u = TimeUnit::Second;
                            $body
                        },
                    )?,
                    TimeUnit::Millisecond => format_rows::<TimestampMillisecondType>(
                        &val_array,
                        &fmt_acc,
                        &mut builder,
                        |$t| {
                            let $u = TimeUnit::Millisecond;
                            $body
                        },
                    )?,
                    TimeUnit::Microsecond => format_rows::<TimestampMicrosecondType>(
                        &val_array,
                        &fmt_acc,
                        &mut builder,
                        |$t| {
                            let $u = TimeUnit::Microsecond;
                            $body
                        },
                    )?,
                    TimeUnit::Nanosecond => format_rows::<TimestampNanosecondType>(
                        &val_array,
                        &fmt_acc,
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
            DataType::Date32 => format_rows::<Date32Type>(
                &val_array,
                &fmt_acc,
                &mut builder,
                WideDateTimeFormatInput::from_date32,
            )?,
            DataType::Date64 => format_rows::<Date64Type>(
                &val_array,
                &fmt_acc,
                &mut builder,
                WideDateTimeFormatInput::from_date64,
            )?,
            DataType::Timestamp(unit, Some(_)) => {
                let zone = resolve_required_spark_tz(self.parsed_timezone, raw_tz_id)?;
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
                format_rows::<Time32SecondType>(&val_array, &fmt_acc, &mut builder, |v| {
                    WideDateTimeFormatInput::from_time_ticks(i64::from(v), TimeUnit::Second)
                })?
            }
            DataType::Time32(TimeUnit::Millisecond) => {
                format_rows::<Time32MillisecondType>(&val_array, &fmt_acc, &mut builder, |v| {
                    WideDateTimeFormatInput::from_time_ticks(i64::from(v), TimeUnit::Millisecond)
                })?
            }
            DataType::Time64(TimeUnit::Microsecond) => {
                format_rows::<Time64MicrosecondType>(&val_array, &fmt_acc, &mut builder, |v| {
                    WideDateTimeFormatInput::from_time_ticks(v, TimeUnit::Microsecond)
                })?
            }
            DataType::Time64(TimeUnit::Nanosecond) => {
                format_rows::<Time64NanosecondType>(&val_array, &fmt_acc, &mut builder, |v| {
                    WideDateTimeFormatInput::from_time_ticks(v, TimeUnit::Nanosecond)
                })?
            }
            other => {
                return exec_err!(
                    "spark_date_format: expected date, timestamp, or time input, got {other}"
                );
            }
        }

        wrap_columnar_output(Arc::new(builder.finish()), all_scalar)
    }
}

fn format_rows<'a, 'z, T: ArrowPrimitiveType>(
    array: &ArrayRef,
    fmt_acc: &'a StringArgAccessor,
    builder: &mut StringBuilder,
    mut build_input: impl FnMut(T::Native) -> Result<WideDateTimeFormatInput<'z>>,
) -> Result<()> {
    let arr = array
        .as_primitive_opt::<T>()
        .ok_or_else(|| exec_datafusion_err!("expected {} array", T::DATA_TYPE))?;

    if let Some(scalar_pat) = fmt_acc.as_scalar_str() {
        let Some(pattern) = scalar_pat else {
            for _ in 0..arr.len() {
                builder.append_null();
            }
            return Ok(());
        };
        let compiled_fmt = DateTimeFormat::for_formatting_cached(pattern)?;
        for i in 0..arr.len() {
            if arr.is_null(i) {
                builder.append_null();
                continue;
            }
            compiled_fmt.write_into(build_input(arr.value(i))?, builder)?;
            builder.append_value("");
        }
        return Ok(());
    }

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
    session_timezone: Arc<str>,
    parsed_tz: Option<SparkTimeZone>,
    signature: Signature,
}

impl FromUnixTime {
    pub fn new(session_timezone: Arc<str>) -> Self {
        let parsed_tz = SparkTimeZone::parse(&session_timezone).ok();
        Self {
            session_timezone,
            parsed_tz,
            signature: Signature::variadic_any(Volatility::Immutable),
        }
    }

    pub fn session_timezone(&self) -> &str {
        &self.session_timezone
    }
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
        if !sec_dt.is_numeric() && !sec_dt.is_string() && !sec_dt.is_null() {
            return Err(unsupported_data_type_exec_err(
                self.name(),
                "BIGINT",
                sec_dt,
            ));
        }
        let mut coerced = vec![DataType::Int64];
        if let Some(fmt_dt) = arg_types.get(1) {
            if fmt_dt.is_string() {
                coerced.push(fmt_dt.clone());
            } else if fmt_dt.is_null() {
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
        let all_scalars = args.iter().all(|a| matches!(a, ColumnarValue::Scalar(_)));
        let rows = if all_scalars { 1 } else { number_rows };

        let sec_arr = unpack_columnar_to_array(sec_arg, rows)?;
        let sec_prim = if *sec_arr.data_type() == DataType::Int64 {
            to_primitive_array::<Int64Type>(&sec_arr, "seconds", self.name())?
        } else {
            let casted = cast_with_options(
                sec_arr.as_ref(),
                &DataType::Int64,
                &CastOptions {
                    safe: true,
                    ..Default::default()
                },
            )?;
            to_primitive_array::<Int64Type>(&casted, "seconds", self.name())?
        };
        if sec_prim.null_count() == sec_prim.len() {
            return wrap_columnar_output(new_null_array(&DataType::Utf8, rows), all_scalars);
        }

        let spark_tz = resolve_required_spark_tz(self.parsed_tz, &self.session_timezone)?;
        let raw_tz = self.session_timezone.as_ref();
        let zone_rule = resolve_zone_rule(spark_tz, raw_tz);
        let mut span: Option<UtcSpan> = None;
        let mut builder =
            StringBuilder::with_capacity(sec_prim.len(), sec_prim.len().saturating_mul(24));

        let static_fmt = match args.get(1) {
            None => Some(DateTimeFormat::for_formatting_cached(
                DEFAULT_UNIXTIME_FORMAT,
            )?),
            Some(ColumnarValue::Scalar(sv)) => match scalar_str_ref(sv)? {
                Some(pat) => Some(DateTimeFormat::for_formatting_cached(pat)?),
                None => {
                    return wrap_columnar_output(
                        new_null_array(&DataType::Utf8, rows),
                        all_scalars,
                    );
                }
            },
            Some(_) => None,
        };

        if let Some(fmt) = static_fmt {
            for i in 0..sec_prim.len() {
                if sec_prim.is_null(i) {
                    builder.append_null();
                } else {
                    let input = WideDateTimeFormatInput::from_utc_ticks_with_span_and_rule(
                        sec_prim.value(i).wrapping_mul(1_000_000),
                        TimeUnit::Microsecond,
                        spark_tz,
                        raw_tz,
                        zone_rule,
                        &mut span,
                    )?;
                    fmt.write_into(input, &mut builder)?;
                    builder.append_value("");
                }
            }
        } else if let Some(fmt_arg) = args.get(1) {
            let fmt_acc = StringArgAccessor::try_from_columnar(fmt_arg, sec_prim.len())?;
            if sec_prim.len() != fmt_acc.len() {
                return exec_err!(
                    "from_unixtime: seconds length ({}) does not match format length ({})",
                    sec_prim.len(),
                    fmt_acc.len()
                );
            }
            let mut memo = StrMemo::<Arc<DateTimeFormat>>::new();
            for i in 0..sec_prim.len() {
                let Some(pat) = (!sec_prim.is_null(i))
                    .then(|| fmt_acc.value_at(i))
                    .flatten()
                else {
                    builder.append_null();
                    continue;
                };
                let fmt = memo.get_or_try_insert_ref(pat, DateTimeFormat::for_formatting_cached)?;
                let input = WideDateTimeFormatInput::from_utc_ticks_with_span_and_rule(
                    sec_prim.value(i).wrapping_mul(1_000_000),
                    TimeUnit::Microsecond,
                    spark_tz,
                    raw_tz,
                    zone_rule,
                    &mut span,
                )?;
                fmt.write_into(input, &mut builder)?;
                builder.append_value("");
            }
        }
        wrap_columnar_output(Arc::new(builder.finish()), all_scalars)
    }
}
