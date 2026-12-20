// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use datafusion::arrow::array::{
    Array, ArrayRef, ArrowPrimitiveType, AsArray, StringBuilder, new_empty_array, new_null_array,
};
use datafusion::arrow::datatypes::{
    DataType, Date32Type, Date64Type, Field, FieldRef, Time32MillisecondType, Time32SecondType,
    Time64MicrosecondType, Time64NanosecondType, TimeUnit, TimestampMicrosecondType,
    TimestampMillisecondType, TimestampNanosecondType, TimestampSecondType,
};
use datafusion_common::utils::take_function_args;
use datafusion_common::{Result, ScalarValue, exec_datafusion_err, exec_err, internal_err};
use datafusion_expr::{
    ColumnarValue, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDFImpl, Signature, Volatility,
};
use sail_common::datetime::timezone::{SparkTimeZone, UtcSpan};
use sail_common_datafusion::data_type::{unpacked_values_nullable, unwrap_dictionary_and_ree};
use sail_common_datafusion::utils::items::ItemTaker;

use crate::scalar::datetime::utils::common::{
    StringArgAccessor, is_empty_or_any_all_null, unpack_array_if_encoded,
};
use crate::scalar::datetime::utils::format::{DateTimeFormat, WideDateTimeFormatInput};

/// Formats temporal values using Java `DateTimeFormatter` patterns (`spark_date_format`).
///
/// Dual-contract note:
/// - SQL `date_format(...)` pre-casts `DATE` and `TIMESTAMP_NTZ` to `TIMESTAMP_LTZ` in `sail-plan`,
///   so SQL calls enter the `Timestamp(_, Some(_))` or `Time32`/`Time64` arms.
/// - `sail-data-source` write formatting passes `Date32`, `Date64`, and `Timestamp(_, None)`
///   directly for zoneless `LocalDate` / `LocalDateTime` serialization.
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
        let ts_leaf = unwrap_dictionary_and_ree(timestamp_field.data_type());
        let fmt_leaf = unwrap_dictionary_and_ree(format_field.data_type());
        let nullable = self.nullable
            || ts_leaf.is_null()
            || fmt_leaf.is_null()
            || timestamp_field.is_nullable()
            || unpacked_values_nullable(timestamp_field.data_type())
            || format_field.is_nullable()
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
        if number_rows == 0 {
            return Ok(ColumnarValue::Array(new_empty_array(&DataType::Utf8)));
        }

        let (value_arg, format_arg) = args.two()?;
        let all_scalar = matches!(
            (&value_arg, &format_arg),
            (ColumnarValue::Scalar(_), ColumnarValue::Scalar(_))
        );
        let rows = if all_scalar { 1 } else { number_rows };

        // Lazy D2: never compile format patterns or resolve session timezones when data or format
        // has zero non-null pairs.
        if is_empty_or_any_all_null(rows, &[&value_arg, &format_arg]) {
            return if all_scalar {
                Ok(ColumnarValue::Scalar(ScalarValue::Utf8(None)))
            } else {
                Ok(ColumnarValue::Array(new_null_array(&DataType::Utf8, rows)))
            };
        }

        let val_array = unpack_array_if_encoded(&value_arg.to_array(rows)?)?;
        let fmt_acc = StringArgAccessor::try_from_columnar(&format_arg, val_array.len())?;
        if val_array.len() != fmt_acc.len() {
            return exec_err!(
                "spark_date_format: timestamp and format arrays must have the same length"
            );
        }

        let mut builder =
            StringBuilder::with_capacity(val_array.len(), val_array.len().saturating_mul(24));
        let raw_tz_id = self.session_timezone.as_ref();
        let dt_fmt = DateTimeFormat::for_formatting_cached;
        let time_fmt = DateTimeFormat::for_time_formatting_cached;

        macro_rules! dispatch_ts {
            ($unit:expr, |$t:ident, $u:ident| $body:expr) => {
                match $unit {
                    TimeUnit::Second => format_rows::<TimestampSecondType>(
                        &val_array,
                        &fmt_acc,
                        &mut builder,
                        dt_fmt,
                        |$t| {
                            let $u = TimeUnit::Second;
                            $body
                        },
                    )?,
                    TimeUnit::Millisecond => format_rows::<TimestampMillisecondType>(
                        &val_array,
                        &fmt_acc,
                        &mut builder,
                        dt_fmt,
                        |$t| {
                            let $u = TimeUnit::Millisecond;
                            $body
                        },
                    )?,
                    TimeUnit::Microsecond => format_rows::<TimestampMicrosecondType>(
                        &val_array,
                        &fmt_acc,
                        &mut builder,
                        dt_fmt,
                        |$t| {
                            let $u = TimeUnit::Microsecond;
                            $body
                        },
                    )?,
                    TimeUnit::Nanosecond => format_rows::<TimestampNanosecondType>(
                        &val_array,
                        &fmt_acc,
                        &mut builder,
                        dt_fmt,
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
                dt_fmt,
                WideDateTimeFormatInput::from_date32,
            )?,
            DataType::Date64 => format_rows::<Date64Type>(
                &val_array,
                &fmt_acc,
                &mut builder,
                dt_fmt,
                WideDateTimeFormatInput::from_date64,
            )?,
            DataType::Timestamp(unit, Some(_)) => {
                let zone = match self.parsed_timezone {
                    Some(tz) => tz,
                    None => {
                        SparkTimeZone::parse(raw_tz_id).map_err(|e| exec_datafusion_err!("{e}"))?
                    }
                };
                let mut cached_span: Option<UtcSpan> = None;
                dispatch_ts!(*unit, |ticks, u| {
                    WideDateTimeFormatInput::from_utc_ticks_with_span(
                        ticks,
                        u,
                        zone,
                        raw_tz_id,
                        &mut cached_span,
                    )
                });
            }
            DataType::Timestamp(unit, None) => {
                dispatch_ts!(*unit, |ticks, u| {
                    WideDateTimeFormatInput::from_ntz_ticks(ticks, u)
                });
            }
            DataType::Time32(TimeUnit::Second) => format_rows::<Time32SecondType>(
                &val_array,
                &fmt_acc,
                &mut builder,
                time_fmt,
                |v| WideDateTimeFormatInput::from_time_ticks(i64::from(v), TimeUnit::Second),
            )?,
            DataType::Time32(TimeUnit::Millisecond) => format_rows::<Time32MillisecondType>(
                &val_array,
                &fmt_acc,
                &mut builder,
                time_fmt,
                |v| WideDateTimeFormatInput::from_time_ticks(i64::from(v), TimeUnit::Millisecond),
            )?,
            DataType::Time64(TimeUnit::Microsecond) => format_rows::<Time64MicrosecondType>(
                &val_array,
                &fmt_acc,
                &mut builder,
                time_fmt,
                |v| WideDateTimeFormatInput::from_time_ticks(v, TimeUnit::Microsecond),
            )?,
            DataType::Time64(TimeUnit::Nanosecond) => format_rows::<Time64NanosecondType>(
                &val_array,
                &fmt_acc,
                &mut builder,
                time_fmt,
                |v| WideDateTimeFormatInput::from_time_ticks(v, TimeUnit::Nanosecond),
            )?,
            other => {
                return exec_err!(
                    "spark_date_format: expected date, timestamp, or time input, got {other}"
                );
            }
        }

        let out = builder.finish();
        if all_scalar {
            Ok(ColumnarValue::Scalar(ScalarValue::try_from_array(&out, 0)?))
        } else {
            Ok(ColumnarValue::Array(Arc::new(out)))
        }
    }
}

fn format_rows<'a, 'z, T: ArrowPrimitiveType>(
    array: &ArrayRef,
    fmt_acc: &'a StringArgAccessor,
    builder: &mut StringBuilder,
    compile_fn: fn(&str) -> Result<Arc<DateTimeFormat>>,
    mut build_input: impl FnMut(T::Native) -> Result<WideDateTimeFormatInput<'z>>,
) -> Result<()> {
    let arr = array
        .as_primitive_opt::<T>()
        .ok_or_else(|| exec_datafusion_err!("expected {} array", T::DATA_TYPE))?;

    if let StringArgAccessor::Scalar { value, .. } = fmt_acc {
        let Some(pattern) = value else {
            for _ in 0..arr.len() {
                builder.append_null();
            }
            return Ok(());
        };
        let compiled_fmt = compile_fn(pattern)?;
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

    let mut last: Option<(&'a str, Arc<DateTimeFormat>)> = None;
    for i in 0..arr.len() {
        if arr.is_null(i) {
            builder.append_null();
            continue;
        }
        let Some(pattern) = fmt_acc.value_at(i) else {
            builder.append_null();
            continue;
        };
        if !matches!(&last, Some((prev, _)) if prev.as_bytes() == pattern.as_bytes()) {
            last = Some((pattern, compile_fn(pattern)?));
        }
        if let Some((_, compiled_fmt)) = &last {
            compiled_fmt.write_into(build_input(arr.value(i))?, builder)?;
            builder.append_value("");
        }
    }
    Ok(())
}
