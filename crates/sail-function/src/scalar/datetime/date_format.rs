// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use datafusion::arrow::array::{
    Array, ArrowPrimitiveType, AsArray, PrimitiveArray, StringBuilder, new_empty_array,
    new_null_array,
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
use sail_common::datetime::calendar::{MILLIS_PER_SECOND, NANOS_PER_SECOND};
use sail_common::datetime::timezone::SparkTimeZone;
use sail_common_datafusion::data_type::{unpacked_values_nullable, unwrap_dictionary_and_ree};
use sail_common_datafusion::utils::items::ItemTaker;

use crate::scalar::datetime::convert_tz::unpack_if_encoded;
use crate::scalar::datetime::utils::exec::{
    StringColumnAccessor, StringMetadataCache, is_empty_or_any_all_null,
};
use crate::scalar::datetime::utils::format::{DateTimeFormat, WideDateTimeFormatInput};

#[derive(Debug, PartialEq, Eq, Hash)]
pub struct DateFormat {
    session_timezone: Arc<str>,
    nullable: bool,
    signature: Signature,
}

impl DateFormat {
    pub fn new(session_timezone: Arc<str>) -> Self {
        Self {
            session_timezone,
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

        // Lazy D2: never compile format patterns or session timezones when data or format has
        // zero non-null pairs.
        if is_empty_or_any_all_null(rows, &[&value_arg, &format_arg]) {
            return if all_scalar {
                Ok(ColumnarValue::Scalar(ScalarValue::Utf8(None)))
            } else {
                Ok(ColumnarValue::Array(new_null_array(&DataType::Utf8, rows)))
            };
        }

        let val_dt = value_arg.data_type();
        let leaf_dt = unwrap_dictionary_and_ree(&val_dt).clone();
        let val_array = unpack_if_encoded(&value_arg.to_array(rows)?)?;
        let fmt_acc = StringColumnAccessor::try_from_columnar(&format_arg, val_array.len())?;
        if val_array.len() != fmt_acc.len() {
            return exec_err!(
                "spark_date_format: timestamp and format arrays must have the same length"
            );
        }
        let mut fmt_cache = StringMetadataCache::<DateTimeFormat>::new(&fmt_acc);
        let mut builder =
            StringBuilder::with_capacity(val_array.len(), val_array.len().saturating_mul(24));
        let raw_tz_id = self.session_timezone.as_ref();

        match &leaf_dt {
            DataType::Date32 => {
                let arr = val_array
                    .as_primitive_opt::<Date32Type>()
                    .ok_or_else(|| exec_datafusion_err!("expected Date32Array"))?;
                format_primitive_rows(
                    arr,
                    &fmt_acc,
                    &mut fmt_cache,
                    &mut builder,
                    DateTimeFormat::for_formatting,
                    WideDateTimeFormatInput::from_date32,
                )?;
            }
            DataType::Date64 => {
                let arr = val_array
                    .as_primitive_opt::<Date64Type>()
                    .ok_or_else(|| exec_datafusion_err!("expected Date64Array"))?;
                format_primitive_rows(
                    arr,
                    &fmt_acc,
                    &mut fmt_cache,
                    &mut builder,
                    DateTimeFormat::for_formatting,
                    WideDateTimeFormatInput::from_date64,
                )?;
            }
            DataType::Timestamp(unit, Some(_)) => {
                let zone =
                    SparkTimeZone::parse(raw_tz_id).map_err(|e| exec_datafusion_err!("{e}"))?;
                match unit {
                    TimeUnit::Second => {
                        let arr = val_array
                            .as_primitive_opt::<TimestampSecondType>()
                            .ok_or_else(|| exec_datafusion_err!("expected TimestampSecondArray"))?;
                        format_primitive_rows(
                            arr,
                            &fmt_acc,
                            &mut fmt_cache,
                            &mut builder,
                            DateTimeFormat::for_formatting,
                            |ticks| {
                                WideDateTimeFormatInput::from_utc_ticks(
                                    ticks,
                                    TimeUnit::Second,
                                    zone,
                                    raw_tz_id,
                                )
                            },
                        )?;
                    }
                    TimeUnit::Millisecond => {
                        let arr = val_array
                            .as_primitive_opt::<TimestampMillisecondType>()
                            .ok_or_else(|| {
                                exec_datafusion_err!("expected TimestampMillisecondArray")
                            })?;
                        format_primitive_rows(
                            arr,
                            &fmt_acc,
                            &mut fmt_cache,
                            &mut builder,
                            DateTimeFormat::for_formatting,
                            |ticks| {
                                WideDateTimeFormatInput::from_utc_ticks(
                                    ticks,
                                    TimeUnit::Millisecond,
                                    zone,
                                    raw_tz_id,
                                )
                            },
                        )?;
                    }
                    TimeUnit::Microsecond => {
                        let arr = val_array
                            .as_primitive_opt::<TimestampMicrosecondType>()
                            .ok_or_else(|| {
                                exec_datafusion_err!("expected TimestampMicrosecondArray")
                            })?;
                        format_primitive_rows(
                            arr,
                            &fmt_acc,
                            &mut fmt_cache,
                            &mut builder,
                            DateTimeFormat::for_formatting,
                            |ticks| {
                                WideDateTimeFormatInput::from_utc_ticks(
                                    ticks,
                                    TimeUnit::Microsecond,
                                    zone,
                                    raw_tz_id,
                                )
                            },
                        )?;
                    }
                    TimeUnit::Nanosecond => {
                        let arr = val_array
                            .as_primitive_opt::<TimestampNanosecondType>()
                            .ok_or_else(|| {
                                exec_datafusion_err!("expected TimestampNanosecondArray")
                            })?;
                        format_primitive_rows(
                            arr,
                            &fmt_acc,
                            &mut fmt_cache,
                            &mut builder,
                            DateTimeFormat::for_formatting,
                            |ticks| {
                                WideDateTimeFormatInput::from_utc_ticks(
                                    ticks,
                                    TimeUnit::Nanosecond,
                                    zone,
                                    raw_tz_id,
                                )
                            },
                        )?;
                    }
                }
            }
            DataType::Timestamp(unit, None) => match unit {
                TimeUnit::Second => {
                    let arr = val_array
                        .as_primitive_opt::<TimestampSecondType>()
                        .ok_or_else(|| exec_datafusion_err!("expected TimestampSecondArray"))?;
                    format_primitive_rows(
                        arr,
                        &fmt_acc,
                        &mut fmt_cache,
                        &mut builder,
                        DateTimeFormat::for_formatting,
                        |ticks| WideDateTimeFormatInput::from_ntz_ticks(ticks, TimeUnit::Second),
                    )?;
                }
                TimeUnit::Millisecond => {
                    let arr = val_array
                        .as_primitive_opt::<TimestampMillisecondType>()
                        .ok_or_else(|| {
                            exec_datafusion_err!("expected TimestampMillisecondArray")
                        })?;
                    format_primitive_rows(
                        arr,
                        &fmt_acc,
                        &mut fmt_cache,
                        &mut builder,
                        DateTimeFormat::for_formatting,
                        |ticks| {
                            WideDateTimeFormatInput::from_ntz_ticks(ticks, TimeUnit::Millisecond)
                        },
                    )?;
                }
                TimeUnit::Microsecond => {
                    let arr = val_array
                        .as_primitive_opt::<TimestampMicrosecondType>()
                        .ok_or_else(|| {
                            exec_datafusion_err!("expected TimestampMicrosecondArray")
                        })?;
                    format_primitive_rows(
                        arr,
                        &fmt_acc,
                        &mut fmt_cache,
                        &mut builder,
                        DateTimeFormat::for_formatting,
                        |ticks| {
                            WideDateTimeFormatInput::from_ntz_ticks(ticks, TimeUnit::Microsecond)
                        },
                    )?;
                }
                TimeUnit::Nanosecond => {
                    let arr = val_array
                        .as_primitive_opt::<TimestampNanosecondType>()
                        .ok_or_else(|| exec_datafusion_err!("expected TimestampNanosecondArray"))?;
                    format_primitive_rows(
                        arr,
                        &fmt_acc,
                        &mut fmt_cache,
                        &mut builder,
                        DateTimeFormat::for_formatting,
                        |ticks| {
                            WideDateTimeFormatInput::from_ntz_ticks(ticks, TimeUnit::Nanosecond)
                        },
                    )?;
                }
            },
            DataType::Time32(TimeUnit::Second) => {
                let arr = val_array
                    .as_primitive_opt::<Time32SecondType>()
                    .ok_or_else(|| exec_datafusion_err!("expected Time32SecondArray"))?;
                format_primitive_rows(
                    arr,
                    &fmt_acc,
                    &mut fmt_cache,
                    &mut builder,
                    DateTimeFormat::for_time_formatting,
                    |secs| {
                        let nanos = i64::from(secs).checked_mul(NANOS_PER_SECOND).ok_or_else(
                            || {
                                exec_datafusion_err!(
                                    "spark_date_format: Time32(Second) value {secs} overflows nanoseconds"
                                )
                            },
                        )?;
                        WideDateTimeFormatInput::from_time_nanos(nanos)
                    },
                )?;
            }
            DataType::Time32(TimeUnit::Millisecond) => {
                let arr = val_array
                    .as_primitive_opt::<Time32MillisecondType>()
                    .ok_or_else(|| exec_datafusion_err!("expected Time32MillisecondArray"))?;
                format_primitive_rows(
                    arr,
                    &fmt_acc,
                    &mut fmt_cache,
                    &mut builder,
                    DateTimeFormat::for_time_formatting,
                    |millis| {
                        let nanos = i64::from(millis)
                            .checked_mul(NANOS_PER_SECOND / MILLIS_PER_SECOND)
                            .ok_or_else(|| {
                                exec_datafusion_err!(
                                    "spark_date_format: Time32(Millisecond) value {millis} overflows nanoseconds"
                                )
                            })?;
                        WideDateTimeFormatInput::from_time_nanos(nanos)
                    },
                )?;
            }
            DataType::Time64(TimeUnit::Microsecond) => {
                let arr = val_array
                    .as_primitive_opt::<Time64MicrosecondType>()
                    .ok_or_else(|| exec_datafusion_err!("expected Time64MicrosecondArray"))?;
                format_primitive_rows(
                    arr,
                    &fmt_acc,
                    &mut fmt_cache,
                    &mut builder,
                    DateTimeFormat::for_time_formatting,
                    |micros| {
                        let nanos = micros.checked_mul(1_000).ok_or_else(|| {
                            exec_datafusion_err!(
                                "spark_date_format: Time64(Microsecond) value {micros} overflows nanoseconds"
                            )
                        })?;
                        WideDateTimeFormatInput::from_time_nanos(nanos)
                    },
                )?;
            }
            DataType::Time64(TimeUnit::Nanosecond) => {
                let arr = val_array
                    .as_primitive_opt::<Time64NanosecondType>()
                    .ok_or_else(|| exec_datafusion_err!("expected Time64NanosecondArray"))?;
                format_primitive_rows(
                    arr,
                    &fmt_acc,
                    &mut fmt_cache,
                    &mut builder,
                    DateTimeFormat::for_time_formatting,
                    WideDateTimeFormatInput::from_time_nanos,
                )?;
            }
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

fn format_primitive_rows<'a, 'z, T>(
    arr: &PrimitiveArray<T>,
    fmt_acc: &StringColumnAccessor<'a>,
    fmt_cache: &mut StringMetadataCache<'a, DateTimeFormat>,
    builder: &mut StringBuilder,
    mut compile_fn: impl FnMut(&'a str) -> Result<DateTimeFormat>,
    mut build_input: impl FnMut(T::Native) -> Result<WideDateTimeFormatInput<'z>>,
) -> Result<()>
where
    T: ArrowPrimitiveType,
{
    for i in 0..arr.len() {
        if arr.is_null(i) || fmt_acc.is_null_at(i) {
            builder.append_null();
            continue;
        }
        let Some(compiled_fmt) = fmt_cache.get_or_try_parse(fmt_acc, i, &mut compile_fn)? else {
            builder.append_null();
            continue;
        };
        let input = build_input(arr.value(i))?;
        compiled_fmt.write_into(input, builder)?;
        builder.append_value("");
    }
    Ok(())
}

/// Intra-crate `M6` compatibility shim retained for `to_json` until `M6` #1 migrates structured
/// writers directly onto `WideDateTimeFormatInput` + `DateTimeFormat::write_into`.
pub(crate) fn format_timestamp_value(
    value: i64,
    time_unit: &TimeUnit,
    tz: Option<&Arc<str>>,
    format: &DateTimeFormat,
) -> Result<String> {
    let input = match tz {
        Some(tz_str) => {
            let zone = SparkTimeZone::parse(tz_str).map_err(|e| exec_datafusion_err!("{e}"))?;
            WideDateTimeFormatInput::from_utc_ticks(value, *time_unit, zone, tz_str.as_ref())?
        }
        None => WideDateTimeFormatInput::from_ntz_ticks(value, *time_unit)?,
    };
    format.format_wide(input)
}
