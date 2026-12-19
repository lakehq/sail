// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use arrow::array::{Array, ArrayRef, AsArray, Int64Array, PrimitiveBuilder};
use arrow::datatypes::{
    DataType, Date32Type, Date64Type, Field, FieldRef, Int64Type, Time32MillisecondType,
    Time32SecondType, Time64MicrosecondType, Time64NanosecondType, TimeUnit,
    TimestampMicrosecondType,
};
use datafusion_common::{Result, ScalarValue, exec_datafusion_err, exec_err, internal_err};
use datafusion_expr::{
    ColumnarValue, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDFImpl, Signature, Volatility,
};
use sail_common::datetime::calendar::civil_to_micros_i128;
use sail_common::datetime::timezone::SparkTimeZone;
use sail_common::utils::datetime::{MICROS_PER_DAY, MICROS_PER_MINUTE, MICROS_PER_SECOND};
use sail_common_datafusion::data_type::unpacked_values_nullable;
use sail_common_datafusion::session::time_zone::session_spark_time_zone;

use crate::scalar::datetime::make_date::{
    decimal_sec_arg_forces_nullable, extract_decimal_sec_arg, extract_int32_arg, finish_columnar,
    int32_arg_forces_nullable, unwrap_encoded_array,
};
use crate::scalar::datetime::utils::exec::StringColumnAccessor;

const MIN_SPARK_YEAR: i32 = -999_999_999;
const MAX_SPARK_YEAR: i32 = 999_999_999;
const SECONDS_PRECISION: u8 = 16;
const SECONDS_SCALE: i8 = 6;

/// Spark-compatible `make_timestamp*` / `try_make_timestamp*` (`tag 132`, 1/2/3/6/7-arg).
#[derive(Debug, PartialEq, Eq, Hash)]
pub struct MakeTimestamp {
    timezone: Option<Arc<str>>,
    is_ltz: bool,
    ansi_mode: bool,
    is_try: bool,
    signature: Signature,
}

impl MakeTimestamp {
    pub fn new(timezone: Option<Arc<str>>, is_ltz: bool, ansi_mode: bool, is_try: bool) -> Self {
        Self {
            timezone,
            is_ltz,
            ansi_mode,
            is_try,
            signature: Signature::variadic_any(Volatility::Immutable),
        }
    }

    pub fn timezone(&self) -> Option<&str> {
        self.timezone.as_deref()
    }

    pub fn timezone_arc(&self) -> Option<&Arc<str>> {
        self.timezone.as_ref()
    }

    pub fn is_ltz(&self) -> bool {
        self.is_ltz
    }

    pub fn ansi_mode(&self) -> bool {
        self.ansi_mode
    }

    pub fn is_try(&self) -> bool {
        self.is_try
    }

    fn resolve_default_timezone(
        &self,
        config_options: &datafusion_common::config::ConfigOptions,
    ) -> Result<SparkTimeZone> {
        match self.timezone.as_deref() {
            Some(tz) => SparkTimeZone::parse(tz).map_err(|e| exec_datafusion_err!("{e}")),
            None => Ok(session_spark_time_zone(config_options)),
        }
    }
}

impl ScalarUDFImpl for MakeTimestamp {
    fn name(&self) -> &str {
        match (self.is_ltz, self.is_try) {
            (true, false) => "make_timestamp_ltz",
            (true, true) => "try_make_timestamp_ltz",
            (false, false) => "make_timestamp_ntz",
            (false, true) => "try_make_timestamp_ntz",
        }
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
        let any_nullable = args.arg_fields.iter().any(|f| {
            f.is_nullable() || f.data_type().is_null() || unpacked_values_nullable(f.data_type())
        });
        let nullable = match args.arg_fields.len() {
            2 if !self.is_ltz => true,
            1..=3 => any_nullable,
            6 | 7 => {
                if self.ansi_mode && !self.is_try {
                    any_nullable || component_args_force_nullable(args.arg_fields)
                } else {
                    true
                }
            }
            n => {
                return exec_err!(
                    "`{}` expects 1, 2, 3, 6, or 7 arguments, got {n}",
                    self.name()
                );
            }
        };
        let dt = DataType::Timestamp(TimeUnit::Microsecond, self.is_ltz.then(|| Arc::from("UTC")));
        Ok(Arc::new(Field::new(self.name(), dt, nullable)))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let ScalarFunctionArgs {
            args,
            number_rows,
            config_options,
            ..
        } = args;

        if !matches!(args.len(), 1..=3 | 6 | 7) {
            return exec_err!(
                "`{}` expects 1, 2, 3, 6, or 7 arguments, got {}",
                self.name(),
                args.len()
            );
        }

        if number_rows == 0 {
            let arr = PrimitiveBuilder::<TimestampMicrosecondType>::with_capacity(0).finish();
            let out: ArrayRef = if self.is_ltz {
                Arc::new(arr.with_timezone("UTC"))
            } else {
                Arc::new(arr)
            };
            return Ok(ColumnarValue::Array(out));
        }

        let all_scalars = args.iter().all(|a| matches!(a, ColumnarValue::Scalar(_)));
        let eval_rows = if all_scalars { 1 } else { number_rows };

        let array: ArrayRef = match args.as_slice() {
            [date_arg] => {
                let days = extract_date_days_arg(date_arg, eval_rows)?;
                let default_tz = if self.is_ltz {
                    Some(self.resolve_default_timezone(&config_options)?)
                } else {
                    None
                };
                eval_from_date_time(
                    &days,
                    None,
                    None,
                    default_tz,
                    self.is_ltz,
                    self.is_try,
                    eval_rows,
                )?
            }
            [date_arg, time_arg] => {
                let days = extract_date_days_arg(date_arg, eval_rows)?;
                let times = extract_time_micros_arg(time_arg, eval_rows)?;
                let default_tz = if self.is_ltz {
                    Some(self.resolve_default_timezone(&config_options)?)
                } else {
                    None
                };
                eval_from_date_time(
                    &days,
                    Some(&times),
                    None,
                    default_tz,
                    self.is_ltz,
                    self.is_try,
                    eval_rows,
                )?
            }
            [date_arg, time_arg, tz_arg] => {
                let days = extract_date_days_arg(date_arg, eval_rows)?;
                let times = extract_time_micros_arg(time_arg, eval_rows)?;
                let tz_acc = StringColumnAccessor::try_from_columnar(tz_arg, eval_rows)?;
                eval_from_date_time(
                    &days,
                    Some(&times),
                    Some(&tz_acc),
                    None,
                    self.is_ltz,
                    self.is_try,
                    eval_rows,
                )?
            }
            [y_arg, m_arg, d_arg, h_arg, min_arg, sec_arg] => {
                let years = extract_int32_arg(y_arg, self.ansi_mode, eval_rows)?;
                let months = extract_int32_arg(m_arg, self.ansi_mode, eval_rows)?;
                let days = extract_int32_arg(d_arg, self.ansi_mode, eval_rows)?;
                let hours = extract_int32_arg(h_arg, self.ansi_mode, eval_rows)?;
                let mins = extract_int32_arg(min_arg, self.ansi_mode, eval_rows)?;
                let secs =
                    extract_decimal_sec_arg(sec_arg, SECONDS_PRECISION, self.ansi_mode, eval_rows)?;
                let default_tz = if self.is_ltz {
                    Some(self.resolve_default_timezone(&config_options)?)
                } else {
                    None
                };
                eval_from_components(
                    &TimestampComponentArrays {
                        years: &years,
                        months: &months,
                        days: &days,
                        hours: &hours,
                        mins: &mins,
                        secs: &secs,
                    },
                    None,
                    default_tz,
                    self.is_ltz,
                    self.ansi_mode && !self.is_try,
                    eval_rows,
                )?
            }
            [y_arg, m_arg, d_arg, h_arg, min_arg, sec_arg, tz_arg] => {
                let years = extract_int32_arg(y_arg, self.ansi_mode, eval_rows)?;
                let months = extract_int32_arg(m_arg, self.ansi_mode, eval_rows)?;
                let days = extract_int32_arg(d_arg, self.ansi_mode, eval_rows)?;
                let hours = extract_int32_arg(h_arg, self.ansi_mode, eval_rows)?;
                let mins = extract_int32_arg(min_arg, self.ansi_mode, eval_rows)?;
                let secs =
                    extract_decimal_sec_arg(sec_arg, SECONDS_PRECISION, self.ansi_mode, eval_rows)?;
                let tz_acc = StringColumnAccessor::try_from_columnar(tz_arg, eval_rows)?;
                eval_from_components(
                    &TimestampComponentArrays {
                        years: &years,
                        months: &months,
                        days: &days,
                        hours: &hours,
                        mins: &mins,
                        secs: &secs,
                    },
                    Some(&tz_acc),
                    None,
                    self.is_ltz,
                    self.ansi_mode && !self.is_try,
                    eval_rows,
                )?
            }
            _ => {
                return exec_err!(
                    "`{}` expects 1, 2, 3, 6, or 7 arguments, got {}",
                    self.name(),
                    args.len()
                );
            }
        };

        finish_columnar(array, all_scalars)
    }
}

fn component_args_force_nullable(fields: &[FieldRef]) -> bool {
    fields
        .iter()
        .take(5)
        .any(|f| int32_arg_forces_nullable(f.as_ref()))
        || fields
            .get(5)
            .is_some_and(|f| decimal_sec_arg_forces_nullable(f.as_ref(), SECONDS_PRECISION))
}

fn extract_date_days_arg(col: &ColumnarValue, number_rows: usize) -> Result<Int64Array> {
    let array = unwrap_encoded_array(col.to_array(number_rows)?)?;
    match array.data_type() {
        DataType::Null => Ok(Int64Array::new_null(number_rows)),
        DataType::Date32 => Ok(array.as_primitive::<Date32Type>().unary(i64::from)),
        DataType::Date64 => Ok(array
            .as_primitive::<Date64Type>()
            .unary(|ms| ms.div_euclid(86_400_000))),
        other => exec_err!("Unsupported date argument type: {other}"),
    }
}

fn extract_time_micros_arg(col: &ColumnarValue, number_rows: usize) -> Result<Int64Array> {
    let array = unwrap_encoded_array(col.to_array(number_rows)?)?;
    match array.data_type() {
        DataType::Null => Ok(Int64Array::new_null(number_rows)),
        DataType::Time32(TimeUnit::Second) => Ok(array
            .as_primitive::<Time32SecondType>()
            .unary(|s| i64::from(s) * 1_000_000)),
        DataType::Time32(TimeUnit::Millisecond) => Ok(array
            .as_primitive::<Time32MillisecondType>()
            .unary(|ms| i64::from(ms) * 1_000)),
        DataType::Time64(TimeUnit::Microsecond) => {
            Ok(array.as_primitive::<Time64MicrosecondType>().unary(|us| us))
        }
        DataType::Time64(TimeUnit::Nanosecond) => Ok(array
            .as_primitive::<Time64NanosecondType>()
            .unary(|ns| ns.div_euclid(1_000))),
        other => exec_err!("Unsupported time argument type: {other}"),
    }
}

fn eval_from_date_time(
    days: &arrow::array::PrimitiveArray<Int64Type>,
    times: Option<&arrow::array::PrimitiveArray<Int64Type>>,
    tz_acc: Option<&StringColumnAccessor<'_>>,
    default_tz: Option<SparkTimeZone>,
    is_ltz: bool,
    is_try: bool,
    eval_rows: usize,
) -> Result<ArrayRef> {
    let mut cached_tz: Option<(&str, SparkTimeZone)> = None;
    let mut builder = PrimitiveBuilder::<TimestampMicrosecondType>::with_capacity(eval_rows);

    for i in 0..eval_rows {
        if days.is_null(i) || times.is_some_and(|t| t.is_null(i)) {
            builder.append_null();
            continue;
        }
        let row_tz = if let Some(acc) = tz_acc {
            let Some(tz_str) = acc.value_at(i) else {
                builder.append_null();
                continue;
            };
            let parsed = match cached_tz {
                Some((prev_str, prev_tz)) if prev_str == tz_str => prev_tz,
                _ => {
                    let tz =
                        SparkTimeZone::parse(tz_str).map_err(|e| exec_datafusion_err!("{e}"))?;
                    cached_tz = Some((tz_str, tz));
                    tz
                }
            };
            Some(parsed)
        } else {
            default_tz
        };

        let d = days.value(i);
        let t = times.map_or(0_i64, |arr| arr.value(i));
        let local_micros = i128::from(d) * i128::from(MICROS_PER_DAY) + i128::from(t);

        if is_ltz {
            let Some(spark_tz) = row_tz else {
                return internal_err!("missing timezone for LTZ MakeTimestamp");
            };
            match spark_tz.local_to_utc_micros_i128(local_micros) {
                Some(utc_micros) => builder.append_value(utc_micros),
                None => {
                    return exec_err!(
                        "[DATETIME_OVERFLOW] Datetime operation overflow: long overflow."
                    );
                }
            }
        } else {
            match i64::try_from(local_micros) {
                Ok(micros) => builder.append_value(micros),
                Err(_) => {
                    if is_try {
                        builder.append_null();
                    } else {
                        return exec_err!(
                            "[DATETIME_OVERFLOW] Datetime operation overflow: long overflow."
                        );
                    }
                }
            }
        }
    }

    let arr = builder.finish();
    Ok(if is_ltz {
        Arc::new(arr.with_timezone("UTC"))
    } else {
        Arc::new(arr)
    })
}

struct TimestampComponentArrays<'a> {
    years: &'a arrow::array::Int32Array,
    months: &'a arrow::array::Int32Array,
    days: &'a arrow::array::Int32Array,
    hours: &'a arrow::array::Int32Array,
    mins: &'a arrow::array::Int32Array,
    secs: &'a arrow::array::Decimal128Array,
}

fn eval_from_components(
    components: &TimestampComponentArrays<'_>,
    tz_acc: Option<&StringColumnAccessor<'_>>,
    default_tz: Option<SparkTimeZone>,
    is_ltz: bool,
    fail_on_error: bool,
    eval_rows: usize,
) -> Result<ArrayRef> {
    let TimestampComponentArrays {
        years,
        months,
        days,
        hours,
        mins,
        secs,
    } = components;
    let mut cached_tz: Option<(&str, SparkTimeZone)> = None;
    let mut builder = PrimitiveBuilder::<TimestampMicrosecondType>::with_capacity(eval_rows);

    for i in 0..eval_rows {
        if years.is_null(i)
            || months.is_null(i)
            || days.is_null(i)
            || hours.is_null(i)
            || mins.is_null(i)
            || secs.is_null(i)
        {
            builder.append_null();
            continue;
        }
        // D3 & D9 #1: Check tz NULL first, then validate tz BEFORE checking calendar field bounds
        // (even when `!is_ltz` on 7-arg `make_timestamp` under `timestampType = TIMESTAMP_NTZ`!).
        let row_tz = if let Some(acc) = tz_acc {
            let Some(tz_str) = acc.value_at(i) else {
                builder.append_null();
                continue;
            };
            let parsed = match cached_tz {
                Some((prev_str, prev_tz)) if prev_str == tz_str => prev_tz,
                _ => {
                    let tz =
                        SparkTimeZone::parse(tz_str).map_err(|e| exec_datafusion_err!("{e}"))?;
                    cached_tz = Some((tz_str, tz));
                    tz
                }
            };
            Some(parsed)
        } else {
            default_tz
        };

        let year = years.value(i);
        let month = months.value(i);
        let day = days.value(i);
        let hour = hours.value(i);
        let min = mins.value(i);
        let sec_unscaled = secs.value(i);

        let local_micros = match components_to_local_micros_i128(
            year,
            month,
            day,
            hour,
            min,
            sec_unscaled,
            fail_on_error,
        )? {
            Some(us) => us,
            None => {
                builder.append_null();
                continue;
            }
        };

        if is_ltz {
            let Some(spark_tz) = row_tz else {
                return internal_err!("missing timezone for LTZ MakeTimestamp");
            };
            match spark_tz.local_to_utc_micros_i128(local_micros) {
                Some(utc_micros) => builder.append_value(utc_micros),
                None => {
                    return exec_err!(
                        "[DATETIME_OVERFLOW] Datetime operation overflow: long overflow."
                    );
                }
            }
        } else {
            match i64::try_from(local_micros) {
                Ok(micros) => builder.append_value(micros),
                Err(_) => {
                    return exec_err!(
                        "[DATETIME_OVERFLOW] Datetime operation overflow: long overflow."
                    );
                }
            }
        }
    }

    let arr = builder.finish();
    Ok(if is_ltz {
        Arc::new(arr.with_timezone("UTC"))
    } else {
        Arc::new(arr)
    })
}

fn components_to_local_micros_i128(
    year: i32,
    month: i32,
    day: i32,
    hour: i32,
    min: i32,
    sec_unscaled: i128,
    fail_on_error: bool,
) -> Result<Option<i128>> {
    let scale = i128::from(MICROS_PER_SECOND);
    let full_secs = sec_unscaled.div_euclid(scale);
    let micros = sec_unscaled.rem_euclid(scale);

    if full_secs == 60 && micros != 0 {
        if fail_on_error {
            let formatted =
                ScalarValue::Decimal128(Some(sec_unscaled), SECONDS_PRECISION, SECONDS_SCALE);
            return exec_err!(
                "[INVALID_FRACTION_OF_SECOND] The fraction of sec must be zero. Valid range is [0, 60]. Got: {formatted}."
            );
        }
        return Ok(None);
    }

    if !(MIN_SPARK_YEAR..=MAX_SPARK_YEAR).contains(&year) {
        if fail_on_error {
            return exec_err!(
                "[DATETIME_FIELD_OUT_OF_BOUNDS.WITHOUT_SUGGESTION] Invalid value for Year (valid values {MIN_SPARK_YEAR} - {MAX_SPARK_YEAR}): {year}"
            );
        }
        return Ok(None);
    }
    let Ok(month_u8) = u8::try_from(month) else {
        if fail_on_error {
            return exec_err!(
                "[DATETIME_FIELD_OUT_OF_BOUNDS.WITHOUT_SUGGESTION] Invalid value for MonthOfYear (valid values 1 - 12): {month}"
            );
        }
        return Ok(None);
    };
    if !(1..=12).contains(&month_u8) {
        if fail_on_error {
            return exec_err!(
                "[DATETIME_FIELD_OUT_OF_BOUNDS.WITHOUT_SUGGESTION] Invalid value for MonthOfYear (valid values 1 - 12): {month}"
            );
        }
        return Ok(None);
    }
    let Ok(day_u8) = u8::try_from(day) else {
        if fail_on_error {
            return exec_err!(
                "[DATETIME_FIELD_OUT_OF_BOUNDS.WITHOUT_SUGGESTION] Invalid value for DayOfMonth (valid values 1 - 28/31): {day}"
            );
        }
        return Ok(None);
    };
    if !(1..=31).contains(&day_u8) {
        if fail_on_error {
            return exec_err!(
                "[DATETIME_FIELD_OUT_OF_BOUNDS.WITHOUT_SUGGESTION] Invalid value for DayOfMonth (valid values 1 - 28/31): {day}"
            );
        }
        return Ok(None);
    }
    let Ok(hour_u8) = u8::try_from(hour) else {
        if fail_on_error {
            return exec_err!(
                "[DATETIME_FIELD_OUT_OF_BOUNDS.WITHOUT_SUGGESTION] Invalid value for HourOfDay (valid values 0 - 23): {hour}"
            );
        }
        return Ok(None);
    };
    if hour_u8 >= 24 {
        if fail_on_error {
            return exec_err!(
                "[DATETIME_FIELD_OUT_OF_BOUNDS.WITHOUT_SUGGESTION] Invalid value for HourOfDay (valid values 0 - 23): {hour}"
            );
        }
        return Ok(None);
    }
    let Ok(min_u8) = u8::try_from(min) else {
        if fail_on_error {
            return exec_err!(
                "[DATETIME_FIELD_OUT_OF_BOUNDS.WITHOUT_SUGGESTION] Invalid value for MinuteOfHour (valid values 0 - 59): {min}"
            );
        }
        return Ok(None);
    };
    if min_u8 >= 60 {
        if fail_on_error {
            return exec_err!(
                "[DATETIME_FIELD_OUT_OF_BOUNDS.WITHOUT_SUGGESTION] Invalid value for MinuteOfHour (valid values 0 - 59): {min}"
            );
        }
        return Ok(None);
    }
    if !(0..=60).contains(&full_secs) {
        if fail_on_error {
            let trunc_secs = sec_unscaled / scale;
            return exec_err!(
                "[DATETIME_FIELD_OUT_OF_BOUNDS.WITHOUT_SUGGESTION] Invalid value for SecondOfMinute (valid values 0 - 59): {trunc_secs}"
            );
        }
        return Ok(None);
    }

    let micros_u32 = u32::try_from(micros).unwrap_or(0);
    if full_secs == 60 {
        let Some(base) =
            civil_to_micros_i128(i64::from(year), month_u8, day_u8, hour_u8, min_u8, 0, 0)
        else {
            if fail_on_error {
                return exec_err!(
                    "[DATETIME_FIELD_OUT_OF_BOUNDS.WITHOUT_SUGGESTION] Invalid date: {year}-{month:02}-{day:02}"
                );
            }
            return Ok(None);
        };
        return Ok(base.checked_add(i128::from(MICROS_PER_MINUTE)));
    }

    let sec_u8 = u8::try_from(full_secs).unwrap_or(0);
    let Some(us) = civil_to_micros_i128(
        i64::from(year),
        month_u8,
        day_u8,
        hour_u8,
        min_u8,
        sec_u8,
        micros_u32,
    ) else {
        if fail_on_error {
            return exec_err!(
                "[DATETIME_FIELD_OUT_OF_BOUNDS.WITHOUT_SUGGESTION] Invalid date: {year}-{month:02}-{day:02}"
            );
        }
        return Ok(None);
    };
    Ok(Some(us))
}
