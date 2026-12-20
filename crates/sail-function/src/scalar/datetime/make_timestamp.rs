// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use arrow::array::{Array, ArrayRef, AsArray, Int64Array, PrimitiveBuilder};
use arrow::datatypes::{
    DataType, Date32Type, Date64Type, Field, FieldRef, TimeUnit, TimestampMicrosecondType,
};
use datafusion_common::{Result, ScalarValue, exec_datafusion_err, exec_err, internal_err};
use datafusion_expr::{
    ColumnarValue, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDFImpl, Signature, Volatility,
};
use sail_common::datetime::calendar::{
    MICROS_PER_DAY, MICROS_PER_MILLI, MICROS_PER_MINUTE, MICROS_PER_SECOND, MILLIS_PER_DAY,
    NANOS_PER_MICRO, civil_to_micros_i128,
};
use sail_common::datetime::timezone::SparkTimeZone;
use sail_common_datafusion::data_type::{unpacked_values_nullable, unwrap_dictionary_and_ree};
use sail_common_datafusion::session::time_zone::session_spark_time_zone;

use crate::scalar::datetime::make_date::{
    decimal_sec_arg_forces_nullable, finish_columnar, int32_arg_forces_nullable,
    to_decimal128_sec_col, to_int32_col,
};
use crate::scalar::datetime::utils::common::{
    StrMemo, StringArgAccessor, parse_spark_tz_cached, strip_dict_and_ree, unpack_array_if_encoded,
    with_time_array,
};

const MIN_SPARK_YEAR: i32 = -999_999_999;
const MAX_SPARK_YEAR: i32 = 999_999_999;
const SECONDS_PRECISION: u8 = 16;
const SECONDS_SCALE: i8 = 6;

/// Spark-compatible `make_timestamp*` / `try_make_timestamp*` (1/2/3/6/7-arg).
#[derive(Debug, PartialEq, Eq, Hash)]
pub struct MakeTimestamp {
    timezone: Option<Arc<str>>,
    parsed_timezone: Option<SparkTimeZone>,
    is_ltz: bool,
    ansi_mode: bool,
    is_try: bool,
    signature: Signature,
}

impl MakeTimestamp {
    pub fn new(timezone: Option<Arc<str>>, is_ltz: bool, ansi_mode: bool, is_try: bool) -> Self {
        let parsed_timezone = timezone
            .as_deref()
            .and_then(|s| SparkTimeZone::parse(s).ok());
        Self {
            timezone,
            parsed_timezone,
            is_ltz,
            ansi_mode,
            is_try,
            signature: Signature::user_defined(Volatility::Immutable),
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
        if let Some(tz) = self.parsed_timezone {
            return Ok(tz);
        }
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

    fn coerce_types(&self, arg_types: &[DataType]) -> Result<Vec<DataType>> {
        let date_dt = |dt: &DataType| match unwrap_dictionary_and_ree(dt) {
            DataType::Date32 | DataType::Date64 => strip_dict_and_ree(dt),
            _ => DataType::Date32,
        };
        let time_dt = |dt: &DataType| match unwrap_dictionary_and_ree(dt) {
            DataType::Time32(TimeUnit::Second | TimeUnit::Millisecond)
            | DataType::Time64(TimeUnit::Microsecond | TimeUnit::Nanosecond) => {
                strip_dict_and_ree(dt)
            }
            _ => DataType::Time64(TimeUnit::Microsecond),
        };
        let str_dt = |dt: &DataType| match unwrap_dictionary_and_ree(dt) {
            leaf if leaf.is_string() => strip_dict_and_ree(dt),
            _ => DataType::Utf8,
        };
        match arg_types {
            [d] => Ok(vec![date_dt(d)]),
            [d, t] => Ok(vec![date_dt(d), time_dt(t)]),
            [d, t, z] => Ok(vec![date_dt(d), time_dt(t), str_dt(z)]),
            [_, _, _, _, _, _] => Ok(vec![
                DataType::Int32,
                DataType::Int32,
                DataType::Int32,
                DataType::Int32,
                DataType::Int32,
                DataType::Decimal128(SECONDS_PRECISION, SECONDS_SCALE),
            ]),
            [_, _, _, _, _, _, z] => Ok(vec![
                DataType::Int32,
                DataType::Int32,
                DataType::Int32,
                DataType::Int32,
                DataType::Int32,
                DataType::Decimal128(SECONDS_PRECISION, SECONDS_SCALE),
                str_dt(z),
            ]),
            _ => exec_err!(
                "`{}` expects 1, 2, 3, 6, or 7 arguments, got {}",
                self.name(),
                arg_types.len()
            ),
        }
    }

    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<FieldRef> {
        let any_nullable = args.arg_fields.iter().any(|f| {
            f.is_nullable() || f.data_type().is_null() || unpacked_values_nullable(f.data_type())
        });
        let nullable = match args.arg_fields.len() {
            2 if !self.is_ltz => true,
            1..=3 => any_nullable,
            6 | 7 => {
                !(self.ansi_mode && !self.is_try)
                    || any_nullable
                    || args
                        .arg_fields
                        .iter()
                        .take(5)
                        .any(|f| int32_arg_forces_nullable(f.as_ref()))
                    || args.arg_fields.get(5).is_some_and(|f| {
                        decimal_sec_arg_forces_nullable(f.as_ref(), SECONDS_PRECISION)
                    })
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
            let empty = PrimitiveBuilder::<TimestampMicrosecondType>::with_capacity(0).finish();
            return Ok(ColumnarValue::Array(if self.is_ltz {
                Arc::new(empty.with_timezone("UTC"))
            } else {
                Arc::new(empty)
            }));
        }

        let all_scalars = args.iter().all(|a| matches!(a, ColumnarValue::Scalar(_)));
        let eval_rows = if all_scalars { 1 } else { number_rows };
        let default_tz = (self.is_ltz && !matches!(args.len(), 3 | 7))
            .then(|| self.resolve_default_timezone(&config_options))
            .transpose()?;
        let mut tz_memo = StrMemo::<SparkTimeZone>::new();
        let mut builder = PrimitiveBuilder::<TimestampMicrosecondType>::with_capacity(eval_rows);

        match args.as_slice() {
            [date_arg, rest @ ..] if rest.len() <= 2 => {
                let days = extract_date_days_arg(date_arg, eval_rows)?;
                let times = rest
                    .first()
                    .map(|a| extract_time_micros_arg(a, eval_rows))
                    .transpose()?;
                let tz_acc = rest
                    .get(1)
                    .map(|a| StringArgAccessor::try_from_columnar(a, eval_rows))
                    .transpose()?;
                for i in 0..eval_rows {
                    if days.is_null(i) || times.as_ref().is_some_and(|t| t.is_null(i)) {
                        builder.append_null();
                        continue;
                    }
                    let Some(row_tz) =
                        resolve_row_tz(tz_acc.as_ref(), default_tz, i, &mut tz_memo)?
                    else {
                        builder.append_null();
                        continue;
                    };
                    let local_us = i128::from(days.value(i)) * i128::from(MICROS_PER_DAY)
                        + i128::from(times.as_ref().map_or(0_i64, |arr| arr.value(i)));
                    append_local_micros(
                        &mut builder,
                        local_us,
                        row_tz,
                        self.is_ltz,
                        !self.is_ltz && self.is_try,
                    )?;
                }
            }
            [y_arg, m_arg, d_arg, h_arg, min_arg, sec_arg, rest @ ..] if rest.len() <= 1 => {
                let years = to_int32_col(y_arg, eval_rows, self.name())?;
                let months = to_int32_col(m_arg, eval_rows, self.name())?;
                let days = to_int32_col(d_arg, eval_rows, self.name())?;
                let hours = to_int32_col(h_arg, eval_rows, self.name())?;
                let mins = to_int32_col(min_arg, eval_rows, self.name())?;
                let secs =
                    to_decimal128_sec_col(sec_arg, SECONDS_PRECISION, eval_rows, self.name())?;
                let tz_acc = rest
                    .first()
                    .map(|a| StringArgAccessor::try_from_columnar(a, eval_rows))
                    .transpose()?;
                let fail_on_error = self.ansi_mode && !self.is_try;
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
                    // Validate explicit tz BEFORE calendar field bounds (even when `!is_ltz`).
                    let Some(row_tz) =
                        resolve_row_tz(tz_acc.as_ref(), default_tz, i, &mut tz_memo)?
                    else {
                        builder.append_null();
                        continue;
                    };
                    let Some(local_us) = components_to_local_micros_i128(
                        years.value(i),
                        months.value(i),
                        days.value(i),
                        hours.value(i),
                        mins.value(i),
                        secs.value(i),
                        fail_on_error,
                    )?
                    else {
                        builder.append_null();
                        continue;
                    };
                    append_local_micros(&mut builder, local_us, row_tz, self.is_ltz, false)?;
                }
            }
            _ => {
                return exec_err!(
                    "`{}` expects 1, 2, 3, 6, or 7 arguments, got {}",
                    self.name(),
                    args.len()
                );
            }
        }

        let arr = builder.finish();
        let out: ArrayRef = if self.is_ltz {
            Arc::new(arr.with_timezone("UTC"))
        } else {
            Arc::new(arr)
        };
        finish_columnar(out, all_scalars)
    }
}

/// Returns `Ok(None)` when an explicit timezone column value is NULL on row `i`.
fn resolve_row_tz(
    tz_acc: Option<&StringArgAccessor>,
    default_tz: Option<SparkTimeZone>,
    row: usize,
    tz_memo: &mut StrMemo<SparkTimeZone>,
) -> Result<Option<Option<SparkTimeZone>>> {
    match tz_acc {
        Some(acc) => match acc.value_at(row) {
            Some(tz_str) => Ok(Some(Some(parse_spark_tz_cached(tz_memo, tz_str)?))),
            None => Ok(None),
        },
        None => Ok(Some(default_tz)),
    }
}

fn extract_date_days_arg(col: &ColumnarValue, number_rows: usize) -> Result<Int64Array> {
    let array = unpack_array_if_encoded(&col.to_array(number_rows)?)?;
    match array.data_type() {
        DataType::Null => Ok(Int64Array::new_null(number_rows)),
        DataType::Date32 => Ok(array
            .as_primitive_opt::<Date32Type>()
            .ok_or_else(|| exec_datafusion_err!("expected Date32 array"))?
            .unary(i64::from)),
        DataType::Date64 => Ok(array
            .as_primitive_opt::<Date64Type>()
            .ok_or_else(|| exec_datafusion_err!("expected Date64 array"))?
            .unary(|ms| ms.div_euclid(MILLIS_PER_DAY))),
        other => exec_err!("Unsupported date argument type: {other}"),
    }
}

fn extract_time_micros_arg(col: &ColumnarValue, number_rows: usize) -> Result<Int64Array> {
    let array = unpack_array_if_encoded(&col.to_array(number_rows)?)?;
    if matches!(array.data_type(), DataType::Null) {
        return Ok(Int64Array::new_null(number_rows));
    }
    with_time_array!(&array, |_T, arr, unit| {
        use crate::scalar::datetime::utils::common::time_tick_i64;
        Ok(match unit {
            TimeUnit::Second => arr.unary(|v| time_tick_i64(v) * MICROS_PER_SECOND),
            TimeUnit::Millisecond => arr.unary(|v| time_tick_i64(v) * MICROS_PER_MILLI),
            TimeUnit::Microsecond => arr.unary(time_tick_i64),
            TimeUnit::Nanosecond => arr.unary(|v| time_tick_i64(v).div_euclid(NANOS_PER_MICRO)),
        })
    })
}

fn append_local_micros(
    builder: &mut PrimitiveBuilder<TimestampMicrosecondType>,
    local_micros: i128,
    row_tz: Option<SparkTimeZone>,
    is_ltz: bool,
    null_on_overflow: bool,
) -> Result<()> {
    let out = if is_ltz {
        let Some(tz) = row_tz else {
            return internal_err!("missing timezone for LTZ MakeTimestamp");
        };
        tz.local_to_utc_micros_i128(local_micros)
    } else {
        i64::try_from(local_micros).ok()
    };
    match out {
        Some(v) => builder.append_value(v),
        None if null_on_overflow => builder.append_null(),
        None => {
            return exec_err!("[DATETIME_OVERFLOW] Datetime operation overflow: long overflow.");
        }
    }
    Ok(())
}

fn check_u8(
    val: i32,
    lo: i32,
    hi: i32,
    field: &str,
    range: &str,
    fail: bool,
) -> Result<Option<u8>> {
    if (lo..=hi).contains(&val) {
        Ok(u8::try_from(val).ok())
    } else if fail {
        exec_err!(
            "[DATETIME_FIELD_OUT_OF_BOUNDS.WITHOUT_SUGGESTION] Invalid value for {field} (valid values {range}): {val}"
        )
    } else {
        Ok(None)
    }
}

fn components_to_local_micros_i128(
    year: i32,
    month: i32,
    day: i32,
    hour: i32,
    min: i32,
    sec_unscaled: i128,
    fail: bool,
) -> Result<Option<i128>> {
    let scale = i128::from(MICROS_PER_SECOND);
    let (full_secs, micros) = (
        sec_unscaled.div_euclid(scale),
        sec_unscaled.rem_euclid(scale),
    );
    if full_secs == 60 && micros != 0 {
        return if fail {
            let formatted =
                ScalarValue::Decimal128(Some(sec_unscaled), SECONDS_PRECISION, SECONDS_SCALE);
            exec_err!(
                "[INVALID_FRACTION_OF_SECOND] The fraction of sec must be zero. Valid range is [0, 60]. Got: {formatted}."
            )
        } else {
            Ok(None)
        };
    }
    if !(MIN_SPARK_YEAR..=MAX_SPARK_YEAR).contains(&year) {
        return if fail {
            exec_err!(
                "[DATETIME_FIELD_OUT_OF_BOUNDS.WITHOUT_SUGGESTION] Invalid value for Year (valid values {MIN_SPARK_YEAR} - {MAX_SPARK_YEAR}): {year}"
            )
        } else {
            Ok(None)
        };
    }
    let Some(m) = check_u8(month, 1, 12, "MonthOfYear", "1 - 12", fail)? else {
        return Ok(None);
    };
    let Some(d) = check_u8(day, 1, 31, "DayOfMonth", "1 - 28/31", fail)? else {
        return Ok(None);
    };
    let Some(h) = check_u8(hour, 0, 23, "HourOfDay", "0 - 23", fail)? else {
        return Ok(None);
    };
    let Some(mi) = check_u8(min, 0, 59, "MinuteOfHour", "0 - 59", fail)? else {
        return Ok(None);
    };
    if !(0..=60).contains(&full_secs) {
        return if fail {
            exec_err!(
                "[DATETIME_FIELD_OUT_OF_BOUNDS.WITHOUT_SUGGESTION] Invalid value for SecondOfMinute (valid values 0 - 59): {full_secs}"
            )
        } else {
            Ok(None)
        };
    }
    let invalid_date = || {
        if fail {
            exec_err!(
                "[DATETIME_FIELD_OUT_OF_BOUNDS.WITHOUT_SUGGESTION] Invalid date: {year}-{month:02}-{day:02}"
            )
        } else {
            Ok(None)
        }
    };
    if full_secs == 60 {
        return match civil_to_micros_i128(i64::from(year), m, d, h, mi, 0, 0) {
            Some(base) => Ok(base.checked_add(i128::from(MICROS_PER_MINUTE))),
            None => invalid_date(),
        };
    }
    match civil_to_micros_i128(
        i64::from(year),
        m,
        d,
        h,
        mi,
        u8::try_from(full_secs).unwrap_or(0),
        u32::try_from(micros).unwrap_or(0),
    ) {
        Some(us) => Ok(Some(us)),
        None => invalid_date(),
    }
}
