// SPDX-License-Identifier: Apache-2.0

use std::cell::Cell;
use std::sync::Arc;

use arrow::array::{ArrayRef, AsArray, Decimal128Array, Float64Array, Int32Array, new_null_array};
use arrow::datatypes::{
    ArrowTimestampType, DataType, Date32Type, Date64Type, Decimal128Type, DurationMicrosecondType,
    DurationMillisecondType, DurationNanosecondType, DurationSecondType, Field, FieldRef, Int8Type,
    Int32Type, IntervalDayTimeType, IntervalMonthDayNanoType, IntervalUnit, IntervalYearMonthType,
    TimeUnit,
};
use datafusion_common::config::ConfigOptions;
use datafusion_common::utils::take_function_args;
use datafusion_common::{
    Result, ScalarValue, exec_datafusion_err, exec_err, internal_err, plan_err,
};
use datafusion_expr::interval_arithmetic::Interval;
use datafusion_expr::preimage::PreimageResult;
use datafusion_expr::simplify::SimplifyContext;
use datafusion_expr::{
    ColumnarValue, Expr, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDFImpl, Signature, Volatility,
};
use sail_common::datetime::calendar::{
    MILLIS_PER_DAY, NANOS_PER_DAY, NANOS_PER_MICRO, SECONDS_PER_DAY, civil_from_days, day_of_year,
    days_from_civil, iso_week_of_year, iso_weekday_zero_monday, ticks_per_day, ticks_per_second,
};
use sail_common::datetime::timezone::{LocalSafeSpan, SparkTimeZone, UtcSpan};
use sail_common::spec::{DayTimeIntervalField, SparkIntervalMetadata, YearMonthIntervalField};
use sail_common_datafusion::metadata::{field_spark_interval_metadata, field_time_precision};

use crate::scalar::datetime::utils::common::{
    make_timestamp_scalar, resolve_optional_spark_tz, scalar_str_ref, short_circuit_empty_or_null,
    time_tick_i64, unpack_array_if_encoded, with_time_array, with_timestamp_array,
    wrap_columnar_output,
};

macro_rules! with_duration_array {
    ($array:expr, |$arr:ident, $unit:ident| $body:expr) => {{
        let __arr = $array;
        match __arr.data_type() {
            DataType::Duration(TimeUnit::Second) => {
                let $unit = TimeUnit::Second;
                let $arr = __arr
                    .as_primitive_opt::<DurationSecondType>()
                    .ok_or_else(|| exec_datafusion_err!("expected Duration(Second)"))?;
                $body
            }
            DataType::Duration(TimeUnit::Millisecond) => {
                let $unit = TimeUnit::Millisecond;
                let $arr = __arr
                    .as_primitive_opt::<DurationMillisecondType>()
                    .ok_or_else(|| exec_datafusion_err!("expected Duration(Millisecond)"))?;
                $body
            }
            DataType::Duration(TimeUnit::Microsecond) => {
                let $unit = TimeUnit::Microsecond;
                let $arr = __arr
                    .as_primitive_opt::<DurationMicrosecondType>()
                    .ok_or_else(|| exec_datafusion_err!("expected Duration(Microsecond)"))?;
                $body
            }
            DataType::Duration(TimeUnit::Nanosecond) => {
                let $unit = TimeUnit::Nanosecond;
                let $arr = __arr
                    .as_primitive_opt::<DurationNanosecondType>()
                    .ok_or_else(|| exec_datafusion_err!("expected Duration(Nanosecond)"))?;
                $body
            }
            other => exec_err!("expected Duration array, got {other}"),
        }
    }};
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum ExtractPart {
    Year,
    YearOfWeek,
    Quarter,
    Month,
    Week,
    Day,
    DayOfMonth,
    DayOfYear,
    Dow,
    IsoDow,
    Hour,
    Minute,
    Second,
    Epoch,
}

impl ExtractPart {
    fn parse(raw: &str) -> Option<Self> {
        match raw.to_ascii_lowercase().as_str() {
            "year" | "years" | "y" | "yr" | "yrs" => Some(Self::Year),
            "yearofweek" | "isoyear" => Some(Self::YearOfWeek),
            "quarter" | "qtr" => Some(Self::Quarter),
            "month" | "mon" | "mons" | "months" => Some(Self::Month),
            "week" | "w" | "weeks" => Some(Self::Week),
            "day" | "d" | "days" => Some(Self::Day),
            "dayofmonth" => Some(Self::DayOfMonth),
            "doy" | "dayofyear" => Some(Self::DayOfYear),
            "dow" | "dayofweek" => Some(Self::Dow),
            "isodow" | "dow_iso" | "dayofweek_iso" => Some(Self::IsoDow),
            "hour" | "h" | "hours" | "hr" | "hrs" => Some(Self::Hour),
            "minute" | "m" | "min" | "mins" | "minutes" => Some(Self::Minute),
            "second" | "seconds" | "sec" | "secs" | "s" => Some(Self::Second),
            "epoch" => Some(Self::Epoch),
            _ => None,
        }
    }
}

/// Unified Spark `date_part` / `extract` (`integer_seconds == false`, name `"date_part"`) and
/// standalone integer extractors (`integer_seconds == true`, name `"spark_integer_date_part"`).
/// Returns Spark 1-based `DOW` (`1 = Sun .. 7 = Sat`) directly and `Float64` for `EPOCH`.
#[derive(Debug, PartialEq, Eq, Hash)]
pub struct DatePart {
    timezone: Option<Arc<str>>,
    parsed_timezone: Option<SparkTimeZone>,
    integer_seconds: bool,
    signature: Signature,
}

impl Default for DatePart {
    fn default() -> Self {
        Self::new()
    }
}

impl DatePart {
    pub fn new() -> Self {
        Self::from_parts(None, false)
    }

    pub fn integer() -> Self {
        Self::from_parts(None, true)
    }

    pub fn from_parts(timezone: Option<Arc<str>>, integer_seconds: bool) -> Self {
        let parsed_timezone = timezone
            .as_deref()
            .and_then(|s| SparkTimeZone::parse(s).ok());
        Self {
            timezone,
            parsed_timezone,
            integer_seconds,
            signature: Signature::user_defined(Volatility::Immutable),
        }
    }

    pub fn with_timezone(mut self, timezone: Option<Arc<str>>) -> Self {
        self.parsed_timezone = timezone
            .as_deref()
            .and_then(|s| SparkTimeZone::parse(s).ok());
        self.timezone = timezone;
        self
    }

    pub fn timezone(&self) -> Option<&str> {
        self.timezone.as_deref()
    }

    pub fn integer_seconds(&self) -> bool {
        self.integer_seconds
    }

    fn return_type_for_part(
        &self,
        raw_part: &str,
        part: ExtractPart,
        temporal_field: &Field,
    ) -> Result<DataType> {
        let sub_int = if self.integer_seconds {
            DataType::Int32
        } else {
            DataType::Int8
        };
        let sec_dt = |field: &Field| {
            if self.integer_seconds {
                DataType::Int32
            } else {
                let (p, s) = seconds_decimal_type(field);
                DataType::Decimal128(p, s)
            }
        };
        match temporal_field.data_type() {
            DataType::Null | DataType::Date32 | DataType::Date64 | DataType::Timestamp(_, _) => {
                Ok(match part {
                    ExtractPart::Epoch => DataType::Float64,
                    ExtractPart::Second => sec_dt(temporal_field),
                    _ => DataType::Int32,
                })
            }
            DataType::Time32(TimeUnit::Second | TimeUnit::Millisecond)
            | DataType::Time64(TimeUnit::Microsecond | TimeUnit::Nanosecond) => match part {
                ExtractPart::Hour | ExtractPart::Minute => Ok(DataType::Int32),
                ExtractPart::Second => Ok(sec_dt(temporal_field)),
                ExtractPart::Epoch => Ok(DataType::Float64),
                _ => plan_err!(
                    "[INVALID_EXTRACT_FIELD_TYPE] Cannot extract field '{raw_part}' from TIME type {}",
                    temporal_field.data_type()
                ),
            },
            DataType::Interval(IntervalUnit::YearMonth) => {
                let (s, e) = match field_spark_interval_metadata(temporal_field)? {
                    Some(SparkIntervalMetadata::YearMonth {
                        start_field,
                        end_field,
                    }) => (start_field, end_field),
                    _ => (YearMonthIntervalField::Year, YearMonthIntervalField::Month),
                };
                match part {
                    ExtractPart::Year if (s..=e).contains(&YearMonthIntervalField::Year) => {
                        Ok(DataType::Int32)
                    }
                    ExtractPart::Month if (s..=e).contains(&YearMonthIntervalField::Month) => {
                        Ok(sub_int)
                    }
                    _ => plan_err!(
                        "[INVALID_EXTRACT_FIELD_TYPE] Cannot extract field '{raw_part}' from year-month interval ({s:?} TO {e:?})"
                    ),
                }
            }
            DataType::Duration(_) | DataType::Interval(IntervalUnit::DayTime) => {
                let (s, e) = match field_spark_interval_metadata(temporal_field)? {
                    Some(SparkIntervalMetadata::DayTime {
                        start_field,
                        end_field,
                    }) => (start_field, end_field),
                    _ => (DayTimeIntervalField::Day, DayTimeIntervalField::Second),
                };
                match part {
                    ExtractPart::Day if (s..=e).contains(&DayTimeIntervalField::Day) => {
                        Ok(DataType::Int32)
                    }
                    ExtractPart::Hour if (s..=e).contains(&DayTimeIntervalField::Hour) => {
                        Ok(sub_int)
                    }
                    ExtractPart::Minute if (s..=e).contains(&DayTimeIntervalField::Minute) => {
                        Ok(sub_int)
                    }
                    ExtractPart::Second if (s..=e).contains(&DayTimeIntervalField::Second) => {
                        Ok(sec_dt(temporal_field))
                    }
                    _ => plan_err!(
                        "[INVALID_EXTRACT_FIELD_TYPE] Cannot extract field '{raw_part}' from day-time interval ({s:?} TO {e:?})"
                    ),
                }
            }
            DataType::Interval(IntervalUnit::MonthDayNano) => match part {
                ExtractPart::Year | ExtractPart::Day => Ok(DataType::Int32),
                ExtractPart::Month | ExtractPart::Hour | ExtractPart::Minute => Ok(sub_int),
                ExtractPart::Second => Ok(if self.integer_seconds {
                    DataType::Int32
                } else {
                    DataType::Decimal128(8, 6)
                }),
                _ => plan_err!(
                    "[INVALID_EXTRACT_FIELD_TYPE] Cannot extract field '{raw_part}' from CalendarInterval"
                ),
            },
            other => plan_err!(
                "[DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE] `date_part` unsupported source type {other}"
            ),
        }
    }
}

fn seconds_decimal_type(field: &Field) -> (u8, i8) {
    if let Some(p) = field_time_precision(field) {
        return (2 + p, p as i8);
    }
    match field.data_type() {
        DataType::Timestamp(TimeUnit::Nanosecond, _) | DataType::Duration(TimeUnit::Nanosecond) => {
            (11, 9)
        }
        _ => (8, 6),
    }
}

#[inline]
fn interval_overflow_err(detail: &str) -> datafusion_common::DataFusionError {
    exec_datafusion_err!(
        "[INTERVAL_ARITHMETIC_OVERFLOW.WITHOUT_SUGGESTION] Integer overflow while extracting {detail} from interval."
    )
}

#[inline]
fn checked_i32_part(val: i64) -> Result<i32> {
    i32::try_from(val).map_err(|_| {
        exec_datafusion_err!("[DATETIME_OVERFLOW] date_part value {val} overflows Int32")
    })
}

fn extract_datetime_int32_part(local_days: i64, subday_sec: i64, part: ExtractPart) -> Result<i32> {
    let val: i64 = match part {
        ExtractPart::Year => civil_from_days(local_days).0,
        ExtractPart::YearOfWeek => {
            iso_week_of_year(local_days)
                .ok_or_else(|| exec_datafusion_err!("[DATETIME_OVERFLOW] ISO year out of range"))?
                .0
        }
        ExtractPart::Quarter => i64::from((civil_from_days(local_days).1 - 1) / 3 + 1),
        ExtractPart::Month => i64::from(civil_from_days(local_days).1),
        ExtractPart::Week => i64::from(
            iso_week_of_year(local_days)
                .ok_or_else(|| exec_datafusion_err!("[DATETIME_OVERFLOW] ISO week out of range"))?
                .1,
        ),
        ExtractPart::Day | ExtractPart::DayOfMonth => i64::from(civil_from_days(local_days).2),
        ExtractPart::DayOfYear => {
            let (y, m, d) = civil_from_days(local_days);
            i64::from(day_of_year(y, m, d).ok_or_else(|| {
                exec_datafusion_err!("[DATETIME_OVERFLOW] day of year out of range")
            })?)
        }
        // Spark `DOW`: 1 = Sunday .. 7 = Saturday; `ISODOW`: 1 = Monday .. 7 = Sunday.
        ExtractPart::Dow => i64::from((iso_weekday_zero_monday(local_days) + 1) % 7) + 1,
        ExtractPart::IsoDow => i64::from(iso_weekday_zero_monday(local_days)) + 1,
        ExtractPart::Hour => subday_sec.div_euclid(3_600),
        ExtractPart::Minute => subday_sec.div_euclid(60).rem_euclid(60),
        ExtractPart::Second => subday_sec.rem_euclid(60),
        ExtractPart::Epoch => return exec_err!("unexpected EPOCH in integer date_part extraction"),
    };
    checked_i32_part(val)
}

/// Fast hoisted `Date32` integer extraction avoiding per-row `match part` dispatch.
fn extract_date32_int32_array(
    arr: &arrow::array::PrimitiveArray<Date32Type>,
    part: ExtractPart,
) -> Result<Int32Array> {
    match part {
        ExtractPart::Year => arr.try_unary(|d| checked_i32_part(civil_from_days(i64::from(d)).0)),
        ExtractPart::Month => Ok(arr.unary(|d| i32::from(civil_from_days(i64::from(d)).1))),
        ExtractPart::Quarter => {
            Ok(arr.unary(|d| i32::from((civil_from_days(i64::from(d)).1 - 1) / 3 + 1)))
        }
        ExtractPart::Day | ExtractPart::DayOfMonth => {
            Ok(arr.unary(|d| i32::from(civil_from_days(i64::from(d)).2)))
        }
        ExtractPart::Dow => {
            Ok(arr.unary(|d| i32::from((iso_weekday_zero_monday(i64::from(d)) + 1) % 7) + 1))
        }
        ExtractPart::IsoDow => {
            Ok(arr.unary(|d| i32::from(iso_weekday_zero_monday(i64::from(d))) + 1))
        }
        ExtractPart::Hour | ExtractPart::Minute | ExtractPart::Second => Ok(arr.unary(|_| 0_i32)),
        _ => arr.try_unary(|d| extract_datetime_int32_part(i64::from(d), 0, part)),
    }
}

/// Computes `(local_days, subday_sec)` for a timestamp tick using an `i64` fast path
/// (zero `i128` software divisions on 99.9999% of inputs), falling back to `i128` only on overflow.
#[inline]
fn timestamp_tick_local_days_and_sec<T: ArrowTimestampType>(
    ticks: i64,
    spark_tz: Option<&SparkTimeZone>,
    span: &Cell<Option<UtcSpan>>,
) -> Result<(i64, i64)> {
    let tps_i64 = ticks_per_second(T::UNIT);
    let tpd_i64 = ticks_per_day(T::UNIT);
    let off = spark_tz.map_or(0, |tz| {
        let mut s = span.get();
        let o = tz.offset_secs_at_utc_ticks_with_span(ticks, T::UNIT, &mut s);
        span.set(s);
        o
    });
    if let Some(off_ticks) = i64::from(off).checked_mul(tps_i64)
        && let Some(local) = ticks.checked_add(off_ticks)
    {
        return Ok((
            local.div_euclid(tpd_i64),
            local.rem_euclid(tpd_i64) / tps_i64,
        ));
    }
    let tps = i128::from(tps_i64);
    let tpd = i128::from(tpd_i64);
    let local = i128::from(ticks) + i128::from(off) * tps;
    let days = i64::try_from(local.div_euclid(tpd))
        .map_err(|_| exec_datafusion_err!("[DATETIME_OVERFLOW] timestamp day out of range"))?;
    Ok((days, (local.rem_euclid(tpd) / tps) as i64))
}

/// Fast hoisted `Timestamp` integer extraction (`i64` arithmetic + hoisted `match part`).
fn extract_timestamp_int32_array<T: ArrowTimestampType>(
    arr: &arrow::array::PrimitiveArray<T>,
    spark_tz: Option<&SparkTimeZone>,
    part: ExtractPart,
) -> Result<Int32Array> {
    let span = Cell::new(None::<UtcSpan>);
    macro_rules! run_hoisted {
        (|$days:ident, $sec:ident| $expr:expr) => {
            arr.try_unary(|ticks| {
                let ($days, $sec) = timestamp_tick_local_days_and_sec::<T>(ticks, spark_tz, &span)?;
                $expr
            })
        };
    }
    match part {
        ExtractPart::Year => run_hoisted!(|days, _sec| checked_i32_part(civil_from_days(days).0)),
        ExtractPart::Month => run_hoisted!(|days, _sec| Ok(i32::from(civil_from_days(days).1))),
        ExtractPart::Quarter => {
            run_hoisted!(|days, _sec| Ok(i32::from((civil_from_days(days).1 - 1) / 3 + 1)))
        }
        ExtractPart::Day | ExtractPart::DayOfMonth => {
            run_hoisted!(|days, _sec| Ok(i32::from(civil_from_days(days).2)))
        }
        ExtractPart::Dow => {
            run_hoisted!(|days, _sec| Ok(i32::from((iso_weekday_zero_monday(days) + 1) % 7) + 1))
        }
        ExtractPart::IsoDow => {
            run_hoisted!(|days, _sec| Ok(i32::from(iso_weekday_zero_monday(days)) + 1))
        }
        ExtractPart::Hour => run_hoisted!(|_days, sec| Ok((sec.div_euclid(3_600)) as i32)),
        ExtractPart::Minute => {
            run_hoisted!(|_days, sec| Ok((sec.div_euclid(60).rem_euclid(60)) as i32))
        }
        ExtractPart::Second => run_hoisted!(|_days, sec| Ok((sec.rem_euclid(60)) as i32)),
        _ => run_hoisted!(|days, sec| extract_datetime_int32_part(days, sec, part)),
    }
}

fn unary_i8_or_i32<T>(
    arr: &arrow::array::PrimitiveArray<T>,
    ret_dt: &DataType,
    f: impl Fn(T::Native) -> Result<i32>,
) -> Result<ArrayRef>
where
    T: arrow::datatypes::ArrowPrimitiveType,
{
    match ret_dt {
        DataType::Int8 => Ok(Arc::new(arr.try_unary::<_, Int8Type, _>(|v| {
            Ok::<_, datafusion_common::DataFusionError>(f(v)? as i8)
        })?)),
        DataType::Int32 => Ok(Arc::new(arr.try_unary::<_, Int32Type, _>(f)?)),
        other => exec_err!("unexpected return type {other} for date_part"),
    }
}

impl DatePart {
    fn invoke_epoch_f64(
        &self,
        source: &ColumnarValue,
        config: &ConfigOptions,
        number_rows: usize,
    ) -> Result<ColumnarValue> {
        let is_scalar = matches!(source, ColumnarValue::Scalar(_));
        let arr =
            unpack_array_if_encoded(&source.to_array(if is_scalar { 1 } else { number_rows })?)?;
        let out_arr: ArrayRef = match arr.data_type() {
            DataType::Null => new_null_array(&DataType::Float64, arr.len()),
            DataType::Date32 => {
                let tz = resolve_optional_spark_tz(
                    self.parsed_timezone,
                    self.timezone.as_deref(),
                    config,
                )?;
                let a = arr
                    .as_primitive_opt::<Date32Type>()
                    .ok_or_else(|| exec_datafusion_err!("expected Date32"))?;
                let local_span = Cell::new(None::<LocalSafeSpan>);
                let out: Float64Array = a.unary(|d| {
                    let mut s = local_span.get();
                    let res = tz
                        .days_to_utc_ticks_with_span(d, TimeUnit::Second, &mut s)
                        .map_or_else(|| f64::from(d) * (SECONDS_PER_DAY as f64), |sec| sec as f64);
                    local_span.set(s);
                    res
                });
                Arc::new(out)
            }
            DataType::Date64 => {
                let tz = resolve_optional_spark_tz(
                    self.parsed_timezone,
                    self.timezone.as_deref(),
                    config,
                )?;
                let a = arr
                    .as_primitive_opt::<Date64Type>()
                    .ok_or_else(|| exec_datafusion_err!("expected Date64"))?;
                let local_span = Cell::new(None::<LocalSafeSpan>);
                let out: Float64Array = a.unary(|ms| {
                    let days = ms.div_euclid(MILLIS_PER_DAY);
                    let rem_ms = ms.rem_euclid(MILLIS_PER_DAY);
                    let mut s = local_span.get();
                    let day_secs = i32::try_from(days)
                        .ok()
                        .and_then(|d| tz.days_to_utc_ticks_with_span(d, TimeUnit::Second, &mut s))
                        .map_or_else(
                            || (days as f64) * (SECONDS_PER_DAY as f64),
                            |sec| sec as f64,
                        );
                    local_span.set(s);
                    day_secs + (rem_ms as f64) / 1_000.0
                });
                Arc::new(out)
            }
            DataType::Timestamp(_, _) => with_timestamp_array!(&arr, |T, a| {
                let scale = ticks_per_second(T::UNIT) as f64;
                let out: Float64Array = a.unary(|v| (v as f64) / scale);
                Ok(Arc::new(out) as ArrayRef)
            })?,
            DataType::Time32(_) | DataType::Time64(_) => with_time_array!(&arr, |_T, a, unit| {
                let scale = ticks_per_second(unit) as f64;
                let out: Float64Array = a.unary(|v| (time_tick_i64(v) as f64) / scale);
                Ok(Arc::new(out) as ArrayRef)
            })?,
            other => return exec_err!("Spark `date_part` EPOCH unsupported on type {other}"),
        };
        wrap_columnar_output(out_arr, is_scalar)
    }

    fn invoke_decimal_seconds(
        &self,
        source: &ColumnarValue,
        precision: u8,
        scale: i8,
        config: &ConfigOptions,
        number_rows: usize,
    ) -> Result<ColumnarValue> {
        let out_dt = DataType::Decimal128(precision, scale);
        let is_scalar = matches!(source, ColumnarValue::Scalar(_));
        let arr =
            unpack_array_if_encoded(&source.to_array(if is_scalar { 1 } else { number_rows })?)?;
        let wrap = |a: Decimal128Array| -> Result<ArrayRef> {
            Ok(Arc::new(a.with_precision_and_scale(precision, scale)?))
        };
        let out_arr: ArrayRef = match arr.data_type() {
            DataType::Null => new_null_array(&out_dt, arr.len()),
            DataType::Date32 => {
                let tz = resolve_optional_spark_tz(
                    self.parsed_timezone,
                    self.timezone.as_deref(),
                    config,
                )?;
                let a = arr
                    .as_primitive_opt::<Date32Type>()
                    .ok_or_else(|| exec_datafusion_err!("expected Date32"))?;
                let local_span = Cell::new(None::<LocalSafeSpan>);
                let utc_span = Cell::new(None::<UtcSpan>);
                wrap(a.unary::<_, Decimal128Type>(|d| {
                    let mut ls = local_span.get();
                    let utc_us_opt =
                        tz.days_to_utc_ticks_with_span(d, TimeUnit::Microsecond, &mut ls);
                    local_span.set(ls);
                    utc_us_opt.map_or(0, |utc_us| {
                        let mut us = utc_span.get();
                        let off = tz.offset_secs_at_utc_ticks_with_span(
                            utc_us,
                            TimeUnit::Microsecond,
                            &mut us,
                        );
                        utc_span.set(us);
                        (i128::from(utc_us) + i128::from(off) * 1_000_000).rem_euclid(60_000_000)
                    })
                }))?
            }
            DataType::Date64 => {
                let a = arr
                    .as_primitive_opt::<Date64Type>()
                    .ok_or_else(|| exec_datafusion_err!("expected Date64"))?;
                wrap(a.unary::<_, Decimal128Type>(|ms| i128::from(ms).rem_euclid(60_000) * 1_000))?
            }
            DataType::Timestamp(_, tz_opt) => {
                let spark_tz = tz_opt
                    .is_some()
                    .then(|| {
                        resolve_optional_spark_tz(
                            self.parsed_timezone,
                            self.timezone.as_deref(),
                            config,
                        )
                    })
                    .transpose()?;
                let span = Cell::new(None::<UtcSpan>);
                with_timestamp_array!(&arr, |T, a| {
                    let tps = i128::from(ticks_per_second(T::UNIT));
                    let tpm = 60 * tps;
                    let mult = match T::UNIT {
                        TimeUnit::Second => 1_000_000_i128,
                        TimeUnit::Millisecond => 1_000_i128,
                        TimeUnit::Microsecond | TimeUnit::Nanosecond => 1_i128,
                    };
                    wrap(a.unary::<_, Decimal128Type>(|ticks| {
                        let off = spark_tz.as_ref().map_or(0, |tz| {
                            let mut s = span.get();
                            let o = tz.offset_secs_at_utc_ticks_with_span(ticks, T::UNIT, &mut s);
                            span.set(s);
                            o
                        });
                        (i128::from(ticks) + i128::from(off) * tps).rem_euclid(tpm) * mult
                    }))
                })?
            }
            DataType::Time32(_) | DataType::Time64(_) => with_time_array!(&arr, |_T, a, unit| {
                let unit_scale: i8 = match unit {
                    TimeUnit::Second => 0,
                    TimeUnit::Millisecond => 3,
                    TimeUnit::Microsecond => 6,
                    TimeUnit::Nanosecond => 9,
                };
                let tpm = 60 * i128::from(ticks_per_second(unit));
                let diff = i32::from(scale) - i32::from(unit_scale);
                if diff == 0 {
                    wrap(a.unary::<_, Decimal128Type>(|v| i128::from(v).rem_euclid(tpm)))
                } else if diff > 0 {
                    let mul = 10_i128.checked_pow(diff as u32).ok_or_else(|| {
                        exec_datafusion_err!("scale difference {diff} overflows Decimal128")
                    })?;
                    wrap(a.unary::<_, Decimal128Type>(|v| i128::from(v).rem_euclid(tpm) * mul))
                } else {
                    let div = 10_i128.checked_pow(diff.unsigned_abs()).ok_or_else(|| {
                        exec_datafusion_err!("scale difference {diff} overflows Decimal128")
                    })?;
                    wrap(a.unary::<_, Decimal128Type>(|v| i128::from(v).rem_euclid(tpm) / div))
                }
            })?,
            DataType::Duration(_) => with_duration_array!(&arr, |a, unit| {
                let tpm = 60 * i128::from(ticks_per_second(unit));
                let mult = match unit {
                    TimeUnit::Second => 1_000_000_i128,
                    TimeUnit::Millisecond => 1_000_i128,
                    TimeUnit::Microsecond | TimeUnit::Nanosecond => 1_i128,
                };
                wrap(a.unary::<_, Decimal128Type>(|v| (i128::from(v) % tpm) * mult))
            })?,
            DataType::Interval(IntervalUnit::DayTime) => {
                let a = arr
                    .as_primitive_opt::<IntervalDayTimeType>()
                    .ok_or_else(|| exec_datafusion_err!("expected Interval(DayTime)"))?;
                wrap(
                    a.unary::<_, Decimal128Type>(|v| (i128::from(v.milliseconds) % 60_000) * 1_000),
                )?
            }
            DataType::Interval(IntervalUnit::MonthDayNano) => {
                let a = arr
                    .as_primitive_opt::<IntervalMonthDayNanoType>()
                    .ok_or_else(|| exec_datafusion_err!("expected Interval(MonthDayNano)"))?;
                wrap(a.unary::<_, Decimal128Type>(|v| {
                    (i128::from(v.nanoseconds) % 60_000_000_000) / i128::from(NANOS_PER_MICRO)
                }))?
            }
            other => return exec_err!("Spark `date_part` SECOND unsupported on type {other}"),
        };
        wrap_columnar_output(out_arr, is_scalar)
    }

    fn invoke_integer_part(
        &self,
        part: ExtractPart,
        source: &ColumnarValue,
        ret_dt: &DataType,
        config: &ConfigOptions,
        number_rows: usize,
    ) -> Result<ColumnarValue> {
        let is_scalar = matches!(source, ColumnarValue::Scalar(_));
        let arr =
            unpack_array_if_encoded(&source.to_array(if is_scalar { 1 } else { number_rows })?)?;
        let out_arr: ArrayRef = match arr.data_type() {
            DataType::Null => new_null_array(ret_dt, arr.len()),
            DataType::Date32 => {
                let a = arr
                    .as_primitive_opt::<Date32Type>()
                    .ok_or_else(|| exec_datafusion_err!("expected Date32"))?;
                Arc::new(extract_date32_int32_array(a, part)?)
            }
            DataType::Date64 => {
                let a = arr
                    .as_primitive_opt::<Date64Type>()
                    .ok_or_else(|| exec_datafusion_err!("expected Date64"))?;
                Arc::new(a.try_unary::<_, Int32Type, _>(|ms| {
                    extract_datetime_int32_part(
                        ms.div_euclid(MILLIS_PER_DAY),
                        ms.rem_euclid(MILLIS_PER_DAY) / 1_000,
                        part,
                    )
                })?)
            }
            DataType::Timestamp(_, tz_opt) => {
                let spark_tz = tz_opt
                    .is_some()
                    .then(|| {
                        resolve_optional_spark_tz(
                            self.parsed_timezone,
                            self.timezone.as_deref(),
                            config,
                        )
                    })
                    .transpose()?;
                with_timestamp_array!(&arr, |T, a| {
                    Ok(Arc::new(extract_timestamp_int32_array::<T>(
                        a,
                        spark_tz.as_ref(),
                        part,
                    )?) as ArrayRef)
                })?
            }
            DataType::Time32(_) | DataType::Time64(_) => with_time_array!(&arr, |_T, a, unit| {
                let tps = ticks_per_second(unit);
                let out: Int32Array = a.try_unary(|v| {
                    extract_datetime_int32_part(0, time_tick_i64(v).div_euclid(tps), part)
                })?;
                Ok(Arc::new(out) as ArrayRef)
            })?,
            DataType::Interval(IntervalUnit::YearMonth) => {
                let a = arr
                    .as_primitive_opt::<IntervalYearMonthType>()
                    .ok_or_else(|| exec_datafusion_err!("expected Interval(YearMonth)"))?;
                match part {
                    ExtractPart::Year => Arc::new(a.unary::<_, Int32Type>(|m| m / 12)),
                    ExtractPart::Month => unary_i8_or_i32(a, ret_dt, |m| Ok(m % 12))?,
                    _ => return exec_err!("unsupported field {part:?} on YearMonth interval"),
                }
            }
            DataType::Duration(_) => with_duration_array!(&arr, |a, unit| {
                let tps = ticks_per_second(unit);
                let (tpd, tph, tpm) = (86_400 * tps, 3_600 * tps, 60 * tps);
                unary_i8_or_i32(a, ret_dt, |v| match part {
                    ExtractPart::Day => {
                        i32::try_from(v / tpd).map_err(|_| interval_overflow_err("DAY"))
                    }
                    ExtractPart::Hour => Ok(((v % tpd) / tph) as i32),
                    ExtractPart::Minute => Ok(((v % tph) / tpm) as i32),
                    ExtractPart::Second => Ok(((v % tpm) / tps) as i32),
                    _ => exec_err!("unsupported field {part:?} on Duration({unit:?})"),
                })
            })?,
            DataType::Interval(IntervalUnit::DayTime) => {
                let a = arr
                    .as_primitive_opt::<IntervalDayTimeType>()
                    .ok_or_else(|| exec_datafusion_err!("expected Interval(DayTime)"))?;
                unary_i8_or_i32(a, ret_dt, |v| match part {
                    ExtractPart::Day => v
                        .days
                        .checked_add(v.milliseconds / (MILLIS_PER_DAY as i32))
                        .ok_or_else(|| interval_overflow_err("DAY")),
                    ExtractPart::Hour => Ok((v.milliseconds % (MILLIS_PER_DAY as i32)) / 3_600_000),
                    ExtractPart::Minute => Ok((v.milliseconds % 3_600_000) / 60_000),
                    ExtractPart::Second => Ok((v.milliseconds % 60_000) / 1_000),
                    _ => exec_err!("unsupported field {part:?} on Interval(DayTime)"),
                })?
            }
            DataType::Interval(IntervalUnit::MonthDayNano) => {
                let a = arr
                    .as_primitive_opt::<IntervalMonthDayNanoType>()
                    .ok_or_else(|| exec_datafusion_err!("expected Interval(MonthDayNano)"))?;
                unary_i8_or_i32(a, ret_dt, |v| match part {
                    ExtractPart::Year => Ok(v.months / 12),
                    ExtractPart::Month => Ok(v.months % 12),
                    ExtractPart::Day => v
                        .days
                        .checked_add((v.nanoseconds / NANOS_PER_DAY) as i32)
                        .ok_or_else(|| interval_overflow_err("DAY")),
                    ExtractPart::Hour => {
                        Ok(((v.nanoseconds % NANOS_PER_DAY) / 3_600_000_000_000) as i32)
                    }
                    ExtractPart::Minute => {
                        Ok(((v.nanoseconds % 3_600_000_000_000) / 60_000_000_000) as i32)
                    }
                    ExtractPart::Second => {
                        Ok(((v.nanoseconds % 60_000_000_000) / 1_000_000_000) as i32)
                    }
                    _ => exec_err!("unsupported field {part:?} on CalendarInterval"),
                })?
            }
            other => return exec_err!("Spark `date_part` unsupported source type {other}"),
        };
        wrap_columnar_output(out_arr, is_scalar)
    }
}

impl ScalarUDFImpl for DatePart {
    fn name(&self) -> &str {
        if self.integer_seconds {
            "spark_integer_date_part"
        } else {
            "date_part"
        }
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn coerce_types(&self, arg_types: &[DataType]) -> Result<Vec<DataType>> {
        let [part_dt, val_dt] = arg_types else {
            return plan_err!("`date_part` requires 2 arguments, got {}", arg_types.len());
        };
        let part_coerced = match part_dt {
            DataType::Null => DataType::Utf8,
            dt if dt.is_string() => part_dt.clone(),
            _ => {
                return plan_err!(
                    "[DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE] `date_part` field parameter must be STRING, got {part_dt}"
                );
            }
        };
        let val_coerced = match val_dt {
            DataType::Date32
            | DataType::Date64
            | DataType::Timestamp(_, _)
            | DataType::Time32(TimeUnit::Second | TimeUnit::Millisecond)
            | DataType::Time64(TimeUnit::Microsecond | TimeUnit::Nanosecond)
            | DataType::Duration(_)
            | DataType::Interval(_)
            | DataType::Null => val_dt.clone(),
            _ => {
                return plan_err!(
                    "[DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE] `date_part` source must be DATE, TIMESTAMP, TIME, or INTERVAL, got {val_dt}"
                );
            }
        };
        Ok(vec![part_coerced, val_coerced])
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        internal_err!(
            "`return_type` should not be called; `return_field_from_args` is used instead"
        )
    }

    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<FieldRef> {
        let [field_opt, _] = take_function_args(self.name(), args.scalar_arguments)?;
        let [part_field, temporal_field] = take_function_args(self.name(), args.arg_fields)?;
        let input_nullable = temporal_field.is_nullable() || temporal_field.data_type().is_null();
        if part_field.data_type().is_null() {
            return Ok(Arc::new(Field::new(self.name(), DataType::Float64, true)));
        }
        let Some(sv) = *field_opt else {
            return plan_err!(
                "[NON_FOLDABLE_INPUT] The input `field` to `date_part` must be a foldable string literal."
            );
        };
        let Some(raw_part) = (!sv.is_null())
            .then(|| scalar_str_ref(sv))
            .transpose()?
            .flatten()
        else {
            return Ok(Arc::new(Field::new(self.name(), DataType::Float64, true)));
        };
        let Some(part) = ExtractPart::parse(raw_part) else {
            return plan_err!(
                "[INVALID_EXTRACT_FIELD_TYPE] Unsupported extract field '{raw_part}'"
            );
        };
        let dt = self.return_type_for_part(raw_part, part, temporal_field.as_ref())?;
        let time_static_invoke_nullable = matches!(
            temporal_field.data_type(),
            DataType::Time32(_) | DataType::Time64(_)
        ) && matches!(
            part,
            ExtractPart::Hour | ExtractPart::Minute | ExtractPart::Second
        );
        Ok(Arc::new(Field::new(
            self.name(),
            dt,
            input_nullable || time_static_invoke_nullable,
        )))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let [first, second] = args.args.as_slice() else {
            return exec_err!(
                "Spark `date_part` requires 2 arguments, got {}",
                args.args.len()
            );
        };
        let ret_dt = args.return_field.data_type();
        if let Some(short) = short_circuit_empty_or_null(&args.args, args.number_rows, ret_dt)? {
            return Ok(short);
        }
        let ColumnarValue::Scalar(sv) = first else {
            return exec_err!(
                "[NON_FOLDABLE_INPUT] The input `field` to `date_part` must be a foldable string literal."
            );
        };
        let Some(raw_part) = scalar_str_ref(sv)? else {
            return Ok(if matches!(second, ColumnarValue::Scalar(_)) {
                ColumnarValue::Scalar(ScalarValue::try_new_null(ret_dt)?)
            } else {
                ColumnarValue::Array(new_null_array(ret_dt, args.number_rows))
            });
        };
        let Some(part) = ExtractPart::parse(raw_part) else {
            return exec_err!(
                "[INVALID_EXTRACT_FIELD_TYPE] Unsupported extract field '{raw_part}'"
            );
        };
        match part {
            ExtractPart::Epoch => {
                self.invoke_epoch_f64(second, &args.config_options, args.number_rows)
            }
            ExtractPart::Second if !self.integer_seconds => {
                let (p, s) = match ret_dt {
                    DataType::Decimal128(p, s) => (*p, *s),
                    _ => match args.arg_fields.get(1) {
                        Some(f) => seconds_decimal_type(f.as_ref()),
                        None => (8, 6),
                    },
                };
                self.invoke_decimal_seconds(second, p, s, &args.config_options, args.number_rows)
            }
            _ => self.invoke_integer_part(
                part,
                second,
                ret_dt,
                &args.config_options,
                args.number_rows,
            ),
        }
    }

    fn preimage(
        &self,
        args: &[Expr],
        lit_expr: &Expr,
        info: &SimplifyContext,
    ) -> Result<PreimageResult> {
        let [Expr::Literal(part_sv, _), value_expr] = args else {
            return Ok(PreimageResult::None);
        };
        if !scalar_str_ref(part_sv)
            .ok()
            .flatten()
            .and_then(ExtractPart::parse)
            .is_some_and(|p| p == ExtractPart::Year)
        {
            return Ok(PreimageResult::None);
        }
        let Expr::Literal(lit_val, _) = lit_expr else {
            return Ok(PreimageResult::None);
        };
        let target_year = match lit_val {
            ScalarValue::Int32(Some(y)) => i64::from(*y),
            ScalarValue::Int64(Some(y)) => *y,
            _ => return Ok(PreimageResult::None),
        };
        let (Some(start_d), Some(next_d)) = (
            days_from_civil(target_year, 1, 1).and_then(|d| i32::try_from(d).ok()),
            target_year
                .checked_add(1)
                .and_then(|ny| days_from_civil(ny, 1, 1))
                .and_then(|d| i32::try_from(d).ok()),
        ) else {
            return Ok(PreimageResult::None);
        };
        match info.get_data_type(value_expr)? {
            DataType::Date32 if start_d < next_d => Ok(PreimageResult::Range {
                expr: value_expr.clone(),
                interval: Box::new(Interval::try_new(
                    ScalarValue::Date32(Some(start_d)),
                    ScalarValue::Date32(Some(next_d)),
                )?),
            }),
            DataType::Timestamp(unit, tz_opt) => {
                let (lo, hi) = if tz_opt.is_some() {
                    let tz = resolve_optional_spark_tz(
                        self.parsed_timezone,
                        self.timezone.as_deref(),
                        info.config_options(),
                    )?;
                    let (Some(s_us), Some(n_us), Some(lo), Some(hi)) = (
                        tz.days_to_utc_micros(start_d),
                        tz.days_to_utc_micros(next_d),
                        tz.days_to_utc_ticks(start_d, unit),
                        tz.days_to_utc_ticks(next_d, unit),
                    ) else {
                        return Ok(PreimageResult::None);
                    };
                    if !tz.is_offset_stable_36h(s_us, TimeUnit::Microsecond)
                        || !tz.is_offset_stable_36h(n_us, TimeUnit::Microsecond)
                        || tz.offset_secs_at_utc_ticks(lo, unit)
                            != tz.offset_secs_at_utc_ticks(hi, unit)
                    {
                        return Ok(PreimageResult::None);
                    }
                    (lo, hi)
                } else {
                    let tpd = i128::from(ticks_per_day(unit));
                    let (Ok(lo), Ok(hi)) = (
                        i64::try_from(i128::from(start_d) * tpd),
                        i64::try_from(i128::from(next_d) * tpd),
                    ) else {
                        return Ok(PreimageResult::None);
                    };
                    (lo, hi)
                };
                if lo >= hi {
                    return Ok(PreimageResult::None);
                }
                Ok(PreimageResult::Range {
                    expr: value_expr.clone(),
                    interval: Box::new(Interval::try_new(
                        make_timestamp_scalar(lo, unit, tz_opt.clone()),
                        make_timestamp_scalar(hi, unit, tz_opt),
                    )?),
                })
            }
            _ => Ok(PreimageResult::None),
        }
    }
}
