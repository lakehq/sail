// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use arrow::array::{
    Array, ArrayRef, AsArray, Decimal128Builder, Int8Builder, Int32Builder, PrimitiveArray,
    new_empty_array, new_null_array,
};
use arrow::datatypes::{
    DataType, Date32Type, Date64Type, DurationMicrosecondType, DurationMillisecondType,
    DurationNanosecondType, DurationSecondType, Field, FieldRef, IntervalDayTimeType,
    IntervalMonthDayNanoType, IntervalUnit, IntervalYearMonthType, Time32MillisecondType,
    Time32SecondType, Time64MicrosecondType, Time64NanosecondType, TimeUnit,
    TimestampMicrosecondType, TimestampMillisecondType, TimestampNanosecondType,
    TimestampSecondType,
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
    ColumnarValue, Documentation, Expr, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDFImpl,
    Signature, Volatility,
};
use datafusion_functions::datetime::date_part::DatePartFunc;
use sail_common::datetime::calendar::{
    civil_from_days_wide, day_of_year, days_from_civil, iso_weekday_zero_monday,
};
use sail_common::datetime::timezone::{SparkTimeZone, UtcSpan};
use sail_common::spec::{DayTimeIntervalField, SparkIntervalMetadata, YearMonthIntervalField};
use sail_common_datafusion::data_type::{unpacked_values_nullable, unwrap_dictionary_and_ree};
use sail_common_datafusion::metadata::field_spark_interval_metadata;
use sail_common_datafusion::session::time_zone::session_spark_time_zone;

use crate::scalar::datetime::convert_tz::is_offset_stable_36h;
use crate::scalar::datetime::date_trunc::unpack_if_encoded;
use crate::scalar::datetime::utils::exec::{is_empty_or_any_all_null, scalar_string_value};

const MAX_DEC18: i128 = 999_999_999_999_999_999;
const MAX_DEC21: i128 = 999_999_999_999_999_999_999;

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
    DowZeroSun,
    IsoDow,
    Hour,
    Minute,
    Second,
    Epoch,
}

impl ExtractPart {
    fn parse(raw: &str) -> Option<Self> {
        let norm = normalize_part_token(raw);
        match norm.as_str() {
            "year" | "years" | "y" | "yr" | "yrs" => Some(Self::Year),
            "yearofweek" | "isoyear" => Some(Self::YearOfWeek),
            "quarter" | "qtr" => Some(Self::Quarter),
            "month" | "mon" | "mons" | "months" => Some(Self::Month),
            "week" | "w" | "weeks" => Some(Self::Week),
            "day" | "d" | "days" => Some(Self::Day),
            "dayofmonth" => Some(Self::DayOfMonth),
            "doy" | "dayofyear" => Some(Self::DayOfYear),
            "dow" | "dayofweek" => Some(Self::DowZeroSun),
            "isodow" | "dow_iso" | "dayofweek_iso" => Some(Self::IsoDow),
            "hour" | "h" | "hours" | "hr" | "hrs" => Some(Self::Hour),
            "minute" | "m" | "min" | "mins" | "minutes" => Some(Self::Minute),
            "second" | "seconds" | "sec" | "secs" | "s" => Some(Self::Second),
            "epoch" => Some(Self::Epoch),
            _ => None,
        }
    }
}

/// Unified Spark `date_part` / `extract` (`integer_seconds == false`) and standalone integer
/// extractors `year`, `month`, `day`, `hour`, `minute`, `second`, etc. (`integer_seconds == true`).
///
/// Always keeps `name() == "date_part"` for physical plan stability and round-trips via
/// `ExtendedScalarUdf::SparkDatePartUdf` (`tag 47`).
#[derive(Debug, PartialEq, Eq, Hash)]
pub struct DatePart {
    timezone: Option<Arc<str>>,
    interval_qualifier: Option<Arc<str>>,
    integer_seconds: bool,
    signature: Signature,
    inner: DatePartFunc,
}

impl Default for DatePart {
    fn default() -> Self {
        Self::new()
    }
}

impl DatePart {
    pub fn new() -> Self {
        Self::from_parts(None, None, false)
    }

    pub fn integer() -> Self {
        Self::from_parts(None, None, true)
    }

    pub fn from_parts(
        timezone: Option<Arc<str>>,
        interval_qualifier: Option<Arc<str>>,
        integer_seconds: bool,
    ) -> Self {
        Self {
            timezone,
            interval_qualifier,
            integer_seconds,
            signature: Signature::user_defined(Volatility::Immutable),
            inner: DatePartFunc::new(),
        }
    }

    pub fn with_timezone(mut self, timezone: Option<Arc<str>>) -> Self {
        self.timezone = timezone;
        self
    }

    pub fn with_interval_qualifier(mut self, interval_qualifier: Option<Arc<str>>) -> Self {
        self.interval_qualifier = interval_qualifier;
        self
    }

    pub fn with_integer_seconds(mut self, integer_seconds: bool) -> Self {
        self.integer_seconds = integer_seconds;
        self
    }

    pub fn timezone(&self) -> Option<&str> {
        self.timezone.as_deref()
    }

    pub fn timezone_arc(&self) -> Option<&Arc<str>> {
        self.timezone.as_ref()
    }

    pub fn interval_qualifier(&self) -> Option<&str> {
        self.interval_qualifier.as_deref()
    }

    pub fn interval_qualifier_arc(&self) -> Option<&Arc<str>> {
        self.interval_qualifier.as_ref()
    }

    pub fn integer_seconds(&self) -> bool {
        self.integer_seconds
    }

    fn resolve_spark_tz(&self, config: &ConfigOptions) -> Result<SparkTimeZone> {
        match &self.timezone {
            Some(tz) => SparkTimeZone::parse(tz).map_err(|e| exec_datafusion_err!("{e}")),
            None => Ok(session_spark_time_zone(config)),
        }
    }

    fn resolve_interval_metadata(
        &self,
        temporal_field: &Field,
    ) -> Result<Option<SparkIntervalMetadata>> {
        if let Some(raw) = self.interval_qualifier.as_deref() {
            return SparkIntervalMetadata::from_json(raw)
                .map(Some)
                .map_err(|e| exec_datafusion_err!("{e}"));
        }
        field_spark_interval_metadata(temporal_field)
    }

    fn return_type_for_part(&self, raw_part: &str, temporal_field: &Field) -> Result<DataType> {
        let Some(part) = ExtractPart::parse(raw_part) else {
            return plan_err!(
                "[INVALID_EXTRACT_FIELD_TYPE] Unsupported extract field '{raw_part}'"
            );
        };
        let leaf_dt = unwrap_dictionary_and_ree(temporal_field.data_type());
        match leaf_dt {
            DataType::Null => Ok(match part {
                ExtractPart::Epoch if !self.integer_seconds => DataType::Decimal128(18, 6),
                ExtractPart::Second if !self.integer_seconds => DataType::Decimal128(8, 6),
                _ => DataType::Int32,
            }),
            DataType::Date32 | DataType::Date64 | DataType::Timestamp(_, _) => Ok(match part {
                ExtractPart::Epoch if !self.integer_seconds => {
                    let (p, s) = epoch_decimal_type(leaf_dt);
                    DataType::Decimal128(p, s)
                }
                ExtractPart::Epoch => DataType::Int64,
                ExtractPart::Second if !self.integer_seconds => {
                    let (p, s) = seconds_decimal_type(leaf_dt);
                    DataType::Decimal128(p, s)
                }
                _ => DataType::Int32,
            }),
            DataType::Time32(TimeUnit::Second | TimeUnit::Millisecond)
            | DataType::Time64(TimeUnit::Microsecond | TimeUnit::Nanosecond) => match part {
                ExtractPart::Hour | ExtractPart::Minute => Ok(DataType::Int32),
                ExtractPart::Second if self.integer_seconds => Ok(DataType::Int32),
                ExtractPart::Second => {
                    let (p, s) = seconds_decimal_type(leaf_dt);
                    Ok(DataType::Decimal128(p, s))
                }
                ExtractPart::Epoch if !self.integer_seconds => {
                    let (p, s) = epoch_decimal_type(leaf_dt);
                    Ok(DataType::Decimal128(p, s))
                }
                _ => plan_err!(
                    "[INVALID_EXTRACT_FIELD_TYPE] Cannot extract field '{raw_part}' from TIME type {leaf_dt}"
                ),
            },
            DataType::Interval(IntervalUnit::YearMonth) => {
                let (start_f, end_f) = match self.resolve_interval_metadata(temporal_field)? {
                    Some(SparkIntervalMetadata::YearMonth {
                        start_field,
                        end_field,
                    }) => (start_field, end_field),
                    _ => (YearMonthIntervalField::Year, YearMonthIntervalField::Month),
                };
                match part {
                    ExtractPart::Year
                        if start_f <= YearMonthIntervalField::Year
                            && YearMonthIntervalField::Year <= end_f =>
                    {
                        Ok(DataType::Int32)
                    }
                    ExtractPart::Month
                        if start_f <= YearMonthIntervalField::Month
                            && YearMonthIntervalField::Month <= end_f =>
                    {
                        Ok(if self.integer_seconds {
                            DataType::Int32
                        } else {
                            DataType::Int8
                        })
                    }
                    _ => plan_err!(
                        "[INVALID_EXTRACT_FIELD_TYPE] Cannot extract field '{raw_part}' from year-month interval ({start_f:?} TO {end_f:?})"
                    ),
                }
            }
            DataType::Duration(_) | DataType::Interval(IntervalUnit::DayTime) => {
                let (start_f, end_f) = match self.resolve_interval_metadata(temporal_field)? {
                    Some(SparkIntervalMetadata::DayTime {
                        start_field,
                        end_field,
                    }) => (start_field, end_field),
                    _ => (DayTimeIntervalField::Day, DayTimeIntervalField::Second),
                };
                match part {
                    ExtractPart::Day
                        if start_f <= DayTimeIntervalField::Day
                            && DayTimeIntervalField::Day <= end_f =>
                    {
                        Ok(DataType::Int32)
                    }
                    ExtractPart::Hour
                        if start_f <= DayTimeIntervalField::Hour
                            && DayTimeIntervalField::Hour <= end_f =>
                    {
                        Ok(if self.integer_seconds {
                            DataType::Int32
                        } else {
                            DataType::Int8
                        })
                    }
                    ExtractPart::Minute
                        if start_f <= DayTimeIntervalField::Minute
                            && DayTimeIntervalField::Minute <= end_f =>
                    {
                        Ok(if self.integer_seconds {
                            DataType::Int32
                        } else {
                            DataType::Int8
                        })
                    }
                    ExtractPart::Second
                        if start_f <= DayTimeIntervalField::Second
                            && DayTimeIntervalField::Second <= end_f =>
                    {
                        if self.integer_seconds {
                            Ok(DataType::Int32)
                        } else {
                            let (p, s) = seconds_decimal_type(leaf_dt);
                            Ok(DataType::Decimal128(p, s))
                        }
                    }
                    _ => plan_err!(
                        "[INVALID_EXTRACT_FIELD_TYPE] Cannot extract field '{raw_part}' from day-time interval ({start_f:?} TO {end_f:?})"
                    ),
                }
            }
            DataType::Interval(IntervalUnit::MonthDayNano) => match part {
                ExtractPart::Year | ExtractPart::Day => Ok(DataType::Int32),
                ExtractPart::Month | ExtractPart::Hour | ExtractPart::Minute => {
                    Ok(if self.integer_seconds {
                        DataType::Int32
                    } else {
                        DataType::Int8
                    })
                }
                ExtractPart::Second => {
                    if self.integer_seconds {
                        Ok(DataType::Int32)
                    } else {
                        Ok(DataType::Decimal128(8, 6))
                    }
                }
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

fn normalize_part_token(raw: &str) -> String {
    let stripped = raw
        .strip_prefix(['\'', '"'])
        .and_then(|p| p.strip_suffix(['\'', '"']))
        .unwrap_or(raw);
    stripped.to_ascii_lowercase()
}

fn seconds_decimal_type(source_dt: &DataType) -> (u8, i8) {
    match unwrap_dictionary_and_ree(source_dt) {
        DataType::Timestamp(TimeUnit::Nanosecond, _)
        | DataType::Duration(TimeUnit::Nanosecond)
        | DataType::Time64(TimeUnit::Nanosecond) => (11, 9),
        DataType::Time32(TimeUnit::Second) => (2, 0),
        DataType::Time32(TimeUnit::Millisecond) => (5, 3),
        _ => (8, 6),
    }
}

fn epoch_decimal_type(source_dt: &DataType) -> (u8, i8) {
    match unwrap_dictionary_and_ree(source_dt) {
        DataType::Timestamp(TimeUnit::Nanosecond, _)
        | DataType::Duration(TimeUnit::Nanosecond)
        | DataType::Time64(TimeUnit::Nanosecond) => (21, 9),
        _ => (18, 6),
    }
}

#[inline]
fn interval_overflow_err(detail: &str) -> datafusion_common::DataFusionError {
    exec_datafusion_err!(
        "[INTERVAL_ARITHMETIC_OVERFLOW.WITHOUT_SUGGESTION] Integer overflow while extracting {detail} from interval."
    )
}

/// Returns ISO-8601 `(iso_week_year, iso_week)` (`1..=53`) for proleptic Gregorian epoch `days`.
pub(crate) fn iso_week_of_year(days: i64) -> Option<(i64, u8)> {
    let dow_mon0 = i64::from(iso_weekday_zero_monday(days));
    let thursday_days = days.checked_add(3 - dow_mon0)?;
    let (iso_year, tm, td) = civil_from_days_wide(thursday_days)?;
    let doy_thursday = day_of_year(iso_year, tm, td)?;
    let iso_week = u8::try_from((doy_thursday - 1) / 7 + 1).ok()?;
    Some((iso_year, iso_week))
}

fn extract_datetime_int32_part(local_days: i64, subday_sec: i64, part: ExtractPart) -> Result<i32> {
    let val: i64 = match part {
        ExtractPart::Year => {
            let (year, _, _) = civil_from_days_wide(local_days)
                .ok_or_else(|| exec_datafusion_err!("[DATETIME_OVERFLOW] date out of range"))?;
            year
        }
        ExtractPart::YearOfWeek => {
            let (iso_y, _) = iso_week_of_year(local_days)
                .ok_or_else(|| exec_datafusion_err!("[DATETIME_OVERFLOW] ISO year out of range"))?;
            iso_y
        }
        ExtractPart::Quarter => {
            let (_, month, _) = civil_from_days_wide(local_days)
                .ok_or_else(|| exec_datafusion_err!("[DATETIME_OVERFLOW] date out of range"))?;
            i64::from((month - 1) / 3 + 1)
        }
        ExtractPart::Month => {
            let (_, month, _) = civil_from_days_wide(local_days)
                .ok_or_else(|| exec_datafusion_err!("[DATETIME_OVERFLOW] date out of range"))?;
            i64::from(month)
        }
        ExtractPart::Week => {
            let (_, iso_w) = iso_week_of_year(local_days)
                .ok_or_else(|| exec_datafusion_err!("[DATETIME_OVERFLOW] ISO week out of range"))?;
            i64::from(iso_w)
        }
        ExtractPart::Day | ExtractPart::DayOfMonth => {
            let (_, _, day) = civil_from_days_wide(local_days)
                .ok_or_else(|| exec_datafusion_err!("[DATETIME_OVERFLOW] date out of range"))?;
            i64::from(day)
        }
        ExtractPart::DayOfYear => {
            let (year, month, day) = civil_from_days_wide(local_days)
                .ok_or_else(|| exec_datafusion_err!("[DATETIME_OVERFLOW] date out of range"))?;
            let doy = day_of_year(year, month, day).ok_or_else(|| {
                exec_datafusion_err!("[DATETIME_OVERFLOW] day of year out of range")
            })?;
            i64::from(doy)
        }
        // `dow` = 0 (Sunday) .. 6 (Saturday); `isodow` = 1 (Monday) .. 7 (Sunday).
        ExtractPart::DowZeroSun => (local_days + 4).rem_euclid(7),
        ExtractPart::IsoDow => (local_days + 3).rem_euclid(7) + 1,
        ExtractPart::Hour => subday_sec.div_euclid(3_600),
        ExtractPart::Minute => (subday_sec.div_euclid(60)).rem_euclid(60),
        ExtractPart::Second => subday_sec.rem_euclid(60),
        ExtractPart::Epoch => {
            return exec_err!("unexpected EPOCH in integer date_part extraction");
        }
    };
    i32::try_from(val).map_err(|_| {
        exec_datafusion_err!("[DATETIME_OVERFLOW] date_part value {val} overflows Int32")
    })
}

impl DatePart {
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
        let rows = if is_scalar { 1 } else { number_rows };
        let raw_arr = source.to_array(rows)?;
        if raw_arr.is_empty() {
            return Ok(ColumnarValue::Array(new_empty_array(&out_dt)));
        }
        let arr = unpack_if_encoded(&raw_arr)?;
        let mut builder =
            Decimal128Builder::with_capacity(arr.len()).with_data_type(out_dt.clone());

        match arr.data_type() {
            DataType::Null => {
                for _ in 0..arr.len() {
                    builder.append_null();
                }
            }
            DataType::Date32 => {
                let a = arr
                    .as_primitive_opt::<Date32Type>()
                    .ok_or_else(|| exec_datafusion_err!("expected Date32"))?;
                let spark_tz = self.resolve_spark_tz(config)?;
                for i in 0..a.len() {
                    if a.is_null(i) {
                        builder.append_null();
                    } else if let Some(utc_us) = spark_tz.days_to_utc_micros(a.value(i)) {
                        let off = spark_tz.offset_secs_at_utc_ticks(utc_us, TimeUnit::Microsecond);
                        let local_us = i128::from(utc_us) + i128::from(off) * 1_000_000;
                        builder.append_value(local_us.rem_euclid(60_000_000));
                    } else {
                        builder.append_value(0);
                    }
                }
            }
            DataType::Date64 => {
                let a = arr
                    .as_primitive_opt::<Date64Type>()
                    .ok_or_else(|| exec_datafusion_err!("expected Date64"))?;
                for i in 0..a.len() {
                    if a.is_null(i) {
                        builder.append_null();
                    } else {
                        let ms_of_min = i128::from(a.value(i)).rem_euclid(60_000);
                        builder.append_value(ms_of_min * 1_000);
                    }
                }
            }
            DataType::Timestamp(unit, tz_opt) => {
                let spark_tz = if tz_opt.is_some() {
                    Some(self.resolve_spark_tz(config)?)
                } else {
                    None
                };
                let mut cached_span: Option<UtcSpan> = None;
                let mut extract_ts = |ticks: i64| -> i128 {
                    let off_secs = match spark_tz.as_ref() {
                        None => 0,
                        Some(tz) => {
                            let u_us_opt = match unit {
                                TimeUnit::Microsecond => Some(ticks),
                                TimeUnit::Nanosecond => Some(ticks.div_euclid(1_000)),
                                TimeUnit::Millisecond => ticks.checked_mul(1_000),
                                TimeUnit::Second => ticks.checked_mul(1_000_000),
                            };
                            if let Some(u_us) = u_us_opt {
                                let span = match cached_span {
                                    Some(s) if s.contains(u_us) => s,
                                    _ => {
                                        let s = tz.utc_span_at_micros(u_us);
                                        cached_span = Some(s);
                                        s
                                    }
                                };
                                span.offset_secs
                            } else {
                                tz.offset_secs_at_utc_ticks(ticks, *unit)
                            }
                        }
                    };
                    match unit {
                        TimeUnit::Second => {
                            (i128::from(ticks) + i128::from(off_secs)).rem_euclid(60) * 1_000_000
                        }
                        TimeUnit::Millisecond => {
                            (i128::from(ticks) + i128::from(off_secs) * 1_000).rem_euclid(60_000)
                                * 1_000
                        }
                        TimeUnit::Microsecond => (i128::from(ticks)
                            + i128::from(off_secs) * 1_000_000)
                            .rem_euclid(60_000_000),
                        TimeUnit::Nanosecond => (i128::from(ticks)
                            + i128::from(off_secs) * 1_000_000_000)
                            .rem_euclid(60_000_000_000),
                    }
                };
                macro_rules! loop_ts {
                    ($ty:ty) => {{
                        let a = arr
                            .as_primitive_opt::<$ty>()
                            .ok_or_else(|| exec_datafusion_err!("expected Timestamp array"))?;
                        for i in 0..a.len() {
                            if a.is_null(i) {
                                builder.append_null();
                            } else {
                                builder.append_value(extract_ts(a.value(i)));
                            }
                        }
                    }};
                }
                match unit {
                    TimeUnit::Second => loop_ts!(TimestampSecondType),
                    TimeUnit::Millisecond => loop_ts!(TimestampMillisecondType),
                    TimeUnit::Microsecond => loop_ts!(TimestampMicrosecondType),
                    TimeUnit::Nanosecond => loop_ts!(TimestampNanosecondType),
                }
            }
            DataType::Time32(TimeUnit::Second) => {
                let a = arr
                    .as_primitive_opt::<Time32SecondType>()
                    .ok_or_else(|| exec_datafusion_err!("expected Time32(Second)"))?;
                for i in 0..a.len() {
                    if a.is_null(i) {
                        builder.append_null();
                    } else {
                        builder.append_value(i128::from(a.value(i)).rem_euclid(60));
                    }
                }
            }
            DataType::Time32(TimeUnit::Millisecond) => {
                let a = arr
                    .as_primitive_opt::<Time32MillisecondType>()
                    .ok_or_else(|| exec_datafusion_err!("expected Time32(Millisecond)"))?;
                for i in 0..a.len() {
                    if a.is_null(i) {
                        builder.append_null();
                    } else {
                        builder.append_value(i128::from(a.value(i)).rem_euclid(60_000));
                    }
                }
            }
            DataType::Time64(TimeUnit::Microsecond) => {
                let a = arr
                    .as_primitive_opt::<Time64MicrosecondType>()
                    .ok_or_else(|| exec_datafusion_err!("expected Time64(Microsecond)"))?;
                for i in 0..a.len() {
                    if a.is_null(i) {
                        builder.append_null();
                    } else {
                        builder.append_value(i128::from(a.value(i)).rem_euclid(60_000_000));
                    }
                }
            }
            DataType::Time64(TimeUnit::Nanosecond) => {
                let a = arr
                    .as_primitive_opt::<Time64NanosecondType>()
                    .ok_or_else(|| exec_datafusion_err!("expected Time64(Nanosecond)"))?;
                for i in 0..a.len() {
                    if a.is_null(i) {
                        builder.append_null();
                    } else {
                        builder.append_value(i128::from(a.value(i)).rem_euclid(60_000_000_000));
                    }
                }
            }
            DataType::Duration(TimeUnit::Second) => {
                let a = arr
                    .as_primitive_opt::<DurationSecondType>()
                    .ok_or_else(|| exec_datafusion_err!("expected Duration(Second)"))?;
                for i in 0..a.len() {
                    if a.is_null(i) {
                        builder.append_null();
                    } else {
                        builder.append_value((i128::from(a.value(i)) % 60) * 1_000_000);
                    }
                }
            }
            DataType::Duration(TimeUnit::Millisecond) => {
                let a = arr
                    .as_primitive_opt::<DurationMillisecondType>()
                    .ok_or_else(|| exec_datafusion_err!("expected Duration(Millisecond)"))?;
                for i in 0..a.len() {
                    if a.is_null(i) {
                        builder.append_null();
                    } else {
                        builder.append_value((i128::from(a.value(i)) % 60_000) * 1_000);
                    }
                }
            }
            DataType::Duration(TimeUnit::Microsecond) => {
                let a = arr
                    .as_primitive_opt::<DurationMicrosecondType>()
                    .ok_or_else(|| exec_datafusion_err!("expected Duration(Microsecond)"))?;
                for i in 0..a.len() {
                    if a.is_null(i) {
                        builder.append_null();
                    } else {
                        builder.append_value(i128::from(a.value(i)) % 60_000_000);
                    }
                }
            }
            DataType::Duration(TimeUnit::Nanosecond) => {
                let a = arr
                    .as_primitive_opt::<DurationNanosecondType>()
                    .ok_or_else(|| exec_datafusion_err!("expected Duration(Nanosecond)"))?;
                for i in 0..a.len() {
                    if a.is_null(i) {
                        builder.append_null();
                    } else {
                        builder.append_value(i128::from(a.value(i)) % 60_000_000_000);
                    }
                }
            }
            DataType::Interval(IntervalUnit::DayTime) => {
                let a = arr
                    .as_primitive_opt::<IntervalDayTimeType>()
                    .ok_or_else(|| exec_datafusion_err!("expected Interval(DayTime)"))?;
                for i in 0..a.len() {
                    if a.is_null(i) {
                        builder.append_null();
                    } else {
                        builder
                            .append_value((i128::from(a.value(i).milliseconds) % 60_000) * 1_000);
                    }
                }
            }
            DataType::Interval(IntervalUnit::MonthDayNano) => {
                let a = arr
                    .as_primitive_opt::<IntervalMonthDayNanoType>()
                    .ok_or_else(|| exec_datafusion_err!("expected Interval(MonthDayNano)"))?;
                for i in 0..a.len() {
                    if a.is_null(i) {
                        builder.append_null();
                    } else {
                        builder.append_value(
                            (i128::from(a.value(i).nanoseconds) % 60_000_000_000) / 1_000,
                        );
                    }
                }
            }
            other => {
                return exec_err!("Spark `date_part` SECOND unsupported on type {other}");
            }
        }

        let built: ArrayRef = Arc::new(builder.finish());
        if is_scalar {
            Ok(ColumnarValue::Scalar(ScalarValue::try_from_array(
                built.as_ref(),
                0,
            )?))
        } else {
            Ok(ColumnarValue::Array(built))
        }
    }

    fn invoke_epoch(
        &self,
        source: &ColumnarValue,
        precision: u8,
        scale: i8,
        config: &ConfigOptions,
        number_rows: usize,
    ) -> Result<ColumnarValue> {
        let out_dt = DataType::Decimal128(precision, scale);
        let max_val = if precision == 21 {
            MAX_DEC21
        } else {
            MAX_DEC18
        };
        let is_scalar = matches!(source, ColumnarValue::Scalar(_));
        let rows = if is_scalar { 1 } else { number_rows };
        let raw_arr = source.to_array(rows)?;
        if raw_arr.is_empty() {
            return Ok(ColumnarValue::Array(new_empty_array(&out_dt)));
        }
        let arr = unpack_if_encoded(&raw_arr)?;
        let mut builder =
            Decimal128Builder::with_capacity(arr.len()).with_data_type(out_dt.clone());
        let check_epoch = |v: i128| -> Result<i128> {
            if v.abs() > max_val {
                return exec_err!(
                    "[NUMERIC_VALUE_OUT_OF_RANGE] Epoch value {v} overflows Decimal({precision}, {scale})"
                );
            }
            Ok(v)
        };

        match arr.data_type() {
            DataType::Null => {
                for _ in 0..arr.len() {
                    builder.append_null();
                }
            }
            DataType::Date32 => {
                let a = arr
                    .as_primitive_opt::<Date32Type>()
                    .ok_or_else(|| exec_datafusion_err!("expected Date32"))?;
                let spark_tz = self.resolve_spark_tz(config)?;
                for i in 0..a.len() {
                    if a.is_null(i) {
                        builder.append_null();
                    } else if let Some(us) = spark_tz.days_to_utc_micros(a.value(i)) {
                        builder.append_value(check_epoch(i128::from(us))?);
                    } else {
                        builder.append_value(check_epoch(i128::from(a.value(i)) * 86_400_000_000)?);
                    }
                }
            }
            DataType::Date64 => {
                let a = arr
                    .as_primitive_opt::<Date64Type>()
                    .ok_or_else(|| exec_datafusion_err!("expected Date64"))?;
                let spark_tz = self.resolve_spark_tz(config)?;
                for i in 0..a.len() {
                    if a.is_null(i) {
                        builder.append_null();
                    } else {
                        let days = a.value(i).div_euclid(86_400_000);
                        if let Ok(d32) = i32::try_from(days)
                            && let Some(us) = spark_tz.days_to_utc_micros(d32)
                        {
                            builder.append_value(check_epoch(i128::from(us))?);
                        } else {
                            builder.append_value(check_epoch(i128::from(a.value(i)) * 1_000)?);
                        }
                    }
                }
            }
            DataType::Timestamp(TimeUnit::Second, _) => {
                let a = arr
                    .as_primitive_opt::<TimestampSecondType>()
                    .ok_or_else(|| exec_datafusion_err!("expected Timestamp(Second)"))?;
                for i in 0..a.len() {
                    if a.is_null(i) {
                        builder.append_null();
                    } else {
                        builder.append_value(check_epoch(i128::from(a.value(i)) * 1_000_000)?);
                    }
                }
            }
            DataType::Timestamp(TimeUnit::Millisecond, _) => {
                let a = arr
                    .as_primitive_opt::<TimestampMillisecondType>()
                    .ok_or_else(|| exec_datafusion_err!("expected Timestamp(Millisecond)"))?;
                for i in 0..a.len() {
                    if a.is_null(i) {
                        builder.append_null();
                    } else {
                        builder.append_value(check_epoch(i128::from(a.value(i)) * 1_000)?);
                    }
                }
            }
            DataType::Timestamp(TimeUnit::Microsecond, _) => {
                let a = arr
                    .as_primitive_opt::<TimestampMicrosecondType>()
                    .ok_or_else(|| exec_datafusion_err!("expected Timestamp(Microsecond)"))?;
                for i in 0..a.len() {
                    if a.is_null(i) {
                        builder.append_null();
                    } else {
                        builder.append_value(check_epoch(i128::from(a.value(i)))?);
                    }
                }
            }
            DataType::Timestamp(TimeUnit::Nanosecond, _) => {
                let a = arr
                    .as_primitive_opt::<TimestampNanosecondType>()
                    .ok_or_else(|| exec_datafusion_err!("expected Timestamp(Nanosecond)"))?;
                for i in 0..a.len() {
                    if a.is_null(i) {
                        builder.append_null();
                    } else {
                        builder.append_value(check_epoch(i128::from(a.value(i)))?);
                    }
                }
            }
            DataType::Time32(TimeUnit::Second) => {
                let a = arr
                    .as_primitive_opt::<Time32SecondType>()
                    .ok_or_else(|| exec_datafusion_err!("expected Time32(Second)"))?;
                for i in 0..a.len() {
                    if a.is_null(i) {
                        builder.append_null();
                    } else {
                        builder.append_value(check_epoch(i128::from(a.value(i)) * 1_000_000)?);
                    }
                }
            }
            DataType::Time32(TimeUnit::Millisecond) => {
                let a = arr
                    .as_primitive_opt::<Time32MillisecondType>()
                    .ok_or_else(|| exec_datafusion_err!("expected Time32(Millisecond)"))?;
                for i in 0..a.len() {
                    if a.is_null(i) {
                        builder.append_null();
                    } else {
                        builder.append_value(check_epoch(i128::from(a.value(i)) * 1_000)?);
                    }
                }
            }
            DataType::Time64(TimeUnit::Microsecond) => {
                let a = arr
                    .as_primitive_opt::<Time64MicrosecondType>()
                    .ok_or_else(|| exec_datafusion_err!("expected Time64(Microsecond)"))?;
                for i in 0..a.len() {
                    if a.is_null(i) {
                        builder.append_null();
                    } else {
                        builder.append_value(check_epoch(i128::from(a.value(i)))?);
                    }
                }
            }
            DataType::Time64(TimeUnit::Nanosecond) => {
                let a = arr
                    .as_primitive_opt::<Time64NanosecondType>()
                    .ok_or_else(|| exec_datafusion_err!("expected Time64(Nanosecond)"))?;
                for i in 0..a.len() {
                    if a.is_null(i) {
                        builder.append_null();
                    } else {
                        builder.append_value(check_epoch(i128::from(a.value(i)))?);
                    }
                }
            }
            other => {
                return exec_err!("Spark `date_part` EPOCH unsupported on type {other}");
            }
        }

        let built: ArrayRef = Arc::new(builder.finish());
        if is_scalar {
            Ok(ColumnarValue::Scalar(ScalarValue::try_from_array(
                built.as_ref(),
                0,
            )?))
        } else {
            Ok(ColumnarValue::Array(built))
        }
    }

    fn invoke_integer_or_tinyint_part(
        &self,
        part: ExtractPart,
        source: &ColumnarValue,
        ret_dt: &DataType,
        config: &ConfigOptions,
        number_rows: usize,
    ) -> Result<ColumnarValue> {
        let is_scalar = matches!(source, ColumnarValue::Scalar(_));
        if is_empty_or_any_all_null(number_rows, &[source]) {
            return if is_scalar {
                Ok(ColumnarValue::Scalar(ScalarValue::try_from(ret_dt)?))
            } else if number_rows == 0 {
                Ok(ColumnarValue::Array(new_empty_array(ret_dt)))
            } else {
                Ok(ColumnarValue::Array(new_null_array(ret_dt, number_rows)))
            };
        }

        let rows = if is_scalar { 1 } else { number_rows };
        let arr = unpack_if_encoded(&source.to_array(rows)?)?;

        let finish_i8_or_i32 = |vals: Vec<Option<i8>>| -> Result<ArrayRef> {
            match ret_dt {
                DataType::Int8 => {
                    let mut b = Int8Builder::with_capacity(vals.len());
                    for v in vals {
                        b.append_option(v);
                    }
                    Ok(Arc::new(b.finish()))
                }
                DataType::Int32 => {
                    let mut b = Int32Builder::with_capacity(vals.len());
                    for v in vals {
                        b.append_option(v.map(i32::from));
                    }
                    Ok(Arc::new(b.finish()))
                }
                other => exec_err!("unexpected return type {other} for interval field"),
            }
        };

        let out_arr: ArrayRef = match arr.data_type() {
            DataType::Null => new_null_array(ret_dt, arr.len()),
            DataType::Date32 => {
                let a = arr
                    .as_primitive_opt::<Date32Type>()
                    .ok_or_else(|| exec_datafusion_err!("expected Date32"))?;
                let mut b = Int32Builder::with_capacity(a.len());
                for i in 0..a.len() {
                    if a.is_null(i) {
                        b.append_null();
                    } else {
                        b.append_value(extract_datetime_int32_part(
                            i64::from(a.value(i)),
                            0,
                            part,
                        )?);
                    }
                }
                Arc::new(b.finish())
            }
            DataType::Date64 => {
                let a = arr
                    .as_primitive_opt::<Date64Type>()
                    .ok_or_else(|| exec_datafusion_err!("expected Date64"))?;
                let mut b = Int32Builder::with_capacity(a.len());
                for i in 0..a.len() {
                    if a.is_null(i) {
                        b.append_null();
                    } else {
                        let ms = a.value(i);
                        let days = ms.div_euclid(86_400_000);
                        let sec_of_day = ms.rem_euclid(86_400_000) / 1_000;
                        b.append_value(extract_datetime_int32_part(days, sec_of_day, part)?);
                    }
                }
                Arc::new(b.finish())
            }
            DataType::Timestamp(unit, tz_opt) => {
                let spark_tz = if tz_opt.is_some() {
                    Some(self.resolve_spark_tz(config)?)
                } else {
                    None
                };
                let mut cached_span: Option<UtcSpan> = None;
                let mut extract_ts = |ticks: i64| -> Result<i32> {
                    let off_secs = match spark_tz.as_ref() {
                        None => 0,
                        Some(tz) => {
                            let u_us_opt = match unit {
                                TimeUnit::Microsecond => Some(ticks),
                                TimeUnit::Nanosecond => Some(ticks.div_euclid(1_000)),
                                TimeUnit::Millisecond => ticks.checked_mul(1_000),
                                TimeUnit::Second => ticks.checked_mul(1_000_000),
                            };
                            if let Some(u_us) = u_us_opt {
                                let span = match cached_span {
                                    Some(s) if s.contains(u_us) => s,
                                    _ => {
                                        let s = tz.utc_span_at_micros(u_us);
                                        cached_span = Some(s);
                                        s
                                    }
                                };
                                span.offset_secs
                            } else {
                                tz.offset_secs_at_utc_ticks(ticks, *unit)
                            }
                        }
                    };
                    let off = i128::from(off_secs);
                    let (local_days_i128, subday_sec_i128) = match unit {
                        TimeUnit::Second => {
                            let ls = i128::from(ticks) + off;
                            (ls.div_euclid(86_400), ls.rem_euclid(86_400))
                        }
                        TimeUnit::Millisecond => {
                            let lms = i128::from(ticks) + off * 1_000;
                            (
                                lms.div_euclid(86_400_000),
                                lms.rem_euclid(86_400_000) / 1_000,
                            )
                        }
                        TimeUnit::Microsecond => {
                            let lus = i128::from(ticks) + off * 1_000_000;
                            (
                                lus.div_euclid(86_400_000_000),
                                lus.rem_euclid(86_400_000_000) / 1_000_000,
                            )
                        }
                        TimeUnit::Nanosecond => {
                            let lns = i128::from(ticks) + off * 1_000_000_000;
                            (
                                lns.div_euclid(86_400_000_000_000),
                                lns.rem_euclid(86_400_000_000_000) / 1_000_000_000,
                            )
                        }
                    };
                    let local_days = i64::try_from(local_days_i128).map_err(|_| {
                        exec_datafusion_err!("[DATETIME_OVERFLOW] timestamp day out of range")
                    })?;
                    extract_datetime_int32_part(local_days, subday_sec_i128 as i64, part)
                };

                macro_rules! eval_ts {
                    ($ty:ty) => {{
                        let a: &PrimitiveArray<$ty> = arr
                            .as_primitive_opt()
                            .ok_or_else(|| exec_datafusion_err!("expected Timestamp array"))?;
                        let mut b = Int32Builder::with_capacity(a.len());
                        for i in 0..a.len() {
                            if a.is_null(i) {
                                b.append_null();
                            } else {
                                b.append_value(extract_ts(a.value(i))?);
                            }
                        }
                        Arc::new(b.finish()) as ArrayRef
                    }};
                }
                match unit {
                    TimeUnit::Second => eval_ts!(TimestampSecondType),
                    TimeUnit::Millisecond => eval_ts!(TimestampMillisecondType),
                    TimeUnit::Microsecond => eval_ts!(TimestampMicrosecondType),
                    TimeUnit::Nanosecond => eval_ts!(TimestampNanosecondType),
                }
            }
            DataType::Time32(TimeUnit::Second) => {
                let a = arr
                    .as_primitive_opt::<Time32SecondType>()
                    .ok_or_else(|| exec_datafusion_err!("expected Time32(Second)"))?;
                let mut b = Int32Builder::with_capacity(a.len());
                for i in 0..a.len() {
                    if a.is_null(i) {
                        b.append_null();
                    } else {
                        b.append_value(extract_datetime_int32_part(
                            0,
                            i64::from(a.value(i)),
                            part,
                        )?);
                    }
                }
                Arc::new(b.finish())
            }
            DataType::Time32(TimeUnit::Millisecond) => {
                let a = arr
                    .as_primitive_opt::<Time32MillisecondType>()
                    .ok_or_else(|| exec_datafusion_err!("expected Time32(Millisecond)"))?;
                let mut b = Int32Builder::with_capacity(a.len());
                for i in 0..a.len() {
                    if a.is_null(i) {
                        b.append_null();
                    } else {
                        b.append_value(extract_datetime_int32_part(
                            0,
                            i64::from(a.value(i)).div_euclid(1_000),
                            part,
                        )?);
                    }
                }
                Arc::new(b.finish())
            }
            DataType::Time64(TimeUnit::Microsecond) => {
                let a = arr
                    .as_primitive_opt::<Time64MicrosecondType>()
                    .ok_or_else(|| exec_datafusion_err!("expected Time64(Microsecond)"))?;
                let mut b = Int32Builder::with_capacity(a.len());
                for i in 0..a.len() {
                    if a.is_null(i) {
                        b.append_null();
                    } else {
                        b.append_value(extract_datetime_int32_part(
                            0,
                            a.value(i).div_euclid(1_000_000),
                            part,
                        )?);
                    }
                }
                Arc::new(b.finish())
            }
            DataType::Time64(TimeUnit::Nanosecond) => {
                let a = arr
                    .as_primitive_opt::<Time64NanosecondType>()
                    .ok_or_else(|| exec_datafusion_err!("expected Time64(Nanosecond)"))?;
                let mut b = Int32Builder::with_capacity(a.len());
                for i in 0..a.len() {
                    if a.is_null(i) {
                        b.append_null();
                    } else {
                        b.append_value(extract_datetime_int32_part(
                            0,
                            a.value(i).div_euclid(1_000_000_000),
                            part,
                        )?);
                    }
                }
                Arc::new(b.finish())
            }
            DataType::Interval(IntervalUnit::YearMonth) => {
                let a = arr
                    .as_primitive_opt::<IntervalYearMonthType>()
                    .ok_or_else(|| exec_datafusion_err!("expected Interval(YearMonth)"))?;
                match part {
                    ExtractPart::Year => {
                        let mut b = Int32Builder::with_capacity(a.len());
                        for i in 0..a.len() {
                            if a.is_null(i) {
                                b.append_null();
                            } else {
                                b.append_value(a.value(i) / 12);
                            }
                        }
                        Arc::new(b.finish())
                    }
                    ExtractPart::Month => {
                        let mut vals = Vec::with_capacity(a.len());
                        for i in 0..a.len() {
                            vals.push((!a.is_null(i)).then(|| (a.value(i) % 12) as i8));
                        }
                        finish_i8_or_i32(vals)?
                    }
                    _ => return exec_err!("unsupported field {part:?} on YearMonth interval"),
                }
            }
            DataType::Duration(unit) => {
                let (ticks_per_day, ticks_per_hour, ticks_per_min, ticks_per_sec) = match unit {
                    TimeUnit::Second => (86_400_i64, 3_600_i64, 60_i64, 1_i64),
                    TimeUnit::Millisecond => (86_400_000, 3_600_000, 60_000, 1_000),
                    TimeUnit::Microsecond => (86_400_000_000, 3_600_000_000, 60_000_000, 1_000_000),
                    TimeUnit::Nanosecond => (
                        86_400_000_000_000,
                        3_600_000_000_000,
                        60_000_000_000,
                        1_000_000_000,
                    ),
                };
                macro_rules! eval_dur {
                    ($ty:ty) => {{
                        let a = arr
                            .as_primitive_opt::<$ty>()
                            .ok_or_else(|| exec_datafusion_err!("expected Duration array"))?;
                        match part {
                            ExtractPart::Day => {
                                let mut b = Int32Builder::with_capacity(a.len());
                                for i in 0..a.len() {
                                    if a.is_null(i) {
                                        b.append_null();
                                    } else {
                                        let days = i32::try_from(a.value(i) / ticks_per_day)
                                            .map_err(|_| interval_overflow_err("DAY"))?;
                                        b.append_value(days);
                                    }
                                }
                                Arc::new(b.finish()) as ArrayRef
                            }
                            ExtractPart::Hour => {
                                let mut vals = Vec::with_capacity(a.len());
                                for i in 0..a.len() {
                                    vals.push((!a.is_null(i)).then(|| {
                                        ((a.value(i) % ticks_per_day) / ticks_per_hour) as i8
                                    }));
                                }
                                finish_i8_or_i32(vals)?
                            }
                            ExtractPart::Minute => {
                                let mut vals = Vec::with_capacity(a.len());
                                for i in 0..a.len() {
                                    vals.push((!a.is_null(i)).then(|| {
                                        ((a.value(i) % ticks_per_hour) / ticks_per_min) as i8
                                    }));
                                }
                                finish_i8_or_i32(vals)?
                            }
                            ExtractPart::Second => {
                                let mut b = Int32Builder::with_capacity(a.len());
                                for i in 0..a.len() {
                                    if a.is_null(i) {
                                        b.append_null();
                                    } else {
                                        b.append_value(
                                            ((a.value(i) % ticks_per_min) / ticks_per_sec) as i32,
                                        );
                                    }
                                }
                                Arc::new(b.finish()) as ArrayRef
                            }
                            _ => {
                                return exec_err!(
                                    "unsupported field {part:?} on Duration({unit:?})"
                                );
                            }
                        }
                    }};
                }
                match unit {
                    TimeUnit::Second => eval_dur!(DurationSecondType),
                    TimeUnit::Millisecond => eval_dur!(DurationMillisecondType),
                    TimeUnit::Microsecond => eval_dur!(DurationMicrosecondType),
                    TimeUnit::Nanosecond => eval_dur!(DurationNanosecondType),
                }
            }
            DataType::Interval(IntervalUnit::DayTime) => {
                let a = arr
                    .as_primitive_opt::<IntervalDayTimeType>()
                    .ok_or_else(|| exec_datafusion_err!("expected Interval(DayTime)"))?;
                match part {
                    ExtractPart::Day => {
                        let mut b = Int32Builder::with_capacity(a.len());
                        for i in 0..a.len() {
                            if a.is_null(i) {
                                b.append_null();
                            } else {
                                let v = a.value(i);
                                let days = v
                                    .days
                                    .checked_add(v.milliseconds / 86_400_000)
                                    .ok_or_else(|| interval_overflow_err("DAY"))?;
                                b.append_value(days);
                            }
                        }
                        Arc::new(b.finish())
                    }
                    ExtractPart::Hour => {
                        let mut vals = Vec::with_capacity(a.len());
                        for i in 0..a.len() {
                            vals.push((!a.is_null(i)).then(|| {
                                ((a.value(i).milliseconds % 86_400_000) / 3_600_000) as i8
                            }));
                        }
                        finish_i8_or_i32(vals)?
                    }
                    ExtractPart::Minute => {
                        let mut vals = Vec::with_capacity(a.len());
                        for i in 0..a.len() {
                            vals.push(
                                (!a.is_null(i)).then(|| {
                                    ((a.value(i).milliseconds % 3_600_000) / 60_000) as i8
                                }),
                            );
                        }
                        finish_i8_or_i32(vals)?
                    }
                    ExtractPart::Second => {
                        let mut b = Int32Builder::with_capacity(a.len());
                        for i in 0..a.len() {
                            if a.is_null(i) {
                                b.append_null();
                            } else {
                                b.append_value((a.value(i).milliseconds % 60_000) / 1_000);
                            }
                        }
                        Arc::new(b.finish())
                    }
                    _ => return exec_err!("unsupported field {part:?} on Interval(DayTime)"),
                }
            }
            DataType::Interval(IntervalUnit::MonthDayNano) => {
                let a = arr
                    .as_primitive_opt::<IntervalMonthDayNanoType>()
                    .ok_or_else(|| exec_datafusion_err!("expected Interval(MonthDayNano)"))?;
                match part {
                    ExtractPart::Year => {
                        let mut b = Int32Builder::with_capacity(a.len());
                        for i in 0..a.len() {
                            if a.is_null(i) {
                                b.append_null();
                            } else {
                                b.append_value(a.value(i).months / 12);
                            }
                        }
                        Arc::new(b.finish())
                    }
                    ExtractPart::Month => {
                        let mut vals = Vec::with_capacity(a.len());
                        for i in 0..a.len() {
                            vals.push((!a.is_null(i)).then(|| (a.value(i).months % 12) as i8));
                        }
                        finish_i8_or_i32(vals)?
                    }
                    ExtractPart::Day => {
                        let mut b = Int32Builder::with_capacity(a.len());
                        for i in 0..a.len() {
                            if a.is_null(i) {
                                b.append_null();
                            } else {
                                let v = a.value(i);
                                let days_in_ns = (v.nanoseconds / 86_400_000_000_000) as i32;
                                let days = v
                                    .days
                                    .checked_add(days_in_ns)
                                    .ok_or_else(|| interval_overflow_err("DAY"))?;
                                b.append_value(days);
                            }
                        }
                        Arc::new(b.finish())
                    }
                    ExtractPart::Hour => {
                        let mut vals = Vec::with_capacity(a.len());
                        for i in 0..a.len() {
                            vals.push((!a.is_null(i)).then(|| {
                                ((a.value(i).nanoseconds % 86_400_000_000_000) / 3_600_000_000_000)
                                    as i8
                            }));
                        }
                        finish_i8_or_i32(vals)?
                    }
                    ExtractPart::Minute => {
                        let mut vals = Vec::with_capacity(a.len());
                        for i in 0..a.len() {
                            vals.push((!a.is_null(i)).then(|| {
                                ((a.value(i).nanoseconds % 3_600_000_000_000) / 60_000_000_000)
                                    as i8
                            }));
                        }
                        finish_i8_or_i32(vals)?
                    }
                    ExtractPart::Second => {
                        let mut b = Int32Builder::with_capacity(a.len());
                        for i in 0..a.len() {
                            if a.is_null(i) {
                                b.append_null();
                            } else {
                                b.append_value(
                                    ((a.value(i).nanoseconds % 60_000_000_000) / 1_000_000_000)
                                        as i32,
                                );
                            }
                        }
                        Arc::new(b.finish())
                    }
                    _ => return exec_err!("unsupported field {part:?} on CalendarInterval"),
                }
            }
            other => {
                return exec_err!("Spark `date_part` unsupported source type {other}");
            }
        };

        if is_scalar {
            Ok(ColumnarValue::Scalar(ScalarValue::try_from_array(
                out_arr.as_ref(),
                0,
            )?))
        } else {
            Ok(ColumnarValue::Array(out_arr))
        }
    }
}

impl ScalarUDFImpl for DatePart {
    fn name(&self) -> &str {
        "date_part"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn coerce_types(&self, arg_types: &[DataType]) -> Result<Vec<DataType>> {
        let [part_dt, val_dt] = arg_types else {
            return plan_err!("`date_part` requires 2 arguments, got {}", arg_types.len());
        };
        let part_coerced = match unwrap_dictionary_and_ree(part_dt) {
            DataType::Null => DataType::Utf8,
            dt if dt.is_string() => part_dt.clone(),
            _ => {
                return plan_err!(
                    "[DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE] `date_part` field parameter must be STRING, got {part_dt}"
                );
            }
        };
        let val_coerced = match unwrap_dictionary_and_ree(val_dt) {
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
        let temporal_nullable = temporal_field.is_nullable()
            || temporal_field.data_type().is_null()
            || unpacked_values_nullable(temporal_field.data_type())
            || part_field.is_nullable()
            || part_field.data_type().is_null()
            || unpacked_values_nullable(part_field.data_type());

        if part_field.data_type().is_null() {
            return Ok(Arc::new(Field::new(self.name(), DataType::Float64, true)));
        }

        if let Some(sv) = *field_opt {
            if sv.is_null() {
                return Ok(Arc::new(Field::new(self.name(), DataType::Float64, true)));
            }
            if let Some(raw_part) = scalar_string_value(sv)? {
                let dt = self.return_type_for_part(raw_part, temporal_field.as_ref())?;
                return Ok(Arc::new(Field::new(self.name(), dt, temporal_nullable)));
            }
        }

        let field = self.inner.return_field_from_args(args)?;
        Ok(Arc::new(
            field.as_ref().clone().with_nullable(temporal_nullable),
        ))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let [first, second] = args.args.as_slice() else {
            return exec_err!(
                "Spark `date_part` requires 2 arguments, got {}",
                args.args.len()
            );
        };

        if let ColumnarValue::Scalar(sv) = first {
            if sv.is_null() {
                let ret_dt = args.return_field.data_type().clone();
                return if matches!(second, ColumnarValue::Scalar(_)) {
                    Ok(ColumnarValue::Scalar(ScalarValue::try_from(&ret_dt)?))
                } else if args.number_rows == 0 {
                    Ok(ColumnarValue::Array(new_empty_array(&ret_dt)))
                } else {
                    Ok(ColumnarValue::Array(new_null_array(
                        &ret_dt,
                        args.number_rows,
                    )))
                };
            }
            if let Some(raw_part) = scalar_string_value(sv)? {
                let Some(part) = ExtractPart::parse(raw_part) else {
                    return exec_err!(
                        "[INVALID_EXTRACT_FIELD_TYPE] Unsupported extract field '{raw_part}'"
                    );
                };
                match part {
                    ExtractPart::Epoch if !self.integer_seconds => {
                        let (p, s) = epoch_decimal_type(&second.data_type());
                        return self.invoke_epoch(
                            second,
                            p,
                            s,
                            &args.config_options,
                            args.number_rows,
                        );
                    }
                    ExtractPart::Second if !self.integer_seconds => {
                        let (p, s) = seconds_decimal_type(&second.data_type());
                        return self.invoke_decimal_seconds(
                            second,
                            p,
                            s,
                            &args.config_options,
                            args.number_rows,
                        );
                    }
                    _ => {
                        return self.invoke_integer_or_tinyint_part(
                            part,
                            second,
                            args.return_field.data_type(),
                            &args.config_options,
                            args.number_rows,
                        );
                    }
                }
            }
        }

        self.inner.invoke_with_args(args)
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
        let Ok(Some(part_str)) = scalar_string_value(part_sv) else {
            return Ok(PreimageResult::None);
        };
        if ExtractPart::parse(part_str) != Some(ExtractPart::Year) {
            return Ok(PreimageResult::None);
        }
        let Expr::Literal(lit_val, _) = lit_expr else {
            return Ok(PreimageResult::None);
        };
        if lit_val.is_null() {
            return Ok(PreimageResult::None);
        }
        let target_year: i64 = match lit_val {
            ScalarValue::Int32(Some(y)) => i64::from(*y),
            ScalarValue::Int64(Some(y)) => *y,
            ScalarValue::Float64(Some(f)) if f.is_finite() && f.fract() == 0.0 => {
                if *f < (i32::MIN as f64) || *f > (i32::MAX as f64) {
                    return Ok(PreimageResult::None);
                }
                *f as i64
            }
            _ => return Ok(PreimageResult::None),
        };
        let Some(next_year) = target_year.checked_add(1) else {
            return Ok(PreimageResult::None);
        };
        let (Some(start_days_i64), Some(next_days_i64)) = (
            days_from_civil(target_year, 1, 1),
            days_from_civil(next_year, 1, 1),
        ) else {
            return Ok(PreimageResult::None);
        };
        let (Ok(start_d32), Ok(next_d32)) =
            (i32::try_from(start_days_i64), i32::try_from(next_days_i64))
        else {
            return Ok(PreimageResult::None);
        };

        let val_dt = info.get_data_type(value_expr)?;
        match &val_dt {
            DataType::Date32 => {
                if start_d32 >= next_d32 {
                    return Ok(PreimageResult::None);
                }
                Ok(PreimageResult::Range {
                    expr: value_expr.clone(),
                    interval: Box::new(Interval::try_new(
                        ScalarValue::Date32(Some(start_d32)),
                        ScalarValue::Date32(Some(next_d32)),
                    )?),
                })
            }
            DataType::Date64 => {
                let (Some(lo), Some(hi)) = (
                    i64::from(start_d32).checked_mul(86_400_000),
                    i64::from(next_d32).checked_mul(86_400_000),
                ) else {
                    return Ok(PreimageResult::None);
                };
                if lo >= hi {
                    return Ok(PreimageResult::None);
                }
                Ok(PreimageResult::Range {
                    expr: value_expr.clone(),
                    interval: Box::new(Interval::try_new(
                        ScalarValue::Date64(Some(lo)),
                        ScalarValue::Date64(Some(hi)),
                    )?),
                })
            }
            DataType::Timestamp(unit, tz_opt) => {
                let make_ts = |v: i64| match unit {
                    TimeUnit::Second => ScalarValue::TimestampSecond(Some(v), tz_opt.clone()),
                    TimeUnit::Millisecond => {
                        ScalarValue::TimestampMillisecond(Some(v), tz_opt.clone())
                    }
                    TimeUnit::Microsecond => {
                        ScalarValue::TimestampMicrosecond(Some(v), tz_opt.clone())
                    }
                    TimeUnit::Nanosecond => {
                        ScalarValue::TimestampNanosecond(Some(v), tz_opt.clone())
                    }
                };
                let ticks_per_day: i128 = match unit {
                    TimeUnit::Second => 86_400,
                    TimeUnit::Millisecond => 86_400_000,
                    TimeUnit::Microsecond => 86_400_000_000,
                    TimeUnit::Nanosecond => 86_400_000_000_000,
                };
                let (lo, hi) = if tz_opt.is_some() {
                    let spark_tz = self.resolve_spark_tz(info.config_options())?;
                    let (Some(start_us), Some(next_us)) = (
                        spark_tz.days_to_utc_micros(start_d32),
                        spark_tz.days_to_utc_micros(next_d32),
                    ) else {
                        return Ok(PreimageResult::None);
                    };
                    if !is_offset_stable_36h(&spark_tz, start_us, TimeUnit::Microsecond)
                        || !is_offset_stable_36h(&spark_tz, next_us, TimeUnit::Microsecond)
                    {
                        return Ok(PreimageResult::None);
                    }
                    let (Some(lo_t), Some(next_t)) = (
                        spark_tz.days_to_utc_ticks(start_d32, *unit),
                        spark_tz.days_to_utc_ticks(next_d32, *unit),
                    ) else {
                        return Ok(PreimageResult::None);
                    };
                    if spark_tz.offset_secs_at_utc_ticks(lo_t, *unit)
                        != spark_tz.offset_secs_at_utc_ticks(next_t, *unit)
                    {
                        return Ok(PreimageResult::None);
                    }
                    (lo_t, next_t)
                } else {
                    let (Ok(lo_t), Ok(hi_t)) = (
                        i64::try_from(i128::from(start_d32) * ticks_per_day),
                        i64::try_from(i128::from(next_d32) * ticks_per_day),
                    ) else {
                        return Ok(PreimageResult::None);
                    };
                    (lo_t, hi_t)
                };
                if lo >= hi {
                    return Ok(PreimageResult::None);
                }
                Ok(PreimageResult::Range {
                    expr: value_expr.clone(),
                    interval: Box::new(Interval::try_new(make_ts(lo), make_ts(hi))?),
                })
            }
            _ => Ok(PreimageResult::None),
        }
    }

    fn aliases(&self) -> &[String] {
        self.inner.aliases()
    }

    fn documentation(&self) -> Option<&Documentation> {
        self.inner.documentation()
    }
}
